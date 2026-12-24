//! Connection configuration parsing: TLS, SSH tunnel, and URL building

use std::path::Path;

use zqlz_core::{
    ConnectionConfig, Result, ZqlzError,
    security::{SshAuthMethod, SshTunnelConfig, TlsConfig, TlsMode},
};

use tokio_native_tls::native_tls;

use crate::RedisSshTunnel;

/// Where and how to reach the server: through the SSH tunnel when there is one, with TLS
/// verified against the real host.
pub(super) struct Endpoint {
    pub(super) host: String,
    pub(super) connect_host: String,
    pub(super) connect_port: u16,
    pub(super) connection_string: String,
    pub(super) tls_connector: Option<tokio_native_tls::TlsConnector>,
    pub(super) ssh_tunnel: Option<RedisSshTunnel>,
    pub(super) forward_errors: zqlz_ssh_tunnel::ForwardErrorRecord,
}

pub(super) fn endpoint(config: &ConnectionConfig) -> Result<Endpoint> {
    validate_connection_config(config)?;
    let tls_config = build_tls_config(config)?;
    let host = config
        .get_string("host")
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let port = redis_port(config);
    let ssh_tunnel = build_ssh_tunnel(config, &host, port)?;
    let forward_errors = ssh_tunnel
        .as_ref()
        .map(RedisSshTunnel::forward_errors)
        .unwrap_or_default();
    let (connect_host, connect_port) = if let Some(tunnel) = ssh_tunnel.as_ref() {
        ("127.0.0.1".to_string(), tunnel.local_port())
    } else {
        (host.clone(), port)
    };
    let connection_string =
        build_redis_connection_string(config, &tls_config, &connect_host, connect_port);
    let tls_connector = build_tls_connector(&tls_config)?;
    Ok(Endpoint {
        host,
        connect_host,
        connect_port,
        connection_string,
        tls_connector,
        ssh_tunnel,
        forward_errors,
    })
}

pub(super) fn validate_connection_config(config: &ConnectionConfig) -> Result<()> {
    let port = config
        .get_string("port")
        .filter(|value| !value.is_empty())
        .map(|value| {
            value
                .parse::<u16>()
                .ok()
                .filter(|port| *port > 0)
                .ok_or_else(|| {
                    ZqlzError::Configuration("Redis port must be between 1 and 65535".to_string())
                })
        })
        .transpose()?
        .unwrap_or(if config.port > 0 { config.port } else { 6379 });
    if port == 0 {
        return Err(ZqlzError::Configuration(
            "Redis port must be between 1 and 65535".to_string(),
        ));
    }

    if let Some(database) = config
        .get_string("database")
        .filter(|value| !value.is_empty())
    {
        database.parse::<u16>().map_err(|_| {
            ZqlzError::Configuration("Redis database must be a whole number".to_string())
        })?;
    }

    Ok(())
}

pub(super) fn redis_port(config: &ConnectionConfig) -> u16 {
    config
        .get_string("port")
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(if config.port > 0 { config.port } else { 6379 })
}

pub(super) fn redis_database(config: &ConnectionConfig) -> u16 {
    config
        .get_string("database")
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0)
}

pub(super) fn build_redis_connection_string(
    config: &ConnectionConfig,
    tls_config: &TlsConfig,
    host: &str,
    port: u16,
) -> String {
    let database = redis_database(config);
    let username = config.get_string("username").filter(|s| !s.is_empty());
    let password = config.get_string("password").filter(|s| !s.is_empty());
    let use_tls = tls_config.mode != TlsMode::Disable;
    let scheme = if use_tls { "rediss" } else { "redis" };
    let mut url = String::new();
    url.push_str(scheme);
    url.push_str("://");

    match (username, password) {
        (Some(user), Some(pass)) => {
            url.push_str(&encode_url_component(&user));
            url.push(':');
            url.push_str(&encode_url_component(&pass));
            url.push('@');
        }
        (None, Some(pass)) => {
            url.push(':');
            url.push_str(&encode_url_component(&pass));
            url.push('@');
        }
        _ => {}
    }

    if host.contains(':') && !host.starts_with('[') {
        url.push('[');
        url.push_str(host);
        url.push(']');
    } else {
        url.push_str(host);
    }
    url.push(':');
    url.push_str(&port.to_string());
    url.push('/');
    url.push_str(&database.to_string());

    if use_tls && !tls_config.verify_server {
        url.push_str("#insecure");
    }

    url
}

fn encode_url_component(value: &str) -> String {
    // Form encoding writes a space as '+', which redis-rs percent-decodes as a
    // literal '+'. A literal '+' is already encoded as %2B, so this is lossless.
    url::form_urlencoded::byte_serialize(value.as_bytes())
        .collect::<String>()
        .replace('+', "%20")
}

pub(super) fn build_tls_config(config: &ConnectionConfig) -> Result<TlsConfig> {
    let mode = match config
        .get_string("ssl_mode")
        .filter(|value| !value.is_empty())
        .map(|value| value.to_ascii_uppercase())
    {
        Some(value) => match value.as_str() {
            "DISABLED" | "DISABLE" => TlsMode::Disable,
            "PREFERRED" | "PREFER" | "ALLOW" => TlsMode::Prefer,
            "REQUIRED" | "REQUIRE" => TlsMode::Require,
            "VERIFY_CA" | "VERIFY-CA" => TlsMode::VerifyCa,
            "VERIFY_FULL" | "VERIFY-FULL" | "VERIFY_IDENTITY" => TlsMode::VerifyFull,
            _ => {
                return Err(ZqlzError::Configuration(format!(
                    "Invalid Redis SSL mode: {}",
                    value
                )));
            }
        },
        None if parse_bool(config, "ssl", false) || parse_bool(config, "tls", false) => {
            TlsMode::Require
        }
        None => TlsMode::Disable,
    };

    let mut tls_config = TlsConfig::new(mode);
    if matches!(mode, TlsMode::Require | TlsMode::Prefer) {
        tls_config = tls_config.verify_server(false);
    }
    if let Some(ca_cert) = config
        .get_string("ssl_ca_cert")
        .filter(|value| !value.is_empty())
    {
        tls_config = tls_config.ca_cert(ca_cert);
    }
    let file_param = |key: &str| config.get_string(key).filter(|value| !value.is_empty());
    // Leftover form values must not block a plaintext connection.
    if mode != TlsMode::Disable {
        tls_config.client_cert = file_param("ssl_client_cert").map(Into::into);
        tls_config.client_key = file_param("ssl_client_key").map(Into::into);
    }
    tls_config.validate()?;
    Ok(tls_config)
}

/// `(accept_invalid_certs, accept_invalid_hostnames)` for a TLS mode.
fn tls_verification_exemptions(mode: TlsMode) -> (bool, bool) {
    (
        !mode.requires_ca_verification(),
        !mode.requires_hostname_verification(),
    )
}

/// redis-rs ignores custom CA files and always verifies the hostname it dials,
/// so TLS connections are made with our own connector and handed to redis-rs.
pub(super) fn build_tls_connector(
    tls_config: &TlsConfig,
) -> Result<Option<tokio_native_tls::TlsConnector>> {
    if tls_config.mode == TlsMode::Disable {
        return Ok(None);
    }

    let (accept_invalid_certs, accept_invalid_hostnames) =
        tls_verification_exemptions(tls_config.mode);
    let mut builder = native_tls::TlsConnector::builder();
    builder
        .danger_accept_invalid_certs(accept_invalid_certs)
        .danger_accept_invalid_hostnames(accept_invalid_hostnames);

    // A CA left over from a verify mode is irrelevant when certificates are not checked.
    if !accept_invalid_certs && let Some(ca_path) = &tls_config.ca_cert {
        let pem = std::fs::read(ca_path).map_err(|error| {
            ZqlzError::Configuration(format!(
                "Failed to read CA certificate {}: {}",
                ca_path.display(),
                error
            ))
        })?;
        let certificates = native_tls::Certificate::stack_from_pem(&pem).map_err(|error| {
            ZqlzError::Configuration(format!(
                "Invalid CA certificate {}: {}",
                ca_path.display(),
                error
            ))
        })?;
        if certificates.is_empty() {
            return Err(ZqlzError::Configuration(format!(
                "CA certificate {} contains no PEM certificates",
                ca_path.display()
            )));
        }
        for certificate in certificates {
            builder.add_root_certificate(certificate);
        }
        builder.disable_built_in_roots(true);
    }

    if let (Some(cert_path), Some(key_path)) = (&tls_config.client_cert, &tls_config.client_key) {
        builder.identity(load_client_identity(cert_path, key_path)?);
    }

    let connector = builder.build().map_err(|error| {
        ZqlzError::Configuration(format!("Failed to build Redis TLS connector: {}", error))
    })?;
    Ok(Some(connector.into()))
}

fn load_client_identity(cert_path: &Path, key_path: &Path) -> Result<native_tls::Identity> {
    let read = |label: &str, path: &Path| {
        std::fs::read(path).map_err(|error| {
            ZqlzError::Configuration(format!(
                "Failed to read client {} {}: {}",
                label,
                path.display(),
                error
            ))
        })
    };
    let certificate = read("certificate", cert_path)?;
    let key = read("key", key_path)?;
    native_tls::Identity::from_pkcs8(&certificate, &key).map_err(|error| {
        ZqlzError::Configuration(format!(
            "Invalid client certificate {} or key {} (the key must be PKCS#8 PEM): {}",
            cert_path.display(),
            key_path.display(),
            error
        ))
    })
}

pub(super) fn build_ssh_tunnel(
    config: &ConnectionConfig,
    remote_host: &str,
    remote_port: u16,
) -> Result<Option<RedisSshTunnel>> {
    if !parse_bool(config, "ssh_enabled", false) {
        return Ok(None);
    }

    let ssh_config = build_ssh_config(config)?;
    RedisSshTunnel::new(&ssh_config, remote_host, remote_port)
        .map(Some)
        .map_err(|error| {
            ZqlzError::Connection(format!("Failed to establish SSH tunnel: {}", error))
        })
}

fn build_ssh_config(config: &ConnectionConfig) -> Result<SshTunnelConfig> {
    let host = required_param(config, "ssh_host")?;
    let username = required_param(config, "ssh_username")?;
    let port = parse_optional_u16(config, "ssh_port")?.unwrap_or(22);
    let timeout_seconds = parse_optional_u64(config, "ssh_timeout_seconds")?.unwrap_or(30) as u32;
    let keepalive_seconds =
        parse_optional_u64(config, "ssh_keepalive_seconds")?.unwrap_or(0) as u32;

    let auth = match config
        .get_string("ssh_auth_method")
        .unwrap_or_else(|| "password".to_string())
        .as_str()
    {
        "password" => SshAuthMethod::password(required_param(config, "ssh_password")?),
        "private_key" => {
            let key = required_param(config, "ssh_private_key")?;
            let passphrase = config
                .get_string("ssh_private_key_passphrase")
                .filter(|value| !value.is_empty());
            SshAuthMethod::PrivateKey {
                path: key.into(),
                passphrase,
            }
        }
        "agent" => SshAuthMethod::agent(),
        value => {
            return Err(ZqlzError::Configuration(format!(
                "Invalid SSH auth method: {}",
                value
            )));
        }
    };

    let ssh_config = SshTunnelConfig {
        host,
        port,
        username,
        auth,
        timeout_seconds,
        keepalive_seconds,
    };
    ssh_config.validate()?;
    Ok(ssh_config)
}

fn required_param(config: &ConnectionConfig, key: &str) -> Result<String> {
    config
        .get_string(key)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ZqlzError::Configuration(format!("{} is required", key)))
}

pub(super) fn parse_bool(config: &ConnectionConfig, key: &str, default: bool) -> bool {
    config
        .get_string(key)
        .map(|value| {
            matches!(
                value.to_ascii_lowercase().as_str(),
                "true" | "1" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

fn parse_optional_u16(config: &ConnectionConfig, key: &str) -> Result<Option<u16>> {
    config
        .get_string(key)
        .filter(|value| !value.is_empty())
        .map(|value| {
            value
                .parse::<u16>()
                .map_err(|_| ZqlzError::Configuration(format!("{} must be a whole number", key)))
        })
        .transpose()
}

fn parse_optional_u64(config: &ConnectionConfig, key: &str) -> Result<Option<u64>> {
    config
        .get_string(key)
        .filter(|value| !value.is_empty())
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| ZqlzError::Configuration(format!("{} must be a whole number", key)))
        })
        .transpose()
}

#[cfg(test)]
mod config_tests {
    use super::*;

    #[test]
    fn redis_validation_rejects_invalid_port() {
        let config = ConnectionConfig::new("redis", "test").with_param("port", "0");

        let error = validate_connection_config(&config).unwrap_err();

        assert!(error.to_string().contains("between 1 and 65535"));
    }

    #[test]
    fn redis_validation_accepts_large_database_number() {
        let config = ConnectionConfig::new("redis", "test")
            .with_param("port", "6379")
            .with_param("database", "32");

        validate_connection_config(&config).unwrap();
    }

    #[test]
    fn redis_verify_modes_without_ca_verify_against_system_roots() {
        for (ssl_mode, exemptions) in [
            ("VERIFY_CA", (false, true)),
            ("VERIFY_FULL", (false, false)),
        ] {
            let config = ConnectionConfig::new("redis", "test").with_param("ssl_mode", ssl_mode);

            let tls_config = build_tls_config(&config).unwrap();

            assert!(tls_config.ca_cert.is_none());
            assert!(tls_config.verify_server);
            assert_eq!(tls_verification_exemptions(tls_config.mode), exemptions);
            assert!(build_tls_connector(&tls_config).unwrap().is_some());
        }
    }

    #[test]
    fn redis_client_certificate_fields_map_to_tls_config() {
        let config = ConnectionConfig::new("redis", "test")
            .with_param("ssl_mode", "REQUIRED")
            .with_param("ssl_client_cert", "/certs/client.pem")
            .with_param("ssl_client_key", "/certs/client.key");

        let tls_config = build_tls_config(&config).unwrap();

        assert_eq!(
            tls_config.client_cert.as_deref(),
            Some(Path::new("/certs/client.pem"))
        );
        assert_eq!(
            tls_config.client_key.as_deref(),
            Some(Path::new("/certs/client.key"))
        );
    }

    #[test]
    fn redis_client_certificate_and_key_must_be_given_together() {
        let config = |field: &str, path: &str| {
            ConnectionConfig::new("redis", "test")
                .with_param("ssl_mode", "REQUIRED")
                .with_param(field, path)
        };

        let error = build_tls_config(&config("ssl_client_cert", "/certs/client.pem")).unwrap_err();
        assert!(error.to_string().contains("/certs/client.pem"));
        assert!(error.to_string().contains("client key is missing"));

        let error = build_tls_config(&config("ssl_client_key", "/certs/client.key")).unwrap_err();
        assert!(error.to_string().contains("/certs/client.key"));
        assert!(error.to_string().contains("client certificate is missing"));
    }

    #[test]
    fn redis_leftover_client_certificate_does_not_block_plaintext() {
        let config = ConnectionConfig::new("redis", "test")
            .with_param("ssl_mode", "DISABLED")
            .with_param("ssl_client_cert", "/certs/client.pem");

        let tls_config = build_tls_config(&config).unwrap();

        assert_eq!(tls_config.mode, TlsMode::Disable);
        assert!(tls_config.client_cert.is_none());
    }

    #[test]
    fn redis_tls_connector_reports_unreadable_client_certificate_and_key() {
        let readable = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");

        let tls_config =
            TlsConfig::require().client_cert("/nonexistent/redis-client.pem", readable);
        let error = build_tls_connector(&tls_config).err().unwrap();
        assert!(matches!(error, ZqlzError::Configuration(_)));
        assert!(
            error
                .to_string()
                .contains("Failed to read client certificate /nonexistent/redis-client.pem")
        );

        let tls_config =
            TlsConfig::require().client_cert(readable, "/nonexistent/redis-client.key");
        let error = build_tls_connector(&tls_config).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("Failed to read client key /nonexistent/redis-client.key")
        );
    }

    #[test]
    fn redis_tls_connector_reports_invalid_client_identity_in_require_mode() {
        let not_pem = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let tls_config = TlsConfig::require().client_cert(not_pem, not_pem);

        let error = build_tls_connector(&tls_config).err().unwrap();

        assert!(matches!(error, ZqlzError::Configuration(_)));
        assert!(
            error
                .to_string()
                .contains(&format!("Invalid client certificate {}", not_pem))
        );
    }

    #[test]
    fn redis_tls_modes_map_to_verification_exemptions() {
        assert_eq!(tls_verification_exemptions(TlsMode::Require), (true, true));
        assert_eq!(
            tls_verification_exemptions(TlsMode::VerifyCa),
            (false, true)
        );
        assert_eq!(
            tls_verification_exemptions(TlsMode::VerifyFull),
            (false, false)
        );
    }

    #[test]
    fn redis_tls_connector_reports_unreadable_ca_file() {
        let tls_config = TlsConfig::new(TlsMode::VerifyCa).ca_cert("/nonexistent/redis-ca.pem");

        let error = build_tls_connector(&tls_config).err().unwrap();

        assert!(error.to_string().contains("/nonexistent/redis-ca.pem"));
    }

    #[test]
    fn redis_tls_connector_ignores_ca_file_when_not_verifying() {
        let tls_config = TlsConfig::new(TlsMode::Require).ca_cert("/nonexistent/redis-ca.pem");

        assert!(build_tls_connector(&tls_config).unwrap().is_some());
    }

    #[test]
    fn redis_tls_connector_is_skipped_when_tls_disabled() {
        assert!(
            build_tls_connector(&TlsConfig::disabled())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn redis_connection_string_encodes_spaces_and_brackets_ipv6() {
        let mut config = ConnectionConfig::new("redis", "test");
        config.password = Some("correct horse+".to_string());

        let url = build_redis_connection_string(&config, &TlsConfig::disabled(), "::1", 6379);

        assert_eq!(url, "redis://:correct%20horse%2B@[::1]:6379/0");
        let info = redis::IntoConnectionInfo::into_connection_info(url.as_str()).unwrap();
        assert_eq!(info.redis.password.as_deref(), Some("correct horse+"));
    }

    #[test]
    fn redis_ssh_enabled_requires_host_and_user() {
        let config = ConnectionConfig::new("redis", "test")
            .with_param("ssh_enabled", "true")
            .with_param("ssh_auth_method", "agent");

        let error = build_ssh_config(&config).unwrap_err();

        assert!(error.to_string().contains("ssh_host"));
    }
}
