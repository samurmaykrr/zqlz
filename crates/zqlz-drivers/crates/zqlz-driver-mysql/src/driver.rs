//! MySQL driver implementation

use async_trait::async_trait;
use mysql_async::SslOpts;
use std::borrow::Cow;
use std::sync::{Arc, OnceLock};
use zqlz_core::{
    Connection, ConnectionConfig, ConnectionField, ConnectionFieldSchema, DatabaseDriver,
    DialectBundle, DialectInfo, DriverCapabilities, ObjectKindSupport, Result, ZqlzError,
    dialect_bundle_from_legacy_info,
    security::{SshAuthMethod, SshTunnelConfig, TlsConfig, TlsMode},
};

use crate::{
    ClientTarget, MySqlConnectOptions, MySqlConnection, MysqlSshTunnel, MysqlTlsConnector,
};

const CONFIG_TOML: &str = include_str!("../dialect/config.toml");

/// Object kinds MySQL actually lists via `information_schema` and `SHOW`
/// statements. Sequences are MariaDB-only (`CREATE SEQUENCE`); plain MySQL has
/// no sequence catalog, so the static answer here is refined at runtime once
/// the server flavor is known (see `MySqlConnection::object_kind_support`).
/// MySQL has no materialized views, first-class sequences, custom types,
/// domains, or extensions to enumerate.
pub(crate) const OBJECT_KINDS: ObjectKindSupport = ObjectKindSupport {
    tables: true,
    views: true,
    materialized_views: false,
    functions: true,
    procedures: true,
    triggers: true,
    sequences: false,
    types: false,
    events: true,
    domains: false,
    extensions: false,
};

fn get_dialect_bundle() -> &'static DialectBundle {
    static BUNDLE: OnceLock<DialectBundle> = OnceLock::new();
    BUNDLE.get_or_init(|| {
        dialect_bundle_from_legacy_info(CONFIG_TOML, &crate::mysql_dialect(), "MySQL")
    })
}

/// MySQL database driver
pub struct MySqlDriver;

impl MySqlDriver {
    /// Create a new MySQL driver instance
    pub fn new() -> Self {
        tracing::debug!("MySQL driver initialized");
        Self
    }
}

impl Default for MySqlDriver {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DatabaseDriver for MySqlDriver {
    fn name(&self) -> &'static str {
        "mysql"
    }

    fn display_name(&self) -> &'static str {
        "MySQL"
    }

    fn default_port(&self) -> Option<u16> {
        Some(3306)
    }

    fn dialect_info(&self) -> DialectInfo {
        crate::mysql_dialect()
    }

    fn dialect_bundle(&self) -> Option<&'static DialectBundle> {
        Some(get_dialect_bundle())
    }

    fn object_kinds(&self) -> ObjectKindSupport {
        OBJECT_KINDS
    }

    fn default_schema_name(&self) -> Option<&'static str> {
        // MySQL databases are the schema-equivalent namespace; there is no
        // separate default to fall back to when one isn't selected.
        None
    }

    fn capabilities(&self) -> DriverCapabilities {
        DriverCapabilities {
            supports_transactions: true,
            supports_savepoints: true,
            supports_prepared_statements: true,
            supports_multiple_statements: true,
            supports_returning: false, // MySQL 8.0.21+ has some support, but limited
            supports_upsert: true,     // ON DUPLICATE KEY UPDATE
            supports_window_functions: true, // MySQL 8.0+
            supports_cte: true,        // MySQL 8.0+
            supports_json: true,       // MySQL 5.7+
            supports_full_text_search: true,
            supports_stored_procedures: true,
            supports_schemas: false, // MySQL uses databases instead of schemas
            supports_multiple_databases: true,
            supports_streaming: true,
            supports_cancellation: true,
            supports_explain: true,
            supports_foreign_keys: true,
            supports_views: true,
            supports_triggers: true,
            supports_ssl: true,
            max_identifier_length: Some(64),
            max_parameters: Some(65535),
        }
    }

    #[tracing::instrument(skip(self, config), fields(host = config.get_string("host").as_deref(), database = config.get_string("database").as_deref()))]
    async fn connect(&self, config: &ConnectionConfig) -> Result<Arc<dyn Connection>> {
        let host = config
            .get_string("host")
            .unwrap_or_else(|| "localhost".to_string());
        let port = if config.port > 0 { config.port } else { 3306 };
        let database = config.get_string("database");
        let user = config
            .get_string("user")
            .or_else(|| config.get_string("username"));
        let password = config.get_string("password");

        let socket = config
            .get_string("socket")
            .filter(|value| !value.is_empty());
        if socket.is_some() && parse_bool(config, "ssh_enabled", false) {
            return Err(ZqlzError::Configuration(
                "A Unix socket can't go through an SSH tunnel".to_string(),
            ));
        }
        let tls_config = build_tls_config(config)?;
        let ssh_tunnel = build_ssh_tunnel(config, &host, port)?;
        let ssl_opts = MysqlTlsConnector::build(&tls_config)
            .map_err(|error| {
                ZqlzError::Connection(format!("Failed to configure MySQL TLS: {}", error))
            })?
            .map(|ssl_opts| tls_name_for_tunnel(ssl_opts, ssh_tunnel.is_some(), &host));
        let forward_errors = ssh_tunnel
            .as_ref()
            .map(MysqlSshTunnel::forward_errors)
            .unwrap_or_default();
        let (connect_host, connect_port) = if let Some(tunnel) = ssh_tunnel.as_ref() {
            ("127.0.0.1".to_string(), tunnel.local_port())
        } else {
            (host.clone(), port)
        };

        let mut client_target = client_target(
            &tls_config,
            ssh_tunnel.is_some(),
            &connect_host,
            connect_port,
            database.clone(),
            user.clone(),
            password.clone(),
        );
        client_target.socket = socket.clone();
        let conn = MySqlConnection::connect(MySqlConnectOptions {
            host: connect_host,
            port: connect_port,
            database: database.clone(),
            user,
            password,
            ssl_opts,
            ssl_optional: matches!(tls_config.mode, TlsMode::Prefer | TlsMode::Allow),
            ssh_tunnel,
            client_target,
            read_only: config.get_string(zqlz_core::READ_ONLY_SESSION_PARAM).as_deref()
                == Some("true"),
            socket,
            compression: parse_bool(config, "compression", false),
            init_commands: config
                .get_string("init_commands")
                .map(|commands| {
                    zqlz_core::split_sql_statements_for_dialect(
                        &commands,
                        zqlz_core::SqlLexDialect::MySql,
                    )
                    .iter()
                    .map(|command| command.trim())
                        .filter(|command| !command.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default(),
            enable_cleartext_plugin: parse_bool(config, "enable_cleartext_plugin", false),
        })
        .await
        .map_err(|error| forward_errors.annotate(error))
        .inspect_err(|e| {
            // Already a ZqlzError::Connection naming host:port and carrying the
            // server/io detail; re-wrapping it would only stack prefixes.
            tracing::error!(error = %e, host = %host, port = %port, database = ?database, "failed to connect to MySQL database");
        })?;

        tracing::info!(host = %host, port = %port, database = ?database, "MySQL connection created");
        Ok(Arc::new(conn))
    }

    #[tracing::instrument(skip(self, config))]
    async fn test_connection(&self, config: &ConnectionConfig) -> Result<()> {
        tracing::debug!("testing MySQL connection");
        let conn = self.connect(config).await?;
        conn.query("SELECT 1", &[]).await?;
        Ok(())
    }

    fn build_connection_string(&self, config: &ConnectionConfig) -> String {
        let host = config
            .get_string("host")
            .unwrap_or_else(|| "localhost".to_string());
        let port = if config.port > 0 { config.port } else { 3306 };
        let database = config.get_string("database");
        let user = config
            .get_string("user")
            .or_else(|| config.get_string("username"));

        let mut conn_str = String::from("mysql://");

        if let Some(u) = user {
            conn_str.push_str(&u);
            if let Some(p) = config.get_string("password") {
                conn_str.push(':');
                conn_str.push_str(&p);
            }
            conn_str.push('@');
        }

        conn_str.push_str(&format!("{}:{}", host, port));

        if let Some(db) = database {
            conn_str.push('/');
            conn_str.push_str(&db);
        }

        conn_str
    }

    fn connection_string_help(&self) -> &'static str {
        "mysql://[user[:password]@]host[:port][/database]"
    }

    fn connection_field_schema(&self) -> ConnectionFieldSchema {
        use zqlz_core::ConnectionFieldOption;

        ConnectionFieldSchema {
            title: Cow::Borrowed("MySQL Connection"),
            fields: vec![
                ConnectionField::text("host", "Host")
                    .placeholder("localhost")
                    .default_value("localhost")
                    .required()
                    .width(0.7)
                    .row_group(1),
                ConnectionField::number("port", "Port")
                    .placeholder("3306")
                    .default_value("3306")
                    .width(0.3)
                    .row_group(1),
                ConnectionField::text("database", "Database").placeholder("mydb"),
                ConnectionField::text("user", "Username")
                    .placeholder("root")
                    .default_value("root")
                    .width(0.5)
                    .row_group(2),
                ConnectionField::password("password", "Password")
                    .width(0.5)
                    .row_group(2),
                ConnectionField::select(
                    "ssl_mode",
                    "SSL Mode",
                    vec![
                        ConnectionFieldOption::new("DISABLED", "Disabled"),
                        ConnectionFieldOption::new("PREFERRED", "Preferred"),
                        ConnectionFieldOption::new("REQUIRED", "Required"),
                        ConnectionFieldOption::new("VERIFY_CA", "Verify CA"),
                        ConnectionFieldOption::new("VERIFY_IDENTITY", "Verify Identity"),
                    ],
                )
                .default_value("DISABLED")
                .tab("ssl"),
                ConnectionField::file_path("ssl_ca_cert", "CA Certificate")
                    .placeholder("/path/to/ca-cert.pem")
                    .with_extensions(vec!["pem", "crt", "cer"])
                    .tab("ssl"),
                ConnectionField::file_path("ssl_client_cert", "Client Certificate")
                    .placeholder("/path/to/client-cert.pem")
                    .with_extensions(vec!["pem", "crt", "cer"])
                    .width(0.5)
                    .row_group(10)
                    .tab("ssl"),
                ConnectionField::file_path("ssl_client_key", "Client Key")
                    .placeholder("/path/to/client-key.pem")
                    .with_extensions(vec!["pem", "key"])
                    .width(0.5)
                    .row_group(10)
                    .tab("ssl"),
                ConnectionField::boolean("ssh_enabled", "Use SSH Tunnel")
                    .default_value("false")
                    .tab("ssh"),
                ConnectionField::text("ssh_host", "SSH Host")
                    .placeholder("bastion.example.com")
                    .width(0.7)
                    .row_group(20)
                    .tab("ssh"),
                ConnectionField::number("ssh_port", "SSH Port")
                    .placeholder("22")
                    .default_value("22")
                    .width(0.3)
                    .row_group(20)
                    .tab("ssh"),
                ConnectionField::text("ssh_username", "SSH Username")
                    .width(0.5)
                    .row_group(21)
                    .tab("ssh"),
                ConnectionField::select(
                    "ssh_auth_method",
                    "SSH Auth Method",
                    vec![
                        ConnectionFieldOption::new("password", "Password"),
                        ConnectionFieldOption::new("private_key", "Private Key"),
                        ConnectionFieldOption::new("agent", "Agent"),
                    ],
                )
                .default_value("password")
                .width(0.5)
                .row_group(21)
                .tab("ssh"),
                ConnectionField::password("ssh_password", "SSH Password").tab("ssh"),
                ConnectionField::file_path("ssh_private_key", "SSH Private Key")
                    .placeholder("~/.ssh/id_rsa")
                    .with_extensions(vec!["pem", "key"])
                    .width(0.5)
                    .row_group(22)
                    .tab("ssh"),
                ConnectionField::password("ssh_private_key_passphrase", "SSH Key Passphrase")
                    .width(0.5)
                    .row_group(22)
                    .tab("ssh"),
                ConnectionField::number("ssh_timeout_seconds", "SSH Timeout (seconds)")
                    .default_value("30")
                    .width(0.5)
                    .row_group(23)
                    .tab("ssh"),
                ConnectionField::number("ssh_keepalive_seconds", "SSH Keepalive (seconds)")
                    .default_value("0")
                    .width(0.5)
                    .row_group(23)
                    .tab("ssh"),
            ],
        }
    }
}

fn build_tls_config(config: &ConnectionConfig) -> Result<TlsConfig> {
    let mode = match config
        .get_string("ssl_mode")
        .unwrap_or_else(|| "DISABLED".to_string())
        .to_ascii_uppercase()
        .as_str()
    {
        "DISABLED" => TlsMode::Disable,
        "PREFERRED" => TlsMode::Prefer,
        "REQUIRED" => TlsMode::Require,
        "VERIFY_CA" => TlsMode::VerifyCa,
        "VERIFY_IDENTITY" => TlsMode::VerifyFull,
        value => {
            return Err(ZqlzError::Configuration(format!(
                "Invalid MySQL SSL mode: {}",
                value
            )));
        }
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
    let client_file = |name: &str| config.get_string(name).filter(|value| !value.is_empty());
    match (
        client_file("ssl_client_cert"),
        client_file("ssl_client_key"),
    ) {
        (Some(cert), Some(key)) => tls_config = tls_config.client_cert(cert, key),
        (None, None) => {}
        _ => {
            return Err(ZqlzError::Configuration(
                "A client certificate needs both its certificate and its key".to_string(),
            ));
        }
    }
    tls_config.validate()?;
    Ok(tls_config)
}

fn client_target(
    tls_config: &TlsConfig,
    tunneled: bool,
    host: &str,
    port: u16,
    database: Option<String>,
    user: Option<String>,
    password: Option<String>,
) -> ClientTarget {
    let path = |path: &Option<std::path::PathBuf>| {
        path.as_ref()
            .map(|path| path.to_string_lossy().into_owned())
    };
    // Through a tunnel the client dials 127.0.0.1, which the certificate cannot name.
    let mode = match tls_config.mode {
        TlsMode::VerifyFull if tunneled => TlsMode::VerifyCa,
        mode => mode,
    };
    ClientTarget {
        host: host.to_string(),
        port,
        socket: None,
        database,
        user,
        password,
        ssl_mode: crate::tls_mode_to_ssl_mode(mode).to_string(),
        ssl_ca_cert: path(&tls_config.ca_cert),
        ssl_client_cert: path(&tls_config.client_cert),
        ssl_client_key: path(&tls_config.client_key),
    }
}

/// A tunnel dials 127.0.0.1, but the certificate names the real server host.
fn tls_name_for_tunnel(ssl_opts: SslOpts, tunneled: bool, host: &str) -> SslOpts {
    if tunneled && !ssl_opts.skip_domain_validation() {
        ssl_opts.with_danger_tls_hostname_override(Some(host.to_string()))
    } else {
        ssl_opts
    }
}

fn build_ssh_tunnel(
    config: &ConnectionConfig,
    remote_host: &str,
    remote_port: u16,
) -> Result<Option<MysqlSshTunnel>> {
    if !parse_bool(config, "ssh_enabled", false) {
        return Ok(None);
    }

    let ssh_config = build_ssh_config(config)?;
    MysqlSshTunnel::new(&ssh_config, remote_host, remote_port)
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

fn parse_bool(config: &ConnectionConfig, key: &str, default: bool) -> bool {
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
mod tests {
    use super::*;
    use zqlz_core::{
        DatabaseDriver, HighlightQueryLanguage, ParameterPlaceholderCapability, TreeSitterGrammar,
        syntax_driver_capabilities_from_bundle,
    };

    #[test]
    fn mysql_dialect_bundle_owns_editor_syntax_capabilities() {
        let driver = MySqlDriver::new();
        let bundle = driver
            .dialect_bundle()
            .expect("MySQL driver should expose dialect bundle");
        let capabilities = syntax_driver_capabilities_from_bundle(bundle);

        assert_eq!(capabilities.profile, "mysql");
        assert_eq!(capabilities.tree_sitter_grammar, TreeSitterGrammar::Sql);
        assert_eq!(
            capabilities.highlight_query_language,
            HighlightQueryLanguage::MySql
        );
        assert_eq!(
            capabilities.parameter_placeholders,
            ParameterPlaceholderCapability::sql(true)
        );
        assert!(capabilities.sql_overlays);
        assert!(!capabilities.dollar_quoted_strings);
        assert!(!capabilities.command_syntax);
        assert!(!capabilities.document_syntax);
    }

    #[test]
    fn mysql_schema_has_ssl_and_ssh_fields() {
        let schema = MySqlDriver::new().connection_field_schema();
        let field = |id: &str| schema.fields.iter().find(|field| field.id == id).unwrap();

        assert_eq!(field("ssl_mode").tab.as_deref(), Some("ssl"));
        assert_eq!(field("ssl_mode").default_value.as_deref(), Some("DISABLED"));
        assert_eq!(field("ssl_ca_cert").tab.as_deref(), Some("ssl"));
        assert_eq!(field("ssh_enabled").tab.as_deref(), Some("ssh"));
        assert_eq!(
            field("ssh_auth_method").default_value.as_deref(),
            Some("password")
        );
    }

    #[test]
    fn mysql_client_certificate_needs_its_key() {
        let config = ConnectionConfig::new("mysql", "test")
            .with_param("ssl_mode", "REQUIRED")
            .with_param("ssl_client_cert", "/tmp/client-cert.pem");
        let error = build_tls_config(&config).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("both its certificate and its key")
        );

        let config = config.with_param("ssl_client_key", "/tmp/client-key.pem");
        let tls_config = build_tls_config(&config).unwrap();
        assert!(tls_config.client_cert.is_some() && tls_config.client_key.is_some());
    }

    /// Against a server whose account says `REQUIRE X509`: `ZQLZ_MYSQL_X509_DIR` holds the
    /// CA and client files, `ZQLZ_MYSQL_X509_PORT` the port; the account is `x509_interchange`.
    #[tokio::test]
    async fn mysql_connects_with_a_client_certificate() {
        let (Ok(directory), Ok(port)) = (
            std::env::var("ZQLZ_MYSQL_X509_DIR"),
            std::env::var("ZQLZ_MYSQL_X509_PORT"),
        ) else {
            eprintln!("skipping the X509 test; set ZQLZ_MYSQL_X509_DIR and ZQLZ_MYSQL_X509_PORT");
            return;
        };
        let mut config = ConnectionConfig::new("mysql", "x509");
        config.host = "127.0.0.1".to_string();
        config.port = port.parse().unwrap();
        let config = config
            .with_param("host", "127.0.0.1")
            .with_param("user", "x509_interchange")
            .with_param("password", "pw")
            .with_param("ssl_mode", "VERIFY_CA")
            .with_param("ssl_ca_cert", format!("{directory}/ca.pem"));
        let driver = MySqlDriver::new();
        let error = driver.test_connection(&config).await.unwrap_err();
        assert!(error.to_string().contains("x509_interchange"), "{error}");

        let config = config
            .with_param("ssl_client_cert", format!("{directory}/client-cert.pem"))
            .with_param("ssl_client_key", format!("{directory}/client-key.pem"));
        driver.test_connection(&config).await.unwrap();
    }

    #[test]
    fn mysql_verify_ca_allows_missing_ca() {
        let config = ConnectionConfig::new("mysql", "test").with_param("ssl_mode", "VERIFY_CA");

        let tls_config = build_tls_config(&config).unwrap();

        assert!(tls_config.ca_cert.is_none());
        assert!(tls_config.verify_server);
    }

    /// mysql_async panics on the TLS upgrade when built without a TLS feature.
    /// The fake server offers TLS, then hangs up instead of handshaking.
    #[tokio::test]
    async fn mysql_tls_upgrade_reaches_a_compiled_in_tls_backend() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            // HandshakeV10 advertising PROTOCOL_41 | SSL | SECURE_CONNECTION | PLUGIN_AUTH.
            let mut payload = vec![10];
            payload.extend_from_slice(b"8.0.0\0");
            payload.extend_from_slice(&[1, 0, 0, 0]);
            payload.extend_from_slice(&[b'a'; 8]);
            payload.push(0);
            payload.extend_from_slice(&[0x00, 0x8A, 45, 2, 0, 0x08, 0x00, 21]);
            payload.extend_from_slice(&[0; 10]);
            payload.extend_from_slice(&[b'b'; 12]);
            payload.push(0);
            payload.extend_from_slice(b"mysql_native_password\0");
            let mut packet = vec![payload.len() as u8, 0, 0, 0];
            packet.extend_from_slice(&payload);
            stream.write_all(&packet).unwrap();
            // The 4-byte header and 32-byte SSLRequest that precede the TLS ClientHello.
            stream.read_exact(&mut [0; 36]).unwrap();
        });

        let tls_config = build_tls_config(
            &ConnectionConfig::new("mysql", "test").with_param("ssl_mode", "VERIFY_IDENTITY"),
        )
        .unwrap();
        let error = MySqlConnection::connect(MySqlConnectOptions {
            host: "127.0.0.1".to_string(),
            port,
            database: None,
            user: None,
            password: None,
            ssl_opts: MysqlTlsConnector::build(&tls_config).unwrap(),
            ssl_optional: false,
            ssh_tunnel: None,
            ..Default::default()
        })
        .await
        .err()
        .unwrap();
        server.join().unwrap();

        assert!(
            error
                .to_string()
                .contains("Failed to connect to MySQL at 127.0.0.1"),
            "{error}"
        );
    }

    #[test]
    fn tunnel_verifies_certificate_against_real_host() {
        let verify_identity = build_tls_config(
            &ConnectionConfig::new("mysql", "test").with_param("ssl_mode", "VERIFY_IDENTITY"),
        )
        .unwrap();
        let ssl_opts = MysqlTlsConnector::build(&verify_identity).unwrap().unwrap();

        let tunneled = tls_name_for_tunnel(ssl_opts.clone(), true, "db.example.com");
        assert_eq!(tunneled.tls_hostname_override(), Some("db.example.com"));
        let direct = tls_name_for_tunnel(ssl_opts, false, "db.example.com");
        assert_eq!(direct.tls_hostname_override(), None);
    }

    #[test]
    fn mysql_ssh_enabled_requires_host_and_user() {
        let config = ConnectionConfig::new("mysql", "test").with_param("ssh_enabled", "true");

        let error = build_ssh_config(&config).unwrap_err();

        assert!(error.to_string().contains("ssh_host is required"));
    }
}
