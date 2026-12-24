//! Opens ClickHouse connections and describes the connection dialog.

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::{HeaderName, HeaderValue};
use zqlz_core::{
    Connection, ConnectionConfig, ConnectionField, ConnectionFieldOption, ConnectionFieldSchema,
    DatabaseDriver, DialectBundle, DialectInfo, DriverCapabilities, ObjectKindSupport,
    READ_ONLY_SESSION_PARAM, Result, SshAuthMethod, SshTunnelConfig, ZqlzError,
    dialect_bundle_from_legacy_info,
};
use zqlz_ssh_tunnel::SshTunnel;

use crate::client::{Client, Credentials};
use crate::connection;
use crate::dialect::clickhouse_dialect;

const CONFIG_TOML: &str = include_str!("../dialect/config.toml");
const HTTP_PORT: u16 = 8123;
const HTTPS_PORT: u16 = 8443;

pub(crate) const OBJECT_KINDS: ObjectKindSupport = ObjectKindSupport {
    tables: true,
    views: true,
    materialized_views: true,
    functions: true,
    procedures: false,
    triggers: false,
    sequences: false,
    types: true,
    events: false,
    domains: false,
    extensions: false,
};

/// ClickHouse database driver, over the server's HTTP interface.
pub struct ClickHouseDriver;

impl ClickHouseDriver {
    /// Create a new ClickHouse driver instance
    pub fn new() -> Self {
        Self
    }
}

impl Default for ClickHouseDriver {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TlsMode {
    Disable,
    Require,
    VerifyCa,
    VerifyFull,
}

impl TlsMode {
    fn from_config(config: &ConnectionConfig) -> Result<Self> {
        let Some(mode) = text(config, "ssl_mode") else {
            // Connections saved before there were modes have a checkbox, which verified fully.
            return Ok(if flag(config, "ssl", false) {
                Self::VerifyFull
            } else {
                Self::Disable
            });
        };
        Ok(match mode.to_ascii_lowercase().replace('_', "-").as_str() {
            "disable" | "disabled" => Self::Disable,
            "require" | "required" => Self::Require,
            "verify-ca" => Self::VerifyCa,
            "verify-full" | "verify-identity" => Self::VerifyFull,
            other => {
                return Err(ZqlzError::Configuration(format!(
                    "Invalid ClickHouse TLS mode: {other}"
                )));
            }
        })
    }

    fn is_on(self) -> bool {
        self != Self::Disable
    }
}

fn text(config: &ConnectionConfig, key: &str) -> Option<String> {
    config
        .get_string(key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn required(config: &ConnectionConfig, key: &str) -> Result<String> {
    text(config, key).ok_or_else(|| ZqlzError::Configuration(format!("{key} is required")))
}

fn flag(config: &ConnectionConfig, key: &str, default: bool) -> bool {
    text(config, key).map_or(default, |value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "true" | "1" | "yes" | "on"
        )
    })
}

fn number<T: std::str::FromStr>(config: &ConnectionConfig, key: &str) -> Result<Option<T>> {
    text(config, key)
        .map(|value| {
            value
                .parse()
                .map_err(|_| ZqlzError::Configuration(format!("Invalid number for {key}: {value}")))
        })
        .transpose()
}

fn host(config: &ConnectionConfig) -> String {
    text(config, "host").unwrap_or_else(|| "localhost".to_string())
}

fn port(config: &ConnectionConfig, tls: TlsMode) -> u16 {
    match config.port {
        0 if tls.is_on() => HTTPS_PORT,
        0 => HTTP_PORT,
        port => port,
    }
}

fn database(config: &ConnectionConfig) -> String {
    text(config, "database").unwrap_or_else(|| "default".to_string())
}

fn username(config: &ConnectionConfig) -> String {
    text(config, "username").unwrap_or_else(|| "default".to_string())
}

/// `name=value` pairs on lines of their own or between commas and semicolons.
fn pairs(config: &ConnectionConfig, key: &str) -> Result<Vec<(String, String)>> {
    let Some(entries) = text(config, key) else {
        return Ok(Vec::new());
    };
    let mut pairs = Vec::new();
    for entry in entries.split([',', ';', '\n']) {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((name, value)) = entry.split_once(['=', ':']) else {
            return Err(ZqlzError::Configuration(format!(
                "\"{entry}\" in {key} is not of the form name=value"
            )));
        };
        pairs.push((name.trim().to_string(), value.trim().to_string()));
    }
    Ok(pairs)
}

fn credentials(config: &ConnectionConfig) -> Result<Credentials> {
    let method = text(config, "auth_method").unwrap_or_else(|| "password".to_string());
    Ok(match method.as_str() {
        "password" => Credentials::Password {
            user: username(config),
            password: config.get_string("password").unwrap_or_default(),
        },
        "access_token" => Credentials::AccessToken(required(config, "access_token")?),
        "certificate" => {
            required(config, "ssl_client_cert")?;
            Credentials::Certificate {
                user: username(config),
            }
        }
        other => {
            return Err(ZqlzError::Configuration(format!(
                "Invalid ClickHouse sign-in method: {other}"
            )));
        }
    })
}

fn ssh_tunnel(
    config: &ConnectionConfig,
    remote_host: &str,
    remote_port: u16,
) -> Result<Option<SshTunnel>> {
    if !flag(config, "ssh_enabled", false) {
        return Ok(None);
    }
    let auth = match text(config, "ssh_auth_method").as_deref() {
        None | Some("password") => SshAuthMethod::password(required(config, "ssh_password")?),
        Some("private_key") => SshAuthMethod::PrivateKey {
            path: required(config, "ssh_private_key")?.into(),
            passphrase: text(config, "ssh_private_key_passphrase"),
        },
        Some("agent") => SshAuthMethod::agent(),
        Some(other) => {
            return Err(ZqlzError::Configuration(format!(
                "Invalid SSH auth method: {other}"
            )));
        }
    };
    let ssh = SshTunnelConfig {
        host: required(config, "ssh_host")?,
        port: number(config, "ssh_port")?.unwrap_or(22),
        username: required(config, "ssh_username")?,
        auth,
        timeout_seconds: number(config, "ssh_timeout_seconds")?.unwrap_or(30),
        keepalive_seconds: number(config, "ssh_keepalive_seconds")?.unwrap_or(0),
    };
    ssh.validate()?;
    SshTunnel::new(&ssh, remote_host, remote_port)
        .map(Some)
        .map_err(|error| ZqlzError::Connection(format!("Failed to establish SSH tunnel: {error}")))
}

fn read_file(path: &str, what: &str) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|error| {
        ZqlzError::Configuration(format!("Could not read the {what} {path}: {error}"))
    })
}

fn http_client(
    config: &ConnectionConfig,
    tls: TlsMode,
    host: &str,
    tunnel: Option<&SshTunnel>,
) -> Result<reqwest::Client> {
    let configuration = |error: reqwest::Error| ZqlzError::Configuration(error.to_string());
    let connect_timeout = number(config, "connect_timeout_seconds")?.unwrap_or(10);
    let mut builder = reqwest::Client::builder()
        // Database servers are reached directly, whatever proxy is set for the web.
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(connect_timeout))
        .tcp_keepalive(Duration::from_secs(30))
        // The server closes an idle connection after a few seconds, and a query sent on one
        // that is about to close is lost.
        .pool_idle_timeout(Duration::from_secs(2))
        .gzip(flag(config, "compression", false));
    if let Some(seconds) = number(config, "query_timeout_seconds")?.filter(|seconds| *seconds > 0) {
        builder = builder.timeout(Duration::from_secs(seconds));
    }
    if tunnel.is_some() {
        // The URL keeps the server's name, which its certificate and any proxy on the way
        // need, while the connection goes to the tunnel.
        builder = builder.resolve(host, ([127, 0, 0, 1], 0).into());
    }
    if tls.is_on() {
        builder = builder
            .danger_accept_invalid_certs(tls == TlsMode::Require)
            .danger_accept_invalid_hostnames(tls != TlsMode::VerifyFull);
        if let Some(path) = text(config, "ssl_ca_cert") {
            let certificates =
                reqwest::Certificate::from_pem_bundle(&read_file(&path, "CA certificate")?)
                    .map_err(configuration)?;
            builder = builder.tls_built_in_root_certs(false);
            for certificate in certificates {
                builder = builder.add_root_certificate(certificate);
            }
        }
        match (
            text(config, "ssl_client_cert"),
            text(config, "ssl_client_key"),
        ) {
            (Some(certificate), Some(key)) => {
                let identity = reqwest::Identity::from_pkcs8_pem(
                    &read_file(&certificate, "client certificate")?,
                    &read_file(&key, "client key")?,
                )
                .map_err(|error| {
                    ZqlzError::Configuration(format!(
                        "The client certificate or its key could not be read, which has to be an \
                         unencrypted PKCS#8 key (\"BEGIN PRIVATE KEY\"): {error}"
                    ))
                })?;
                builder = builder.identity(identity);
            }
            (None, None) => {}
            _ => {
                return Err(ZqlzError::Configuration(
                    "A client certificate needs both its certificate and its key".to_string(),
                ));
            }
        }
    }
    builder.build().map_err(configuration)
}

fn server_url(host: &str, port: u16, tls: TlsMode, path: Option<&str>) -> Result<url::Url> {
    let scheme = if tls.is_on() { "https" } else { "http" };
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    let path = path.unwrap_or("").trim_start_matches('/');
    url::Url::parse(&format!("{scheme}://{host}:{port}/{path}"))
        .map_err(|error| ZqlzError::Configuration(format!("Invalid ClickHouse address: {error}")))
}

fn client(
    config: &ConnectionConfig,
    tls: TlsMode,
    host: &str,
    tunnel: Option<&SshTunnel>,
) -> Result<Client> {
    let mut settings = pairs(config, "settings")?;
    if flag(config, "compression", false) {
        settings.push(("enable_http_compression".into(), "1".into()));
    }
    if flag(config, READ_ONLY_SESSION_PARAM, false) {
        // 2 refuses writes but still takes the settings that say how results are written.
        settings.retain(|(name, _)| name != "readonly");
        settings.push(("readonly".into(), "2".into()));
    }
    let mut headers: reqwest::header::HeaderMap =
        credentials(config)?.headers()?.into_iter().collect();
    for (name, value) in pairs(config, "headers")? {
        let invalid = || ZqlzError::Configuration(format!("Invalid HTTP header: {name}"));
        headers.insert(
            HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?,
            HeaderValue::from_str(&value).map_err(|_| invalid())?,
        );
    }
    Ok(Client {
        http: http_client(config, tls, host, tunnel)?,
        url: server_url(
            host,
            tunnel.map_or_else(|| port(config, tls), SshTunnel::local_port),
            tls,
            text(config, "http_path").as_deref(),
        )?,
        headers,
        settings,
        roles: text(config, "roles")
            .map(|roles| {
                roles
                    .split(',')
                    .map(|role| role.trim().to_string())
                    .filter(|role| !role.is_empty())
                    .collect()
            })
            .unwrap_or_default(),
        sends_settings: true,
        maps_as_pairs: false,
        tunnel_errors: tunnel.map(SshTunnel::forward_errors),
    })
}

#[async_trait]
impl DatabaseDriver for ClickHouseDriver {
    fn id(&self) -> &'static str {
        "clickhouse"
    }

    fn name(&self) -> &'static str {
        "clickhouse"
    }

    fn display_name(&self) -> &'static str {
        "ClickHouse"
    }

    fn version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    fn default_port(&self) -> Option<u16> {
        Some(HTTP_PORT)
    }

    fn icon_name(&self) -> &'static str {
        "clickhouse"
    }

    fn dialect_info(&self) -> DialectInfo {
        clickhouse_dialect()
    }

    fn dialect_bundle(&self) -> Option<&'static DialectBundle> {
        static BUNDLE: OnceLock<DialectBundle> = OnceLock::new();
        Some(BUNDLE.get_or_init(|| {
            dialect_bundle_from_legacy_info(CONFIG_TOML, &clickhouse_dialect(), "ClickHouse")
        }))
    }

    fn capabilities(&self) -> DriverCapabilities {
        DriverCapabilities {
            supports_transactions: false,
            supports_savepoints: false,
            supports_prepared_statements: true,
            supports_multiple_statements: true,
            supports_returning: false,
            supports_upsert: false,
            supports_window_functions: true,
            supports_cte: true,
            supports_json: true,
            supports_full_text_search: true,
            supports_stored_procedures: false,
            // A database *is* the namespace, so there is no schema level inside
            // one (NamespaceModel::DatabasesOnly).
            supports_schemas: false,
            supports_multiple_databases: true,
            supports_streaming: true,
            supports_cancellation: true,
            supports_explain: true,
            supports_foreign_keys: false,
            supports_views: true,
            supports_triggers: false,
            supports_ssl: true,
            max_identifier_length: Some(255),
            max_parameters: None,
        }
    }

    fn object_kinds(&self) -> ObjectKindSupport {
        OBJECT_KINDS
    }

    fn default_schema_name(&self) -> Option<&'static str> {
        None
    }

    #[tracing::instrument(skip(self, config), fields(host = config.get_string("host").as_deref()))]
    async fn connect(&self, config: &ConnectionConfig) -> Result<Arc<dyn Connection>> {
        let tls = TlsMode::from_config(config)?;
        let host = host(config);
        let tunnel = ssh_tunnel(config, &host, port(config, tls))?;
        let client = client(config, tls, &host, tunnel.as_ref())?;
        let connection = connection::open(
            client,
            database(config),
            flag(config, "keep_session", true),
            text(config, "cluster"),
            tunnel,
        )
        .await?;
        Ok(Arc::new(connection))
    }

    #[tracing::instrument(skip(self, config))]
    async fn test_connection(&self, config: &ConnectionConfig) -> Result<()> {
        self.connect(config).await?.close().await
    }

    fn parse_connection_string(&self, conn_str: &str) -> Result<ConnectionConfig> {
        let conn_str = conn_str.trim();
        let address = conn_str.strip_prefix("jdbc:").unwrap_or(conn_str);
        // `jdbc:clickhouse:https://…` names the protocol a second time.
        let address = address
            .strip_prefix("clickhouse:")
            .or_else(|| address.strip_prefix("ch:"))
            .filter(|rest| rest.starts_with("http://") || rest.starts_with("https://"))
            .unwrap_or(address);
        let invalid = |reason: &str| {
            ZqlzError::Configuration(format!("Invalid ClickHouse connection string: {reason}"))
        };
        let url = url::Url::parse(address).map_err(|error| invalid(&error.to_string()))?;
        let mut tls = match url.scheme() {
            "clickhouse" | "ch" | "http" | "tcp" => false,
            "clickhouses" | "chs" | "https" => true,
            other => return Err(invalid(&format!("\"{other}\" is not a ClickHouse address"))),
        };
        let decode = |text: &str| percent_decode(text);
        let mut config = ConnectionConfig::new("clickhouse", "ClickHouse");
        config.host = url
            .host_str()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| invalid("it names no host"))?
            .trim_matches(['[', ']'])
            .to_string();
        config.port = url.port_or_known_default().unwrap_or(0);
        config.username = Some(decode(url.username())).filter(|name| !name.is_empty());
        config.password = url.password().map(decode);
        config.database =
            Some(decode(url.path().trim_matches('/'))).filter(|name| !name.is_empty());
        let mut settings = Vec::new();
        for (name, value) in url.query_pairs() {
            match name.as_ref() {
                "database" => config.database = Some(value.into_owned()),
                "user" | "username" => config.username = Some(value.into_owned()),
                "password" => config.password = Some(value.into_owned()),
                "ssl" | "secure" => tls = matches!(value.as_ref(), "true" | "1" | "strict"),
                "ssl_mode" | "sslmode" => {
                    tls = !value.starts_with("disable") && value != "none";
                    let mode = if value == "strict" {
                        "verify-full"
                    } else {
                        &value
                    };
                    config.params.insert("ssl_mode".into(), mode.to_string());
                }
                known if FIELD_IDS.contains(&known) => {
                    config.params.insert(known.to_string(), value.into_owned());
                }
                _ => settings.push(format!("{name}={value}")),
            }
        }
        // 80 and 443 stand for "no port given" with the http schemes.
        if matches!(config.port, 80 | 443) && url.port().is_none() {
            config.port = 0;
        }
        if config.port == 0 {
            config.port = if tls { HTTPS_PORT } else { HTTP_PORT };
        }
        config
            .params
            .entry("ssl_mode".into())
            .or_insert_with(|| if tls { "verify-full" } else { "disable" }.to_string());
        if !settings.is_empty() {
            config.params.insert("settings".into(), settings.join(", "));
        }
        Ok(config)
    }

    fn build_connection_string(&self, config: &ConnectionConfig) -> String {
        let tls = TlsMode::from_config(config).unwrap_or(TlsMode::Disable);
        let Ok(mut url) = server_url(&host(config), port(config, tls), tls, None) else {
            return String::new();
        };
        let user = username(config);
        let password = config.get_string("password").unwrap_or_default();
        // Fails only for addresses without a host.
        if user != "default" || !password.is_empty() {
            let _ = url.set_username(&user);
        }
        if !password.is_empty() {
            let _ = url.set_password(Some(&password));
        }
        url.set_path(&database(config));
        url.to_string()
    }

    fn connection_string_help(&self) -> &'static str {
        "clickhouse://user:password@host:port/database, where the port is 8123 unless given, or clickhouses:// and https:// for TLS. Other parameters, such as ?max_execution_time=60, become settings."
    }

    fn connection_field_schema(&self) -> ConnectionFieldSchema {
        connection_fields()
    }
}

fn percent_decode(text: &str) -> String {
    // `form_urlencoded` also turns "+" into a space, which it does not mean here.
    url::form_urlencoded::parse(format!("v={}", text.replace('+', "%2B")).as_bytes())
        .next()
        .map(|(_, value)| value.into_owned())
        .unwrap_or_default()
}

/// Fields that a connection string may name as parameters; anything else is a server setting.
const FIELD_IDS: &[&str] = &[
    "auth_method",
    "access_token",
    "cluster",
    "roles",
    "headers",
    "http_path",
    "compression",
    "keep_session",
    "connect_timeout_seconds",
    "query_timeout_seconds",
    "ssl_ca_cert",
    "ssl_client_cert",
    "ssl_client_key",
];

fn connection_fields() -> ConnectionFieldSchema {
    let option = |value: &'static str, label: &'static str| ConnectionFieldOption {
        value: Cow::Borrowed(value),
        label: Cow::Borrowed(label),
    };
    ConnectionFieldSchema {
        title: Cow::Borrowed("ClickHouse Connection"),
        fields: vec![
            ConnectionField::text("host", "Host")
                .placeholder("localhost")
                .default_value("localhost")
                .required()
                .width(0.7)
                .row_group(1),
            ConnectionField::number("port", "Port")
                .placeholder("8123")
                .default_value("8123")
                .help_text("HTTP interface port, usually 8443 with TLS")
                .width(0.3)
                .row_group(1),
            ConnectionField::text("database", "Database")
                .placeholder("default")
                .default_value("default"),
            ConnectionField::text("username", "Username")
                .placeholder("default")
                .default_value("default")
                .width(0.5)
                .row_group(2),
            ConnectionField::password("password", "Password")
                .width(0.5)
                .row_group(2),
            ConnectionField::select(
                "ssl_mode",
                "TLS Mode",
                vec![
                    option("disable", "Disabled"),
                    option("require", "Required, without checking the certificate"),
                    option("verify-ca", "Verify the certificate"),
                    option("verify-full", "Verify the certificate and host name"),
                ],
            )
            .default_value("disable")
            .tab("ssl"),
            ConnectionField::file_path("ssl_ca_cert", "CA Certificate")
                .with_extensions(vec!["pem", "crt", "cer"])
                .help_text("Only certificates signed by it are accepted")
                .tab("ssl"),
            ConnectionField::file_path("ssl_client_cert", "Client Certificate")
                .with_extensions(vec!["pem", "crt", "cer"])
                .width(0.5)
                .row_group(3)
                .tab("ssl"),
            ConnectionField::file_path("ssl_client_key", "Client Key")
                .with_extensions(vec!["pem", "key"])
                .help_text("An unencrypted PKCS#8 key")
                .width(0.5)
                .row_group(3)
                .tab("ssl"),
            ConnectionField::boolean("ssh_enabled", "Use SSH Tunnel").tab("ssh"),
            ConnectionField::text("ssh_host", "SSH Host")
                .placeholder("bastion.example.com")
                .width(0.7)
                .row_group(4)
                .tab("ssh"),
            ConnectionField::number("ssh_port", "SSH Port")
                .placeholder("22")
                .default_value("22")
                .width(0.3)
                .row_group(4)
                .tab("ssh"),
            ConnectionField::text("ssh_username", "SSH Username").tab("ssh"),
            ConnectionField::select(
                "ssh_auth_method",
                "SSH Authentication",
                vec![
                    option("password", "Password"),
                    option("private_key", "Private Key"),
                    option("agent", "SSH Agent"),
                ],
            )
            .default_value("password")
            .tab("ssh"),
            ConnectionField::password("ssh_password", "SSH Password").tab("ssh"),
            ConnectionField::file_path("ssh_private_key", "SSH Private Key")
                .placeholder("~/.ssh/id_rsa")
                .tab("ssh"),
            ConnectionField::password("ssh_private_key_passphrase", "SSH Key Passphrase")
                .tab("ssh"),
            ConnectionField::number("ssh_timeout_seconds", "SSH Timeout (seconds)")
                .default_value("30")
                .width(0.5)
                .row_group(5)
                .tab("ssh"),
            ConnectionField::number("ssh_keepalive_seconds", "SSH Keepalive (seconds)")
                .default_value("0")
                .width(0.5)
                .row_group(5)
                .tab("ssh"),
            ConnectionField::select(
                "auth_method",
                "Sign In With",
                vec![
                    option("password", "Password"),
                    option("access_token", "Access Token (JWT)"),
                    option("certificate", "Client Certificate"),
                ],
            )
            .default_value("password")
            .tab("advanced"),
            ConnectionField::password("access_token", "Access Token")
                .help_text("Used when signing in with an access token, as in ClickHouse Cloud")
                .tab("advanced"),
            ConnectionField::text("roles", "Roles")
                .placeholder("analyst, reader")
                .help_text("Roles to use instead of the user's default ones")
                .width(0.5)
                .row_group(6)
                .tab("advanced"),
            ConnectionField::text("cluster", "Cluster")
                .help_text("Filled in for ON CLUSTER in the forms")
                .width(0.5)
                .row_group(6)
                .tab("advanced"),
            ConnectionField::text("settings", "Settings")
                .placeholder("max_execution_time=60, max_threads=4")
                .help_text("ClickHouse settings for every query of the connection")
                .tab("advanced"),
            ConnectionField::text("headers", "HTTP Headers")
                .placeholder("X-Proxy-Key=abc")
                .help_text("Extra headers for a proxy in front of the server")
                .width(0.5)
                .row_group(7)
                .tab("advanced"),
            ConnectionField::text("http_path", "HTTP Path")
                .placeholder("/")
                .help_text("Path of the server behind a proxy")
                .width(0.5)
                .row_group(7)
                .tab("advanced"),
            ConnectionField::boolean("keep_session", "Keep Session")
                .default_value("true")
                .help_text("Keeps SET, USE and temporary tables between queries")
                .width(0.5)
                .row_group(8)
                .tab("advanced"),
            ConnectionField::boolean("compression", "Compress Results")
                .help_text("Saves traffic on slow networks")
                .width(0.5)
                .row_group(8)
                .tab("advanced"),
            ConnectionField::number("connect_timeout_seconds", "Connect Timeout (seconds)")
                .default_value("10")
                .width(0.5)
                .row_group(9)
                .tab("advanced"),
            ConnectionField::number("query_timeout_seconds", "Query Timeout (seconds)")
                .default_value("0")
                .help_text("0 waits as long as the query runs")
                .width(0.5)
                .row_group(9)
                .tab("advanced"),
        ],
    }
}

#[cfg(test)]
#[path = "driver_tests.rs"]
mod tests;
