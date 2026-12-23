/// How another program, such as `mysqldump`, reaches the server a connection reached. A tunnel
/// lives as long as the connection does, so `host` and `port` are the tunnel's end when there is one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientTarget {
    pub host: String,
    pub port: u16,
    /// A Unix socket path; the clients use it instead of `host` and `port`.
    pub socket: Option<String>,
    pub database: Option<String>,
    pub user: Option<String>,
    pub password: Option<String>,
    /// `DISABLED`, `PREFERRED`, `REQUIRED`, `VERIFY_CA` or `VERIFY_IDENTITY`.
    pub ssl_mode: String,
    pub ssl_ca_cert: Option<String>,
    pub ssl_client_cert: Option<String>,
    pub ssl_client_key: Option<String>,
}
