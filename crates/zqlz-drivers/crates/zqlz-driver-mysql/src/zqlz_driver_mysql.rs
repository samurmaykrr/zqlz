//! MySQL/MariaDB driver implementation

mod client_target;
mod connection;
mod dialect;
mod driver;
mod explain;
mod schema;
mod ssh;
mod tls;

pub use client_target::ClientTarget;
pub use connection::{LoadOutcome, MySqlConnectOptions, MySqlConnection, format_vector_value};
pub use dialect::mysql_dialect;
pub use driver::MySqlDriver;
pub use explain::{mysql_query_result_to_plan_text, parse_mysql_explain_result};
pub use ssh::{MysqlSshTunnel, MysqlSshTunnelError};
pub use tls::{MysqlTlsConnector, MysqlTlsError, tls_mode_to_ssl_mode};
