//! PostgreSQL driver implementation

mod connection;
mod dialect;
mod driver;
mod explain;
mod schema;

pub use connection::{
    ClientTarget, CopyIn, CopyOut, Notification, PostgresConnectOptions, PostgresConnection,
};
pub use dialect::postgres_dialect;
pub use driver::PostgresDriver;
pub use explain::parse_postgres_explain_result;
pub use zqlz_ssh_tunnel::{SshTunnel as PostgresSshTunnel, SshTunnelError};
