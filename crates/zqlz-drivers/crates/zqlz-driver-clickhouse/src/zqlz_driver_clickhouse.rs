//! ClickHouse driver for ZQLZ Database IDE
//!
//! ClickHouse is a column-oriented database management system for online analytical processing.
//! The driver talks to its HTTP interface, which every version and hosted service has.

mod catalog;
mod client;
mod connection;
mod dialect;
mod driver;
mod explain;
mod forms;
mod panel;
mod schema;
mod sql;
mod types;

pub use connection::ClickHouseConnection;
pub use dialect::clickhouse_dialect;
pub use driver::ClickHouseDriver;
pub use explain::parse_clickhouse_explain_result;
