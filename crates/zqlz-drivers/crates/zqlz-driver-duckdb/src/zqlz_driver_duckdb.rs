//! DuckDB driver for ZQLZ Database IDE
//!
//! DuckDB is an in-process analytical database management system.
//! It's optimized for OLAP workloads and supports running queries
//! directly on Parquet files and other data sources.

mod connection;
mod dialect;
mod driver;
#[cfg(test)]
mod driver_tests;
mod explain;
mod forms;
mod instances;
mod names;
mod panel;
mod schema;
#[cfg(test)]
mod schema_tests;
mod values;

pub use connection::{DuckDbCancelHandle, DuckDbConnection};
pub use dialect::duckdb_dialect;
pub use driver::DuckDbDriver;
pub use explain::parse_duckdb_explain_result;
