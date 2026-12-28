//! SQLite database driver implementation

mod connection;
mod dialect;
mod driver;
mod dump;
mod explain;
pub mod maintenance;
pub mod pragma;
mod restore;
mod schema;
mod session;
mod worker;

pub use connection::{
    DatabaseFileInfo, ExecuteMultiResult, SqliteConnection, SqliteOpenMode, SqliteOpenOptions,
};
pub use dialect::sqlite_dialect;
pub use driver::SqliteDriver;
pub use explain::{parse_sqlite_explain_result, sqlite_query_result_to_plan_text};
pub use session::{ChangeCounts, ChangeKind, ChangeLog, RowChange, TimeLimitPause};
#[cfg(any(test, feature = "test-support"))]
pub use worker::run_on_calling_thread;
