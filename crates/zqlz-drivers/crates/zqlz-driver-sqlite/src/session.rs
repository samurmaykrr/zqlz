//! State kept per connection rather than in the file: the query time limit and the
//! record of changed rows.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use parking_lot::Mutex;
use rusqlite::Connection as RusqliteConnection;
use rusqlite::hooks::Action;
use rusqlite::limits::Limit;
use zqlz_core::{Result, ZqlzError};

use crate::SqliteConnection;

/// How many SQLite instructions run between two looks at the clock.
const INSTRUCTIONS_PER_CHECK: i32 = 1000;
const MAX_RECENT_CHANGES: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChange {
    pub at: SystemTime,
    pub kind: ChangeKind,
    pub table: String,
    pub row_id: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChangeCounts {
    pub inserted: u64,
    pub updated: u64,
    pub deleted: u64,
}

/// Rows this connection changed and committed while recording.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChangeLog {
    pub tables: BTreeMap<String, ChangeCounts>,
    /// Oldest first.
    pub recent: VecDeque<RowChange>,
    /// Changed rows SQLite does not name: a `DELETE` without `WHERE`, or a table
    /// without row ids.
    pub unlisted: u64,
}

impl ChangeLog {
    fn push(&mut self, change: RowChange) {
        let counts = match self.tables.get_mut(&change.table) {
            Some(counts) => counts,
            None => self.tables.entry(change.table.clone()).or_default(),
        };
        match change.kind {
            ChangeKind::Insert => counts.inserted += 1,
            ChangeKind::Update => counts.updated += 1,
            ChangeKind::Delete => counts.deleted += 1,
        }
        if self.recent.len() == MAX_RECENT_CHANGES {
            self.recent.pop_front();
        }
        self.recent.push_back(change);
    }

    fn append(&mut self, other: ChangeLog) {
        for (table, counts) in other.tables {
            let total = self.tables.entry(table).or_default();
            total.inserted += counts.inserted;
            total.updated += counts.updated;
            total.deleted += counts.deleted;
        }
        self.recent.extend(other.recent);
        let excess = self.recent.len().saturating_sub(MAX_RECENT_CHANGES);
        self.recent.drain(..excess);
        self.unlisted += other.unlisted;
    }
}

#[derive(Default)]
struct Recorder {
    committed: ChangeLog,
    /// Changes of the open transaction, dropped if it rolls back.
    // ponytail: a rollback to a savepoint, or a failed statement inside an open
    // transaction, keeps its rows here. Track savepoints if that misleads anyone.
    pending: ChangeLog,
    statement_rows: u64,
}

#[derive(Default)]
pub(crate) struct Session {
    time_limit_seconds: AtomicU64,
    time_limit_pauses: AtomicUsize,
    recording: AtomicBool,
    recorder: Arc<Mutex<Recorder>>,
}

impl Session {
    /// Runs one statement under the time limit, recording the rows it changes.
    pub(crate) fn run<T>(
        &self,
        conn: &RusqliteConnection,
        statement: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.limited(conn, || self.recorded(conn, statement))
    }

    fn limited<T>(
        &self,
        conn: &RusqliteConnection,
        statement: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let seconds = self.time_limit_seconds.load(Ordering::Relaxed);
        if seconds == 0 || self.time_limit_pauses.load(Ordering::Relaxed) > 0 {
            return statement();
        }
        let limit = Duration::from_secs(seconds);
        let started = Instant::now();
        let expired = Arc::new(AtomicBool::new(false));
        conn.progress_handler(
            INSTRUCTIONS_PER_CHECK,
            Some({
                let expired = expired.clone();
                move || {
                    let is_late = started.elapsed() >= limit;
                    if is_late {
                        expired.store(true, Ordering::Relaxed);
                    }
                    is_late
                }
            }),
        );
        let result = statement();
        conn.progress_handler(0, None::<fn() -> bool>);
        match result {
            Err(_) if expired.load(Ordering::Relaxed) => Err(ZqlzError::Other(format!(
                "Stopped after {seconds} s, this connection's query time limit"
            ))),
            result => result,
        }
    }

    fn recorded<T>(
        &self,
        conn: &RusqliteConnection,
        statement: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if !self.recording.load(Ordering::Relaxed) {
            return statement();
        }
        self.recorder.lock().statement_rows = 0;
        let changes_before = conn.total_changes();
        let result = statement()?;
        let changed = conn.total_changes().saturating_sub(changes_before);
        let mut recorder = self.recorder.lock();
        let unlisted = changed.saturating_sub(recorder.statement_rows);
        if conn.is_autocommit() {
            recorder.committed.unlisted += unlisted;
        } else {
            recorder.pending.unlisted += unlisted;
        }
        Ok(result)
    }
}

/// Lifts the query time limit until dropped.
pub struct TimeLimitPause(Arc<Session>);

impl Drop for TimeLimitPause {
    fn drop(&mut self) {
        self.0.time_limit_pauses.fetch_sub(1, Ordering::Relaxed);
    }
}

impl SqliteConnection {
    /// Seconds a statement may run before it is stopped; 0 means no limit.
    pub fn time_limit(&self) -> u64 {
        self.session.time_limit_seconds.load(Ordering::Relaxed)
    }

    pub fn set_time_limit(&self, seconds: u64) {
        self.session
            .time_limit_seconds
            .store(seconds, Ordering::Relaxed);
    }

    /// For work that is meant to take long, such as a vacuum.
    pub fn pause_time_limit(&self) -> TimeLimitPause {
        self.session
            .time_limit_pauses
            .fetch_add(1, Ordering::Relaxed);
        TimeLimitPause(self.session.clone())
    }

    pub fn is_recording_changes(&self) -> bool {
        self.session.recording.load(Ordering::Relaxed)
    }

    /// Starting clears the previous record. Every changed row costs a call while on.
    pub fn record_changes(&self, enabled: bool) {
        let conn = self.conn.lock();
        if enabled {
            let recorder = &self.session.recorder;
            *recorder.lock() = Recorder::default();
            conn.update_hook(Some({
                let recorder = recorder.clone();
                move |action: Action, schema: &str, table: &str, row_id: i64| {
                    let kind = match action {
                        Action::SQLITE_INSERT => ChangeKind::Insert,
                        Action::SQLITE_UPDATE => ChangeKind::Update,
                        Action::SQLITE_DELETE => ChangeKind::Delete,
                        _ => return,
                    };
                    let mut recorder = recorder.lock();
                    recorder.statement_rows += 1;
                    recorder.pending.push(RowChange {
                        at: SystemTime::now(),
                        kind,
                        table: match schema {
                            "main" => table.to_string(),
                            _ => format!("{schema}.{table}"),
                        },
                        row_id,
                    });
                }
            }));
            conn.commit_hook(Some({
                let recorder = recorder.clone();
                move || {
                    let mut recorder = recorder.lock();
                    let pending = std::mem::take(&mut recorder.pending);
                    recorder.committed.append(pending);
                    false
                }
            }));
            conn.rollback_hook(Some({
                let recorder = recorder.clone();
                move || recorder.lock().pending = ChangeLog::default()
            }));
        } else {
            conn.update_hook(None::<fn(Action, &str, &str, i64)>);
            conn.commit_hook(None::<fn() -> bool>);
            conn.rollback_hook(None::<fn()>);
        }
        self.session.recording.store(enabled, Ordering::Relaxed);
    }

    pub fn changes(&self) -> ChangeLog {
        self.session.recorder.lock().committed.clone()
    }

    /// The engine's built-in limits, as `(label, value)`.
    pub fn limits(&self) -> Vec<(&'static str, i32)> {
        let conn = self.conn.lock();
        [
            ("Value or row bytes", Limit::SQLITE_LIMIT_LENGTH),
            ("Statement bytes", Limit::SQLITE_LIMIT_SQL_LENGTH),
            ("Columns", Limit::SQLITE_LIMIT_COLUMN),
            ("Parameters", Limit::SQLITE_LIMIT_VARIABLE_NUMBER),
            ("Expression depth", Limit::SQLITE_LIMIT_EXPR_DEPTH),
            ("Compound SELECT terms", Limit::SQLITE_LIMIT_COMPOUND_SELECT),
            ("Function arguments", Limit::SQLITE_LIMIT_FUNCTION_ARG),
            ("Attached databases", Limit::SQLITE_LIMIT_ATTACHED),
            (
                "LIKE pattern bytes",
                Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH,
            ),
            ("Trigger depth", Limit::SQLITE_LIMIT_TRIGGER_DEPTH),
            ("Statement instructions", Limit::SQLITE_LIMIT_VDBE_OP),
            ("Worker threads", Limit::SQLITE_LIMIT_WORKER_THREADS),
        ]
        .into_iter()
        .map(|(label, limit)| (label, conn.limit(limit)))
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zqlz_core::Connection;

    const ENDLESS: &str =
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT COUNT(*) FROM n";

    #[tokio::test]
    async fn a_query_past_the_time_limit_is_stopped() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        connection.set_time_limit(1);
        let error = connection.query(ENDLESS, &[]).await.expect_err("stopped");
        assert!(error.to_string().contains("time limit"), "{error}");
        connection
            .query("SELECT 1", &[])
            .await
            .expect("the next query has its own time");

        let transaction = connection.begin_transaction().await.expect("begin");
        assert!(transaction.execute(ENDLESS, &[]).await.is_err());
        transaction.rollback().await.expect("rollback");

        let pause = connection.pause_time_limit();
        let finite = ENDLESS.replace("FROM n)", "FROM n WHERE i < 8000000)");
        connection.query(&finite, &[]).await.expect("not limited");
        drop(pause);
    }

    #[tokio::test]
    async fn changes_are_counted_once_committed() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        let run = async |sql: &str| {
            connection.execute(sql, &[]).await.expect(sql);
        };
        run("CREATE TABLE t (id INTEGER PRIMARY KEY, a)").await;
        run("CREATE TABLE keyed (id TEXT PRIMARY KEY) WITHOUT ROWID").await;
        run("INSERT INTO t VALUES (1, 1)").await;

        connection.record_changes(true);
        run("INSERT INTO t VALUES (2, 1), (3, 1)").await;
        run("UPDATE t SET a = 2 WHERE id = 3").await;
        run("INSERT INTO keyed VALUES ('x')").await;

        let transaction = connection.begin_transaction().await.expect("begin");
        transaction
            .execute("DELETE FROM t WHERE id = 1", &[])
            .await
            .expect("delete");
        assert_eq!(connection.changes().tables["t"].deleted, 0);
        transaction.rollback().await.expect("rollback");

        let transaction = connection.begin_transaction().await.expect("begin");
        transaction
            .execute("DELETE FROM t WHERE id = 2", &[])
            .await
            .expect("delete");
        transaction.commit().await.expect("commit");

        let log = connection.changes();
        assert_eq!(
            log.tables["t"],
            ChangeCounts {
                inserted: 2,
                updated: 1,
                deleted: 1
            }
        );
        assert_eq!(log.unlisted, 1, "the WITHOUT ROWID insert");
        let last = log.recent.back().expect("recent");
        assert_eq!((last.kind, last.row_id), (ChangeKind::Delete, 2));

        run("DELETE FROM t").await;
        assert_eq!(connection.changes().unlisted, 3);

        connection.record_changes(false);
        run("INSERT INTO t VALUES (9, 1)").await;
        assert_eq!(connection.changes().tables["t"].inserted, 2);
        assert!(connection.limits().iter().all(|(_, value)| *value >= 0));
    }
}
