//! The pinned user session, and the statement runner it shares with the pool.
//!
//! User `query`/`execute` calls all run on ONE dedicated connection so session
//! state survives between calls: `SET @x`, `USE db`, temporary tables, and
//! `BEGIN` ... `COMMIT` across separate statements, exactly like a `mysql`
//! prompt (and like the PostgreSQL driver's single client). The pool is left to
//! schema introspection, so catalog queries never queue behind a running user
//! statement and never inherit user session state or an open transaction.
use super::sql_text;
use super::*;
use std::sync::atomic::AtomicU32;
use std::time::{Duration, Instant};

/// An idle session is pinged before use once it has been quiet this long, so a
/// connection the server or a NAT gateway dropped is replaced up front instead
/// of failing the user's statement.
const IDLE_PING_AFTER: Duration = Duration::from_secs(10);

/// A ping that has not been answered by now means the transport is gone.
const PING_TIMEOUT: Duration = Duration::from_secs(5);

/// `SHOW WARNINGS` can list up to `max_error_count` (1024) rows; a bulk insert
/// that truncates every row would bury the result panel.
const MAX_REPORTED_WARNINGS: usize = 50;

/// Longest a statement waits for an earlier cancel's `KILL QUERY` to land, so
/// the kill cannot hit it instead. A kill needs a fresh connection, which on a
/// remote host or tunnel takes a full handshake.
const KILL_SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

const TRANSACTION_LOST_ERROR: &str = "The server connection was lost while a transaction \
was open, so the server rolled it back; the statement was not run";

const RECONNECT_NOTICE: &str = "The server connection was lost and has been re-established; \
session state (variables, current database, open transaction) was reset";

/// Shared between the session and its cancel handle.
#[derive(Default)]
pub(crate) struct SessionControl {
    /// Server-side thread id of the session connection (0 until connected).
    connection_id: AtomicU32,
    /// A user statement is executing right now.
    pub(super) running: AtomicBool,
    closed: AtomicBool,
    /// Cancels whose `KILL QUERY` has not reached the server yet.
    kills_pending: AtomicUsize,
}

struct SessionSlot {
    conn: Option<Conn>,
    last_used: Instant,
    /// A connection existed before; if `conn` is `None` again it was lost.
    was_established: bool,
    /// Counts connections opened, so a transaction can tell it is still on
    /// the connection it began on.
    generation: u64,
    /// Set when a lost session was replaced, until a user-facing statement
    /// reports it: a background lookup that happened to reconnect must not
    /// swallow it.
    pending_notice: Option<String>,
}

/// How a statement uses the session.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RunMode {
    /// A user statement: waits its turn and reports a pending reconnect notice.
    User,
    /// Waits its turn, but its warnings never reach the user.
    Quiet,
    /// Runs only if the session is free right now.
    IfIdle,
}

/// What `run_statement` reports about the warnings a statement raised.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WarningReport {
    Ignore,
    /// Only how many: `SHOW WARNINGS` would reset the `ROW_COUNT()` /
    /// `FOUND_ROWS()` that the next statement reads.
    Count,
    /// The `SHOW WARNINGS` list.
    Text,
}

pub(crate) struct Session {
    opts: Opts,
    slot: Arc<tokio::sync::Mutex<SessionSlot>>,
    pub(super) control: Arc<SessionControl>,
    cancel_epoch: Arc<AtomicU64>,
    in_flight: InFlight,
}

impl Session {
    pub(crate) fn new(opts: Opts, cancel_epoch: Arc<AtomicU64>, in_flight: InFlight) -> Self {
        Self {
            opts,
            slot: Arc::new(tokio::sync::Mutex::new(SessionSlot {
                conn: None,
                last_used: Instant::now(),
                was_established: false,
                generation: 0,
                pending_notice: None,
            })),
            control: Arc::new(SessionControl::default()),
            cancel_epoch,
            in_flight,
        }
    }

    pub(crate) fn options(&self) -> Opts {
        self.opts.clone()
    }

    pub(crate) fn cancel_handle(&self) -> MySqlCancelHandle {
        MySqlCancelHandle {
            cancel_epoch: self.cancel_epoch.clone(),
            control: self.control.clone(),
            opts: self.opts.clone(),
        }
    }

    /// Run `sql` on the session, waiting for any statement already running.
    pub(crate) async fn run(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.run_waiting(sql, params, RunMode::User, None, WarningReport::Text)
            .await
            .map(|(result, _)| result)
    }

    /// Like `run`, for a batch statement followed by `next_statement`.
    pub(crate) async fn run_before(
        &self,
        sql: &str,
        params: &[Value],
        next_statement: Option<&str>,
    ) -> Result<QueryResult> {
        let warnings = if next_statement.is_some_and(sql_text::reads_previous_row_counts) {
            WarningReport::Count
        } else {
            WarningReport::Text
        };
        self.run_waiting(sql, params, RunMode::User, None, warnings)
            .await
            .map(|(result, _)| result)
    }

    /// Like `run`, for internal statements whose warnings are discarded; a
    /// pending reconnect notice stays for the next user statement.
    pub(crate) async fn run_quiet(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.run_waiting(sql, params, RunMode::Quiet, None, WarningReport::Text)
            .await
            .map(|(result, _)| result)
    }

    /// Like `run`, also returning the connection generation it ran on. With
    /// `expected_generation`, fails instead of running on a newer connection.
    pub(crate) async fn run_on_generation(
        &self,
        sql: &str,
        params: &[Value],
        expected_generation: Option<u64>,
    ) -> Result<(QueryResult, u64)> {
        self.run_waiting(
            sql,
            params,
            RunMode::User,
            expected_generation,
            WarningReport::Text,
        )
        .await
    }

    /// Run `sql` only if the session is free right now; `None` if a statement
    /// is running. For background lookups that must not queue behind the user.
    pub(crate) async fn run_if_idle(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<Option<QueryResult>> {
        self.run_inner(sql, params, RunMode::IfIdle, None, WarningReport::Text)
            .await
            .map(|outcome| outcome.map(|(result, _)| result))
    }

    async fn run_waiting(
        &self,
        sql: &str,
        params: &[Value],
        mode: RunMode,
        expected_generation: Option<u64>,
        warnings: WarningReport,
    ) -> Result<(QueryResult, u64)> {
        self.run_inner(sql, params, mode, expected_generation, warnings)
            .await?
            .ok_or_else(|| ZqlzError::Query("MySQL session statement was not run".to_string()))
    }

    async fn run_inner(
        &self,
        sql: &str,
        params: &[Value],
        mode: RunMode,
        expected_generation: Option<u64>,
        warnings: WarningReport,
    ) -> Result<Option<(QueryResult, u64)>> {
        if self.control.closed.load(Ordering::SeqCst) {
            return Err(ZqlzError::Connection(
                "MySQL connection is closed".to_string(),
            ));
        }
        let sql = sql.to_string();
        let params = params.to_vec();
        let _in_flight = self.in_flight.enter();
        let slot = self.slot.clone();
        let control = self.control.clone();
        let opts = self.opts.clone();
        let cancel_epoch = self.cancel_epoch.clone();

        get_mysql_runtime()
            .spawn(async move {
                let mut slot = if mode == RunMode::IfIdle {
                    match slot.try_lock_owned() {
                        Ok(slot) if control.kills_pending.load(Ordering::SeqCst) == 0 => slot,
                        _ => return Ok(None),
                    }
                } else {
                    slot.lock_owned().await
                };
                wait_for_pending_kills(&control).await;

                slot.ensure_connected(&opts, &control).await?;
                let generation = slot.generation;
                if expected_generation.is_some_and(|expected| expected != generation) {
                    return Err(ZqlzError::Connection(TRANSACTION_LOST_ERROR.to_string()));
                }
                // Taken after the lock so a cancel aimed at the statement ahead
                // of this one in the queue does not abort this one too.
                let epoch_at_start = cancel_epoch.load(Ordering::SeqCst);
                let Some(conn) = slot.conn.as_mut() else {
                    return Err(ZqlzError::Connection(
                        "MySQL session connection is not available".to_string(),
                    ));
                };

                control.running.store(true, Ordering::SeqCst);
                let outcome = run_statement(
                    conn,
                    &sql,
                    &params,
                    Some((&cancel_epoch, epoch_at_start)),
                    warnings,
                )
                .await;
                control.running.store(false, Ordering::SeqCst);
                slot.last_used = Instant::now();

                // Only a dead transport maps to `Connection`; SQL errors keep the
                // session (and whatever state it holds) intact.
                if matches!(outcome, Err(ZqlzError::Connection(_))) {
                    slot.drop_connection(&control);
                }

                let mut result = outcome?;
                if mode == RunMode::User
                    && let Some(notice) = slot.pending_notice.take()
                {
                    result.warnings.insert(0, notice);
                }
                Ok(Some((result, generation)))
            })
            .await
            .map_err(|e| ZqlzError::Query(format!("MySQL query task failed: {}", e)))?
    }

    /// Runs one `LOCAL INFILE` statement on the session, feeding `data` to whatever file it names.
    /// Nothing is kept unless the server loaded `expected_rows` rows without a warning. `LOCAL`
    /// makes the server turn errors into warnings and keep going, so this is how a bad row
    /// is told apart from a good load. Like any `START TRANSACTION`, it ends an open transaction.
    pub(crate) async fn load_data_local(
        &self,
        statement: String,
        data: Vec<u8>,
        expected_rows: u64,
    ) -> Result<LoadOutcome> {
        if self.control.closed.load(Ordering::SeqCst) {
            return Err(ZqlzError::Connection(
                "MySQL connection is closed".to_string(),
            ));
        }
        let _in_flight = self.in_flight.enter();
        let slot = self.slot.clone();
        let control = self.control.clone();
        let opts = self.opts.clone();
        let cancel_epoch = self.cancel_epoch.clone();

        get_mysql_runtime()
            .spawn(async move {
                let mut slot = slot.lock_owned().await;
                wait_for_pending_kills(&control).await;
                slot.ensure_connected(&opts, &control).await?;
                let epoch_at_start = cancel_epoch.load(Ordering::SeqCst);
                let Some(conn) = slot.conn.as_mut() else {
                    return Err(ZqlzError::Connection(
                        "MySQL session connection is not available".to_string(),
                    ));
                };
                control.running.store(true, Ordering::SeqCst);
                let outcome = load_in_transaction(
                    conn,
                    &statement,
                    data,
                    expected_rows,
                    (&cancel_epoch, epoch_at_start),
                )
                .await;
                control.running.store(false, Ordering::SeqCst);
                slot.last_used = Instant::now();
                if matches!(outcome, Err(ZqlzError::Connection(_))) {
                    slot.drop_connection(&control);
                }
                outcome
            })
            .await
            .map_err(|e| ZqlzError::Query(format!("MySQL load task failed: {}", e)))?
    }

    /// Disconnect the session. A statement still running is left to finish; its
    /// connection is released when the last reference goes away.
    pub(crate) async fn close(&self) {
        self.control.closed.store(true, Ordering::SeqCst);
        let slot = self.slot.clone();
        let close_task = get_mysql_runtime().spawn(async move {
            let conn = slot.try_lock().ok().and_then(|mut slot| slot.conn.take());
            if let Some(conn) = conn
                && let Err(error) = conn.disconnect().await
            {
                tracing::warn!(%error, "failed to disconnect MySQL session");
            }
        });
        if let Err(error) = close_task.await {
            tracing::error!(%error, "MySQL session close task failed");
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // mysql_async closes a dropped `Conn` on the Tokio runtime, which this
        // thread (often the UI's) is not part of.
        let conn = self
            .slot
            .try_lock()
            .ok()
            .and_then(|mut slot| slot.conn.take());
        if let Some(conn) = conn {
            get_mysql_runtime().spawn(async move {
                if let Err(error) = conn.disconnect().await {
                    tracing::warn!(%error, "failed to disconnect dropped MySQL session");
                }
            });
        }
    }
}

impl SessionSlot {
    fn drop_connection(&mut self, control: &SessionControl) {
        self.conn = None;
        control.connection_id.store(0, Ordering::SeqCst);
    }

    /// Make sure `self.conn` is a live connection, (re)connecting when needed.
    /// Replacing an earlier session silently discarded its state, so that
    /// leaves a notice for the next user statement.
    async fn ensure_connected(&mut self, opts: &Opts, control: &SessionControl) -> Result<()> {
        if let Some(conn) = self.conn.as_mut()
            && self.last_used.elapsed() >= IDLE_PING_AFTER
        {
            let alive = matches!(
                tokio::time::timeout(PING_TIMEOUT, conn.ping()).await,
                Ok(Ok(()))
            );
            if !alive {
                tracing::info!("idle MySQL session connection stopped answering; replacing it");
                self.drop_connection(control);
            }
        }

        if self.conn.is_some() {
            return Ok(());
        }

        let conn = Conn::new(opts.clone())
            .await
            .map_err(|e| connect_error(&e, opts))?;
        control.connection_id.store(conn.id(), Ordering::SeqCst);
        self.conn = Some(conn);
        self.generation += 1;

        let replaced = std::mem::replace(&mut self.was_established, true);
        if replaced {
            tracing::info!(
                "MySQL session connection was lost and re-established; session state was reset"
            );
            self.pending_notice = Some(RECONNECT_NOTICE.to_string());
        }
        Ok(())
    }
}

/// Cancels the statement running on the pinned session.
///
/// MySQL has no out-of-band cancel packet, so a second connection issues
/// `KILL QUERY <thread id>`. The session itself survives: only the statement
/// dies, with error 1317.
pub struct MySqlCancelHandle {
    pub(super) cancel_epoch: Arc<AtomicU64>,
    pub(super) control: Arc<SessionControl>,
    pub(super) opts: Opts,
}

impl QueryCancelHandle for MySqlCancelHandle {
    fn cancel(&self) {
        // Moving the epoch also stops a row loop that is still converting.
        self.cancel_epoch.fetch_add(1, Ordering::SeqCst);

        let connection_id = self.control.connection_id.load(Ordering::SeqCst);
        if connection_id == 0 || !self.control.running.load(Ordering::SeqCst) {
            tracing::debug!("MySQL cancel requested with no statement running");
            return;
        }

        tracing::debug!(connection_id, "killing running MySQL statement");
        let opts = self.opts.clone();
        let control = self.control.clone();
        control.kills_pending.fetch_add(1, Ordering::SeqCst);
        get_mysql_runtime().spawn(async move {
            // A fresh connection: the pool may be saturated by introspection, and
            // the session connection is the one that is busy.
            let result = async {
                let mut killer = Conn::new(opts).await?;
                killer
                    .query_drop(format!("KILL QUERY {connection_id}"))
                    .await?;
                killer.disconnect().await
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(%error, connection_id, "failed to cancel MySQL statement");
            }
            control.kills_pending.fetch_sub(1, Ordering::SeqCst);
        });
    }

    fn presses(&self) -> u64 {
        self.cancel_epoch.load(Ordering::SeqCst)
    }
}

/// Hold off the next statement until earlier cancels' `KILL QUERY` has been
/// sent: arriving late, it would interrupt that statement instead of the
/// cancelled one. Gives up after `KILL_SETTLE_TIMEOUT`.
async fn wait_for_pending_kills(control: &SessionControl) {
    let deadline = Instant::now() + KILL_SETTLE_TIMEOUT;
    while control.kills_pending.load(Ordering::SeqCst) > 0 {
        if Instant::now() >= deadline {
            tracing::warn!("MySQL cancel still pending; running the next statement anyway");
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Run one statement on a connection and gather everything it produced.
///
/// What the statement is does not matter: if the server answers with a result
/// set (columns), those are rows; otherwise the OK packet's `affected_rows` is
/// all it reports. That makes `CALL`, `EXECUTE`, `SHOW`, `EXPLAIN`, `TABLE t`,
/// `VALUES ROW(1)` and `WITH ... SELECT` come out right without guessing from
/// the leading keyword.
///
/// A statement can produce several result sets (`CALL`, a multi-statement
/// string). `QueryResult` carries one, so the first is returned and each other
/// is reported in `warnings` rather than dropped silently.
///
/// `cancel` is `(epoch, epoch_at_start)`; when the epoch moves the row loop
/// stops. Warnings are reported only when the server counted any.
/// `sql` with `params` written in. Only a backslash makes the session's `NO_BACKSLASH_ESCAPES`
/// matter to where a string ends, so the mode is asked for only then.
async fn render_params(conn: &mut Conn, sql: &str, params: &[Value]) -> Result<String> {
    let backslash_escapes = if !params.is_empty() && sql.contains('\\') {
        let no_backslash_escapes: Option<bool> = conn
            .query_first("SELECT @@SESSION.sql_mode LIKE '%NO_BACKSLASH_ESCAPES%'")
            .await
            .map_err(|e| mysql_error(&e))?;
        !no_backslash_escapes.unwrap_or(false)
    } else {
        true
    };
    render_mysql_sql_with_params(sql, params, backslash_escapes)
}

pub(super) async fn run_statement(
    conn: &mut Conn,
    sql: &str,
    params: &[Value],
    cancel: Option<(&AtomicU64, u64)>,
    warning_report: WarningReport,
) -> Result<QueryResult> {
    let started = Instant::now();
    let final_sql = render_params(conn, sql, params).await?;
    let mut result = conn
        .query_iter(final_sql)
        .await
        .map_err(|e| mysql_error(&e))?;

    let mut shown: Option<(Vec<ColumnMeta>, Vec<Row>)> = None;
    let mut warnings = Vec::new();
    let mut affected_rows = 0u64;
    let mut set_number = 0usize;
    let mut vector_candidates = Vec::new();

    // `columns()` is `None` once every result set has been consumed.
    while let Some(columns) = result.columns() {
        set_number += 1;
        if columns.is_empty() {
            // An OK packet (DML, DDL, the tail of a CALL).
            affected_rows = result.affected_rows();
            result.next().await.map_err(|e| mysql_error(&e))?;
            continue;
        }

        let (meta, names, info) = mysql_column_metadata(&columns);
        let keep = shown.is_none();
        if keep {
            vector_candidates = possible_vector_columns(&columns, &info);
        }
        let mut rows = Vec::new();
        let mut row_count = 0usize;
        while let Some(row) = result.next().await.map_err(|e| mysql_error(&e))? {
            if cancel.is_some_and(|(epoch, at_start)| epoch.load(Ordering::SeqCst) != at_start) {
                return Err(ZqlzError::Cancelled);
            }
            row_count += 1;
            if keep {
                rows.push(convert_row(row, &names, &info));
            }
        }

        if keep {
            shown = Some((meta, rows));
        } else {
            warnings.push(format!(
                "Result set {set_number} ({row_count} {}, {} {}) was not shown: \
a statement displays only its first result set",
                if row_count == 1 { "row" } else { "rows" },
                meta.len(),
                if meta.len() == 1 { "column" } else { "columns" },
            ));
        }
    }

    let warning_count = result.warnings();
    drop(result);
    if warning_count > 0 && !sql_text::is_show_diagnostics(sql) {
        match warning_report {
            WarningReport::Ignore => {}
            WarningReport::Count => warnings.push(format!(
                "{warning_count} {}",
                if warning_count == 1 {
                    "warning"
                } else {
                    "warnings"
                }
            )),
            WarningReport::Text => warnings.extend(fetch_warnings(conn).await),
        }
    }

    let (mut columns, mut rows) = shown.unwrap_or_default();
    if !vector_candidates.is_empty() {
        read_mariadb_vectors(conn, &vector_candidates, &mut columns, &mut rows).await;
    }
    let total_rows = rows.len() as u64;
    Ok(QueryResult {
        id: uuid::Uuid::new_v4(),
        // A statement with a result set reports rows, not an affected count.
        affected_rows: if columns.is_empty() { affected_rows } else { 0 },
        columns,
        rows,
        total_rows: Some(total_rows),
        is_estimated_total: false,
        execution_time_ms: started.elapsed().as_millis() as u64,
        warnings,
    })
}

/// A result column that came from a table's column.
struct StoredColumn {
    index: usize,
    schema: String,
    table: String,
    column: String,
}

/// MariaDB sends `VECTOR(n)` as `VARBINARY(4n)` and nothing in the result says otherwise, so the
/// binary columns that come from a table are looked up in the catalog.
fn possible_vector_columns(
    columns: &[mysql_async::Column],
    info: &[MySqlColumnInfo],
) -> Vec<StoredColumn> {
    columns
        .iter()
        .zip(info)
        .enumerate()
        .filter(|(_, (column, info))| {
            info.is_binary()
                && info.length >= 4
                && info.length % 4 == 0
                && info.length <= 65532
                && !column.org_table_str().is_empty()
                && matches!(
                    info.column_type,
                    ColumnType::MYSQL_TYPE_VARCHAR | ColumnType::MYSQL_TYPE_VAR_STRING
                )
        })
        .map(|(index, (column, _))| StoredColumn {
            index,
            schema: column.schema_str().to_string(),
            table: column.org_table_str().to_string(),
            column: column.org_name_str().to_string(),
        })
        .collect()
}

/// Failing here must never fail the statement that already succeeded.
async fn read_mariadb_vectors(
    conn: &mut Conn,
    candidates: &[StoredColumn],
    columns: &mut [ColumnMeta],
    rows: &mut [Row],
) {
    for candidate in candidates {
        let found = conn
            .exec_first::<u8, _, _>(
                "SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
                 AND COLUMN_NAME = ? AND DATA_TYPE = 'vector'",
                (&candidate.schema, &candidate.table, &candidate.column),
            )
            .await;
        match found {
            Ok(Some(_)) => {}
            Ok(None) => continue,
            Err(error) => {
                tracing::debug!(%error, "could not tell whether a binary column is a VECTOR");
                continue;
            }
        }
        if let Some(column) = columns.get_mut(candidate.index) {
            let dimensions = column.max_length.unwrap_or_default() / 4;
            column.data_type = format!("vector({dimensions})");
        }
        for row in rows.iter_mut() {
            let Some(slot) = row.values.get_mut(candidate.index) else {
                continue;
            };
            let text = match slot {
                Value::Bytes(bytes) => format_vector_value(bytes),
                _ => None,
            };
            if let Some(text) = text {
                *slot = Value::String(text);
            }
        }
    }
}

fn convert_row(row: MySqlRow, names: &[String], info: &[MySqlColumnInfo]) -> Row {
    let values = row
        .unwrap()
        .into_iter()
        .zip(info)
        .map(|(value, info)| mysql_value_to_value(value, info))
        .collect();
    Row::new(names.to_vec(), values)
}

/// `Level Code: Message` for every entry in the server's diagnostics area.
/// Failing here must never fail the statement that already succeeded.
async fn fetch_warnings(conn: &mut Conn) -> Vec<String> {
    let rows = match conn
        .query::<(String, u32, String), _>("SHOW WARNINGS")
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "SHOW WARNINGS failed; statement warnings not reported");
            return Vec::new();
        }
    };

    let total = rows.len();
    let mut lines: Vec<String> = rows
        .into_iter()
        .take(MAX_REPORTED_WARNINGS)
        .map(|(level, code, message)| format!("{level} {code}: {message}"))
        .collect();
    if total > MAX_REPORTED_WARNINGS {
        lines.push(format!(
            "... and {} more warnings",
            total - MAX_REPORTED_WARNINGS
        ));
    }
    lines
}

/// A bare `ERROR <sqlstate> (<code>): <message>` line for server errors, so
/// the user reads what the `mysql` client would print. Transport failures map
/// to `Connection` (which also tells the session to reconnect); anything else
/// to `Query`.
///
/// Server errors use `ZqlzError::Other` because its display adds no prefix;
/// `Query` would render as `Query error: ERROR 42S02 ...`.
pub(super) fn mysql_error(error: &mysql_async::Error) -> ZqlzError {
    use mysql_async::Error;

    match error {
        Error::Server(server) => ZqlzError::Other(server_error_text(server)),
        error if error.is_fatal() => ZqlzError::Connection(describe_mysql_error(error)),
        error => ZqlzError::Query(describe_mysql_error(error)),
    }
}

/// The server's message, plus what its terse "Incorrect usage of UPDATE and LIMIT" means: a
/// keyless edit is limited to one row, which the server refuses on a view that joins tables.
fn server_error_text(server: &mysql_async::ServerError) -> String {
    const WRONG_USAGE: u16 = 1221;
    let text = server.to_string();
    if server.code == WRONG_USAGE && text.contains("LIMIT") {
        return format!(
            "{text}. A view that joins tables, or a multi-table statement, cannot be changed one \
             row at a time; change the underlying tables instead"
        );
    }
    text
}

/// The failure itself, without mysql_async's `Input/output error: `...`'` wrappers.
fn describe_mysql_error(error: &mysql_async::Error) -> String {
    use mysql_async::Error;

    match error {
        Error::Io(error) => error.to_string(),
        Error::Driver(error) => error.to_string(),
        Error::Other(error) => error.to_string(),
        Error::Server(error) => error.to_string(),
        Error::Url(error) => error.to_string(),
    }
}

/// A connect failure: the server's own message (`Access denied`, `Unknown
/// database`) or the io cause (refused, unreachable), prefixed with the target
/// so the user knows what was attempted.
pub(super) fn connect_error(error: &mysql_async::Error, opts: &Opts) -> ZqlzError {
    ZqlzError::Connection(format!(
        "Failed to connect to MySQL at {}:{}: {}",
        opts.ip_or_hostname(),
        opts.tcp_port(),
        describe_mysql_error(error)
    ))
}

/// What a `LOAD DATA LOCAL INFILE` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadOutcome {
    pub rows: u64,
    /// What the server warned about, notes left out.
    pub warnings: Vec<String>,
    /// False when the rows were taken back again.
    pub kept: bool,
}

async fn load_in_transaction(
    conn: &mut Conn,
    statement: &str,
    data: Vec<u8>,
    expected_rows: u64,
    cancel: (&AtomicU64, u64),
) -> Result<LoadOutcome> {
    conn.query_drop("START TRANSACTION")
        .await
        .map_err(|e| mysql_error(&e))?;
    // Taken once, by the statement below: the server cannot ask for any other file.
    conn.set_infile_handler(async move {
        let chunk: std::io::Result<bytes::Bytes> = Ok(bytes::Bytes::from(data));
        Ok(futures::StreamExt::boxed(futures::stream::once(
            std::future::ready(chunk),
        )))
    });
    let loaded = run_statement(conn, statement, &[], Some(cancel), WarningReport::Text).await;
    let outcome = match loaded {
        Ok(result) => {
            let warnings: Vec<String> = result
                .warnings
                .into_iter()
                .filter(|warning| !warning.starts_with("Note"))
                .collect();
            let kept = warnings.is_empty() && result.affected_rows == expected_rows;
            Ok(LoadOutcome {
                rows: result.affected_rows,
                warnings,
                kept,
            })
        }
        Err(error) => Err(error),
    };
    let finish = match &outcome {
        Ok(LoadOutcome { kept: true, .. }) => "COMMIT",
        _ => "ROLLBACK",
    };
    // A dead transport has nothing left to end; the server rolls the transaction back itself.
    if !matches!(outcome, Err(ZqlzError::Connection(_))) {
        conn.query_drop(finish)
            .await
            .map_err(|e| mysql_error(&e))?;
    }
    outcome
}
