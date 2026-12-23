//! PostgreSQL connection implementation

mod connection_impl;
mod money;
mod pg_value;
mod row_conversion;
mod transaction;
mod value_format;
mod value_literal;

use native_tls::{Certificate, Identity, TlsConnector};
use postgres_native_tls::MakeTlsConnector;
use std::fs;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio_postgres::binary_copy::{BinaryCopyInWriter, BinaryCopyOutStream};
use tokio_postgres::{CancelToken, Client, NoTls, SimpleQueryMessage, types::ToSql};

use zqlz_schema_engine::{DefaultDialect, SchemaEngine};

use crate::PostgresSshTunnel;
use crate::schema::PostgresCatalog;
use zqlz_core::{
    CellUpdateRequest, ColumnMeta, QueryCancelHandle, QueryResult, Result, Row, StatementResult,
    Value, ZqlzError, leading_sql_keyword, leading_sql_words, statement_cannot_run_in_transaction,
};

use money::{MoneyFormat, MoneyFormatCache, with_money_format};
use pg_value::PgValue;
use row_conversion::{
    OID_ALIAS_TYPES, money_format_for, postgres_to_value, resolve_oid_alias_names,
};

/// Global Tokio runtime for PostgreSQL operations.
///
/// tokio-postgres requires a Tokio runtime for DNS resolution and networking.
/// GPUI uses its own async runtime, so we provide a dedicated Tokio runtime
/// for PostgreSQL operations.
fn get_postgres_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("zqlz-postgres-runtime")
            .build()
            .expect("Failed to create Tokio runtime for PostgreSQL driver")
    })
}

fn is_postgres_missing_user_mapping_error(error_message: &str) -> bool {
    let normalized = error_message.to_ascii_lowercase();
    normalized.contains("user mapping not found")
}

fn is_postgres_foreign_table_browse_error(error_message: &str) -> bool {
    let normalized = error_message.to_ascii_lowercase();
    is_postgres_missing_user_mapping_error(error_message)
        || normalized.contains("could not connect to server")
        || normalized.contains("connection to server")
        || normalized.contains("foreign-data wrapper")
        || normalized.contains("foreign table")
}

/// Which statement of a session is running. A cancel request only reaches a statement the server
/// is executing: one that lands between the prepare and the execute round trips is dropped, so
/// `PostgresCancelHandle` resends it until the statement it was pressed on is over.
#[derive(Default)]
pub(crate) struct RunningStatements {
    /// Id of the statement running now; 0 when idle.
    current: AtomicU64,
    issued: AtomicU64,
    pressed: AtomicU64,
    /// The last statement's future was dropped before it finished, so the server may still be
    /// running it with nobody waiting.
    abandoned: AtomicBool,
}

/// Held while a statement runs, so a cancel pressed on it is not lost.
struct RunningStatement<'a> {
    statements: &'a RunningStatements,
    finished: bool,
}

impl RunningStatements {
    /// Runs `statement`, which is the one a cancel pressed meanwhile is meant for.
    pub(crate) async fn track<T>(&self, statement: impl Future<Output = T>) -> T {
        let id = self.issued.fetch_add(1, Ordering::SeqCst) + 1;
        self.abandoned.store(false, Ordering::SeqCst);
        self.current.store(id, Ordering::SeqCst);
        let mut running = RunningStatement {
            statements: self,
            finished: false,
        };
        let output = statement.await;
        running.finished = true;
        output
    }
}

impl Drop for RunningStatement<'_> {
    fn drop(&mut self) {
        self.statements.current.store(0, Ordering::SeqCst);
        if !self.finished {
            self.statements.abandoned.store(true, Ordering::SeqCst);
        }
    }
}

const CANCEL_RESEND_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

/// Cancel handle for PostgreSQL queries.
///
/// This wraps the tokio-postgres `CancelToken` and can be called from any thread
/// to send a cancel request to the PostgreSQL server.
pub struct PostgresCancelHandle {
    cancel_token: CancelToken,
    /// The session's TLS connector: a `require`/`verify-*` server only accepts
    /// the cancel request over TLS.
    tls: Option<MakeTlsConnector>,
    /// `None` sends one request, for a statement that is not tracked.
    statements: Option<Arc<RunningStatements>>,
}

impl QueryCancelHandle for PostgresCancelHandle {
    fn cancel(&self) {
        if let Some(statements) = &self.statements {
            statements.pressed.fetch_add(1, Ordering::SeqCst);
        }
        let pressed_on = match &self.statements {
            Some(statements) => match statements.current.load(Ordering::SeqCst) {
                // A statement nobody waits for may still run, so one request goes out for it.
                0 if statements.abandoned.load(Ordering::SeqCst) => None,
                // Nothing to cancel, and a request now would hit whatever starts next.
                0 => return,
                id => Some((statements.clone(), id)),
            },
            None => None,
        };
        tracing::debug!("Sending cancel request to PostgreSQL server");
        let cancel_token = self.cancel_token.clone();
        let tls = self.tls.clone();
        get_postgres_runtime().spawn(async move {
            loop {
                let result = match &tls {
                    Some(tls) => cancel_token.cancel_query(tls.clone()).await,
                    None => cancel_token.cancel_query(NoTls).await,
                };
                // A server that cannot be reached will not be reached by the next try either.
                if let Err(e) = result {
                    tracing::warn!(error = %e, "Failed to cancel PostgreSQL query");
                    return;
                }
                tracing::debug!("PostgreSQL cancel request sent successfully");
                let Some((statements, id)) = &pressed_on else {
                    return;
                };
                tokio::time::sleep(CANCEL_RESEND_INTERVAL).await;
                if statements.current.load(Ordering::SeqCst) != *id {
                    return;
                }
            }
        });
    }

    fn presses(&self) -> u64 {
        self.statements
            .as_ref()
            .map_or(0, |statements| statements.pressed.load(Ordering::SeqCst))
    }
}

/// `tokio_postgres::Error`'s Display drops its cause ("error connecting to
/// server", "error communicating with the server"), so append the source chain.
fn postgres_error_with_causes(error: &tokio_postgres::Error) -> String {
    let mut message = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

/// Connect-time failures: the server's own message (wrong database, bad password,
/// pg_hba rejection, too many connections) or the io cause (refused, DNS, timeout),
/// prefixed with the target so the user knows what was attempted.
fn format_postgres_connect_error(error: &tokio_postgres::Error, host: &str, port: u16) -> String {
    let detail = if let Some(db_error) = error.as_db_error() {
        let mut message = format!(
            "{} (SQLSTATE {})",
            db_error.message(),
            db_error.code().code()
        );
        if let Some(detail) = db_error.detail()
            && !detail.trim().is_empty()
        {
            message.push_str(&format!(" (detail: {})", detail));
        }
        if let Some(hint) = db_error.hint()
            && !hint.trim().is_empty()
        {
            message.push_str(&format!(" (hint: {})", hint));
        }
        message
    } else {
        postgres_error_with_causes(error)
    };
    format!("Failed to connect to PostgreSQL at {host}:{port}: {detail}")
}

fn format_postgres_error(error: &tokio_postgres::Error) -> String {
    let Some(db_error) = error.as_db_error() else {
        return postgres_error_with_causes(error);
    };

    let code = db_error.code();
    let mut message = db_error.message().to_string();

    if let Some(detail) = db_error.detail()
        && !detail.trim().is_empty()
    {
        message.push_str(&format!(" (detail: {})", detail));
    }

    if let Some(hint) = db_error.hint()
        && !hint.trim().is_empty()
    {
        message.push_str(&format!(" (hint: {})", hint));
    }

    if let Some(column) = db_error.column()
        && !column.trim().is_empty()
    {
        message.push_str(&format!(" (column: {})", column));
    }

    // The server's message already names these ("duplicate key value violates unique
    // constraint …"), so a prefix would only repeat it.
    match code.code() {
        "23505" | "23503" | "23502" | "22007" | "22P02" => message,
        _ => format!("{} (SQLSTATE {})", message, code.code()),
    }
}

/// The error of a statement the user wrote: the server's message and where it points. A failure
/// that is not the server's also says which step broke.
fn postgres_statement_error(error: &tokio_postgres::Error, sql: &str, step: &str) -> ZqlzError {
    let message = format_postgres_error(error);
    let Some(db_error) = error.as_db_error() else {
        return ZqlzError::Query(format!("Failed to {step}: {message}"));
    };
    match db_error.position() {
        Some(tokio_postgres::error::ErrorPosition::Original(position)) => {
            let (line, column) = line_and_column(sql, *position);
            ZqlzError::Query(format!("Line {line}, column {column}: {message}"))
        }
        _ => ZqlzError::Query(message),
    }
}

/// The server counts characters from 1.
fn line_and_column(sql: &str, position: u32) -> (usize, usize) {
    let before = usize::try_from(position).unwrap_or(usize::MAX).saturating_sub(1);
    sql.chars()
        .take(before)
        .fold((1, 1), |(line, column), character| match character {
            '\n' => (line + 1, 1),
            _ => (line, column + 1),
        })
}

/// The server splits the startup `options` string on whitespace, with
/// backslash as the escape character.
fn escape_startup_option(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        if character == '\\' || character.is_whitespace() {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

/// Maps the `ssl_mode` setting to tokio-postgres' mode. An unknown value is an
/// error: guessing `prefer` would silently connect without verification.
fn parse_ssl_mode(ssl_mode: &str) -> Result<tokio_postgres::config::SslMode> {
    use tokio_postgres::config::SslMode;
    match ssl_mode.to_ascii_lowercase().as_str() {
        "disable" => Ok(SslMode::Disable),
        "" | "allow" | "prefer" => Ok(SslMode::Prefer),
        "require" | "verify-ca" | "verify_ca" | "verify-full" | "verify_full" => {
            Ok(SslMode::Require)
        }
        _ => Err(ZqlzError::Configuration(format!(
            "Unknown SSL mode '{}'; valid modes are disable, allow, prefer, require, verify-ca, verify-full",
            ssl_mode
        ))),
    }
}

/// The client certificate/key pair to load. Giving only one of the two is an
/// error rather than silently connecting without a client identity.
fn client_identity_paths<'a>(
    cert_path: Option<&'a str>,
    key_path: Option<&'a str>,
) -> Result<Option<(&'a str, &'a str)>> {
    let cert_path = cert_path.filter(|path| !path.is_empty());
    let key_path = key_path.filter(|path| !path.is_empty());
    match (cert_path, key_path) {
        (Some(cert), Some(key)) => Ok(Some((cert, key))),
        (None, None) => Ok(None),
        (Some(_), None) => Err(ZqlzError::Configuration(
            "SSL client certificate is set but the client key file is missing".to_string(),
        )),
        (None, Some(_)) => Err(ZqlzError::Configuration(
            "SSL client key is set but the client certificate file is missing".to_string(),
        )),
    }
}

/// libpq semantics: only `verify-full` checks the hostname, and the chain is
/// verified for `verify-ca`/`verify-full` or when a CA file is given.
/// Returns `(accept_invalid_hostnames, accept_invalid_certs)`.
fn tls_verification_exemptions(ssl_mode: &str, ca_cert_path: Option<&str>) -> (bool, bool) {
    let mode = ssl_mode.to_ascii_lowercase();
    let verify_full = matches!(mode.as_str(), "verify-full" | "verify_full");
    let verify_ca = verify_full || matches!(mode.as_str(), "verify-ca" | "verify_ca");
    let has_ca = ca_cert_path.is_some_and(|path| !path.is_empty());
    (!verify_full, !verify_ca && !has_ca)
}

/// PostgreSQL statements that cannot be executed through the extended query
/// protocol inside a transaction block, and are therefore run through the
/// simple query protocol as standalone statements.
fn requires_simple_query_protocol(sql: &str) -> bool {
    statement_cannot_run_in_transaction(sql)
}

/// Run a statement through the simple query protocol, returning the number of
/// affected rows reported by the server.
async fn run_postgres_simple_statement(client: &Client, sql: &str) -> Result<u64> {
    let messages = client
        .simple_query(sql)
        .await
        .map_err(|e| postgres_statement_error(&e, sql, "execute statement"))?;

    let mut affected_rows = 0u64;
    for message in messages {
        if let SimpleQueryMessage::CommandComplete(rows) = message {
            affected_rows = affected_rows.saturating_add(rows);
        }
    }

    Ok(affected_rows)
}

fn simple_query_parameters_error(sql: &str) -> ZqlzError {
    let keyword = leading_sql_keyword(sql).unwrap_or_else(|| "This".to_string());
    ZqlzError::Query(format!(
        "{} statements do not accept bound parameters; inline the values into the SQL text",
        keyword
    ))
}

/// Server notices (`RAISE NOTICE`, `VACUUM VERBOSE`, ...) received on the
/// connection task, waiting to be attached to the statement that raised them.
pub(crate) type NoticeBuffer = Arc<std::sync::Mutex<Vec<String>>>;

/// Upper bound on buffered notices so a runaway loop of `RAISE NOTICE` cannot
/// grow memory without limit.
const MAX_BUFFERED_NOTICES: usize = 1_000;

/// Upper bound on rows collected from `COPY ... TO STDOUT`.
const COPY_OUT_ROW_LIMIT: usize = 10_000;

/// Render a server notice like psql does: `SEVERITY: message`, then any
/// `DETAIL:` / `HINT:` lines.
fn format_postgres_notice(notice: &tokio_postgres::error::DbError) -> String {
    let mut text = format!("{}: {}", notice.severity(), notice.message());
    if let Some(detail) = notice.detail().filter(|detail| !detail.trim().is_empty()) {
        text.push_str(&format!("\nDETAIL: {}", detail));
    }
    if let Some(hint) = notice.hint().filter(|hint| !hint.trim().is_empty()) {
        text.push_str(&format!("\nHINT: {}", hint));
    }
    text
}

fn take_postgres_notices(notices: &NoticeBuffer) -> Vec<String> {
    std::mem::take(&mut *notices.lock().unwrap_or_else(|e| e.into_inner()))
}

/// Notices start with their severity, so this tells the two apart in the buffer.
const NOTIFY_PREFIX: &str = "NOTIFY ";

fn push_notice(notices: &NoticeBuffer, text: String) {
    let mut buffer = notices.lock().unwrap_or_else(|e| e.into_inner());
    if buffer.len() < MAX_BUFFERED_NOTICES {
        buffer.push(text);
    }
}

fn format_notification(notification: &tokio_postgres::Notification) -> String {
    let channel = notification.channel();
    let sender = notification.process_id();
    match notification.payload() {
        "" => format!("{NOTIFY_PREFIX}{channel} from session {sender}"),
        payload => format!("{NOTIFY_PREFIX}{channel} from session {sender}: {payload}"),
    }
}

/// A message sent with `NOTIFY` on a channel this session listens to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    pub channel: String,
    pub payload: String,
    /// The sending session.
    pub process_id: i32,
}

/// Where notifications go instead of the notice buffer, once someone asked for them.
type NotificationSubscriber = Arc<std::sync::Mutex<Option<UnboundedSender<Notification>>>>;

fn deliver_notification(
    subscriber: &NotificationSubscriber,
    notices: &NoticeBuffer,
    notification: &tokio_postgres::Notification,
) {
    let mut subscriber = subscriber.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(sender) = subscriber.as_ref() {
        let delivered = sender.send(Notification {
            channel: notification.channel().to_string(),
            payload: notification.payload().to_string(),
            process_id: notification.process_id(),
        });
        if delivered.is_ok() {
            return;
        }
        *subscriber = None;
    }
    push_notice(notices, format_notification(notification));
}

/// Drive the tokio-postgres connection, recording server notices and notifications, and marking
/// the connection closed once it terminates (after which the client is
/// permanently unusable, which `is_closed` and the heartbeat rely on).
fn spawn_postgres_connection_task<T>(
    runtime: &tokio::runtime::Runtime,
    mut connection: tokio_postgres::Connection<tokio_postgres::Socket, T>,
    closed: Arc<AtomicBool>,
    notices: NoticeBuffer,
    subscriber: NotificationSubscriber,
) where
    T: tokio_postgres::tls::TlsStream + Unpin + Send + 'static,
{
    use futures::StreamExt;

    runtime.spawn(async move {
        let mut messages = futures::stream::poll_fn(move |cx| connection.poll_message(cx));
        let outcome = loop {
            match messages.next().await {
                Some(Ok(tokio_postgres::AsyncMessage::Notice(notice))) => {
                    let text = format_postgres_notice(&notice);
                    tracing::debug!(notice = %text, "PostgreSQL notice");
                    push_notice(&notices, text);
                }
                Some(Ok(tokio_postgres::AsyncMessage::Notification(notification))) => {
                    deliver_notification(&subscriber, &notices, &notification);
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => break Err(e),
                None => break Ok(()),
            }
        };
        match outcome {
            Ok(()) => tracing::info!("PostgreSQL connection task ended"),
            Err(e) => tracing::error!(error = %e, "PostgreSQL connection error"),
        }
        closed.store(true, Ordering::SeqCst);
        // After `closed`, so `notifications` can't subscribe to a session that is gone.
        *subscriber.lock().unwrap_or_else(|e| e.into_inner()) = None;
    });
}

#[derive(Debug, PartialEq, Eq)]
enum CopyStdioDirection {
    ToStdout,
    FromStdin,
}

/// Detect `COPY ... TO STDOUT` / `COPY ... FROM STDIN`. Those switch the
/// connection into COPY mode, which the row-oriented extended protocol path
/// cannot drive. File/program COPY is an ordinary command and returns `None`.
fn copy_stdio_direction(sql: &str) -> Option<CopyStdioDirection> {
    if leading_sql_keyword(sql).as_deref() != Some("COPY") {
        return None;
    }

    let words = leading_sql_words(sql, usize::MAX);
    words
        .windows(2)
        .find_map(|pair| match (pair[0].as_str(), pair[1].as_str()) {
            ("TO", "STDOUT") => Some(CopyStdioDirection::ToStdout),
            ("FROM", "STDIN") => Some(CopyStdioDirection::FromStdin),
            _ => None,
        })
}

fn postgres_text_column(name: &str) -> ColumnMeta {
    ColumnMeta {
        name: name.to_string(),
        data_type: "text".to_string(),
        nullable: true,
        ordinal: 0,
        max_length: None,
        precision: None,
        scale: None,
        auto_increment: false,
        default_value: None,
        comment: None,
        enum_values: None,
    }
}

/// Run `COPY ... TO STDOUT` and return the emitted text lines as a one-column
/// result, truncated to `COPY_OUT_ROW_LIMIT` rows.
async fn run_postgres_copy_out(client: &Client, sql: &str) -> Result<QueryResult> {
    use futures::TryStreamExt;

    let start_time = std::time::Instant::now();
    let stream = client
        .copy_out(sql)
        .await
        .map_err(|e| postgres_statement_error(&e, sql, "execute statement"))?;
    futures::pin_mut!(stream);

    let mut lines: Vec<String> = Vec::new();
    let mut pending = String::new();
    let mut truncated = false;
    'chunks: while let Some(chunk) = stream
        .try_next()
        .await
        .map_err(|e| postgres_statement_error(&e, sql, "execute statement"))?
    {
        pending.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(newline) = pending.find('\n') {
            if lines.len() >= COPY_OUT_ROW_LIMIT {
                truncated = true;
                break 'chunks;
            }
            lines.push(pending[..newline].to_string());
            pending.drain(..=newline);
        }
    }
    if !truncated && !pending.is_empty() {
        lines.push(pending);
    }

    let rows: Vec<Row> = lines
        .into_iter()
        .map(|line| Row::new(vec!["copy".to_string()], vec![Value::String(line)]))
        .collect();
    let total_rows = rows.len() as u64;
    // Dropping the stream mid-copy is safe: the connection task keeps paging
    // through the remaining server messages.
    let warnings = if truncated {
        vec![format!(
            "COPY output truncated to the first {} rows",
            COPY_OUT_ROW_LIMIT
        )]
    } else {
        Vec::new()
    };

    Ok(QueryResult {
        id: uuid::Uuid::new_v4(),
        columns: vec![postgres_text_column("copy")],
        rows,
        total_rows: Some(total_rows),
        is_estimated_total: false,
        affected_rows: 0,
        execution_time_ms: start_time.elapsed().as_millis() as u64,
        warnings,
    })
}

/// Execute one statement and return whatever the server answered with.
///
/// Whether the statement produces a result set is decided by the server (the
/// prepared statement's columns), never by the leading keyword: `INSERT ...
/// RETURNING`, `CALL` with OUT/INOUT arguments, `EXECUTE`, `FETCH`, data-modifying
/// CTEs and `MERGE ... RETURNING` all yield rows, while commands without a
/// result set report `affected_rows` instead. Notices raised while it ran are
/// returned in `warnings`. The caller must hold the client lock. `noun`
/// ("query" or "statement") only shapes error messages.
pub(crate) async fn run_postgres_statement(
    client: &Client,
    notices: &NoticeBuffer,
    money_format: &MoneyFormatCache,
    sql: &str,
    params: &[Value],
    noun: &str,
) -> Result<QueryResult> {
    use futures::TryStreamExt;

    // `lc_monetary` is session state, so a change invalidates the probed layout.
    // Ending a transaction can revert a `SET LOCAL` / rolled-back `SET`.
    if sql.to_ascii_lowercase().contains("lc_monetary")
        || matches!(
            leading_sql_keyword(sql).as_deref(),
            Some("DISCARD" | "RESET" | "COMMIT" | "ROLLBACK" | "END" | "ABORT")
        )
    {
        *money_format.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    // Anything buffered so far belongs to earlier (e.g. catalog) traffic, except notifications:
    // the server sends those while the session is idle.
    // ponytail: a catalog query can still collect one first; a session that only listens would not.
    notices
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|text| text.starts_with(NOTIFY_PREFIX));

    let start_time = std::time::Instant::now();
    let mut result = if requires_simple_query_protocol(sql) {
        if !params.is_empty() {
            return Err(simple_query_parameters_error(sql));
        }

        let affected_rows = run_postgres_simple_statement(client, sql).await?;
        QueryResult {
            id: uuid::Uuid::new_v4(),
            columns: Vec::new(),
            rows: Vec::new(),
            total_rows: Some(0),
            is_estimated_total: false,
            affected_rows,
            execution_time_ms: 0,
            warnings: Vec::new(),
        }
    } else if let Some(direction) = copy_stdio_direction(sql) {
        match direction {
            CopyStdioDirection::FromStdin => {
                return Err(ZqlzError::Query(
                    "COPY FROM STDIN needs data; use the Import wizard".to_string(),
                ));
            }
            CopyStdioDirection::ToStdout => {
                if !params.is_empty() {
                    return Err(simple_query_parameters_error(sql));
                }
                run_postgres_copy_out(client, sql).await?
            }
        }
    } else {
        let statement = client.prepare(sql).await.map_err(|e| {
            if e.is_closed() {
                return postgres_closed_session_error();
            }
            postgres_statement_error(&e, sql, &format!("prepare {noun}"))
        })?;

        let param_types = statement.params();
        let pg_params: Vec<PgValue> = params
            .iter()
            .enumerate()
            .map(|(i, value)| {
                if let Some(target_type) = param_types.get(i) {
                    PgValue::for_parameter(value, target_type)
                } else {
                    PgValue::from_value(value)
                }
            })
            .collect();
        let param_refs: Vec<&(dyn ToSql + Sync)> =
            pg_params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();

        let execute_error = |e: tokio_postgres::Error| {
            if e.is_closed() {
                return postgres_closed_session_error();
            }
            postgres_statement_error(&e, sql, &format!("execute {noun}"))
        };
        let stream = client
            .query_raw(&statement, param_refs.iter().copied())
            .await
            .map_err(execute_error)?;
        futures::pin_mut!(stream);
        let mut pg_rows = Vec::new();
        while let Some(pg_row) = stream.try_next().await.map_err(execute_error)? {
            pg_rows.push(pg_row);
        }
        let rows_affected = stream.rows_affected().unwrap_or(0);

        let mut columns = Vec::new();
        let mut column_names = Vec::new();
        for (idx, col) in statement.columns().iter().enumerate() {
            let name = col.name().to_string();
            column_names.push(name.clone());
            columns.push(ColumnMeta {
                name,
                data_type: col.type_().name().to_string(),
                nullable: true,
                ordinal: idx,
                max_length: None,
                precision: None,
                scale: None,
                auto_increment: false,
                default_value: None,
                comment: None,
                enum_values: None,
            });
        }

        let money = money_format_for(client, money_format, statement.columns()).await;
        let mut rows = Vec::new();
        for pg_row in &pg_rows {
            let values = with_money_format(&money, || {
                statement
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(idx, column)| postgres_to_value(pg_row, column, idx))
                    .collect::<Result<Vec<_>>>()
            })?;
            rows.push(Row::new(column_names.clone(), values));
        }
        resolve_oid_alias_names(client, &columns, &mut rows).await;

        let total_rows = rows.len();
        QueryResult {
            id: uuid::Uuid::new_v4(),
            // A statement with no columns has no result set; the command tag's
            // row count is the only thing it reports.
            affected_rows: if columns.is_empty() { rows_affected } else { 0 },
            columns,
            rows,
            total_rows: Some(total_rows as u64),
            is_estimated_total: false,
            execution_time_ms: 0,
            warnings: Vec::new(),
        }
    };

    result.execution_time_ms = start_time.elapsed().as_millis() as u64;
    result.warnings.extend(take_postgres_notices(notices));
    Ok(result)
}

/// Shape a statement outcome for `Connection::execute`: a result set comes
/// back as rows (with `affected_rows` = the rows it produced); a plain command
/// reports only `affected_rows`, plus an empty result carrying notices if the
/// server raised any.
pub(crate) fn statement_result_from_query_result(result: QueryResult) -> StatementResult {
    if !result.columns.is_empty() {
        return StatementResult {
            is_query: true,
            affected_rows: result.rows.len() as u64,
            result: Some(result),
            error: None,
        };
    }

    StatementResult {
        is_query: false,
        affected_rows: result.affected_rows,
        result: (!result.warnings.is_empty()).then_some(result),
        error: None,
    }
}

/// The message for a statement that could not even reach the server because
/// the session ended (the server went away, was restarted, or dropped the
/// connection). Reported as a `Connection` error so reconnecting paths and the
/// UI both treat it as transport loss rather than a SQL mistake, and worded
/// without the internal step that happened to notice it.
fn postgres_closed_session_error() -> ZqlzError {
    ZqlzError::Connection(
        "The PostgreSQL connection was closed, likely because the server went away. \
         Reconnect to run this statement."
            .to_string(),
    )
}

/// Whether the session is inside a transaction block, driver-managed or a
/// `BEGIN` typed in the editor. tokio-postgres doesn't expose the ReadyForQuery
/// status. Outside a block the statement runs in its own transaction, which
/// starts at that statement's timestamp; inside one `now()` stays at the
/// block's start. Sent as one simple-protocol message so the statement and an
/// implicit transaction share a timestamp. Unlike probing with `SAVEPOINT`,
/// this leaves no ERROR in the server log when there is no transaction.
async fn postgres_in_transaction_block(client: &Client) -> Result<bool> {
    let messages = match client
        .simple_query("SELECT now() <> statement_timestamp()")
        .await
    {
        Ok(messages) => messages,
        Err(error) => {
            return Err(postgres_guard_error(
                client,
                "check the session's transaction state",
                &error,
            )
            .await);
        }
    };
    Ok(messages
        .iter()
        .any(|message| matches!(message, SimpleQueryMessage::Row(row) if row.get(0) == Some("t"))))
}

/// Run a catalog/introspection read on the user's session (so it still sees
/// their uncommitted DDL) without letting its failure abort a transaction they
/// have open: inside a transaction block it runs under a savepoint that is
/// rolled back on error. Notices it raises are dropped.
pub(crate) async fn run_postgres_catalog_query(
    client: &Arc<Mutex<Client>>,
    sql: &str,
    params: &[Value],
) -> Result<QueryResult> {
    let client = client.lock().await;
    let notices = NoticeBuffer::default();
    let money_format = MoneyFormatCache::default();
    // Boxed: the statement future is large, and debug builds reserve its size in every frame
    // above it (see `catalog_reads_fit_a_small_thread_stack`).
    let read = Box::pin(run_postgres_statement(
        &client,
        &notices,
        &money_format,
        sql,
        params,
        "query",
    ));
    with_postgres_catalog_savepoint(&client, |_| read).await
}

/// Error for a failed guard step (probe or savepoint). If the user has a
/// transaction open, the failure (a cancel or `statement_timeout` landing on the
/// guard itself) has aborted it, and every later statement would fail with
/// "current transaction is aborted"; say so now. `SELECT 1` tells the two apart:
/// it fails with 25P02 only inside an aborted transaction.
async fn postgres_guard_error(
    client: &Client,
    action: &str,
    error: &tokio_postgres::Error,
) -> ZqlzError {
    // A dead session is the common case here (the server went away mid-session),
    // and it is the only one where naming the guard step misleads: the step the
    // user never asked for is not what broke, the connection is.
    if error.is_closed() {
        return postgres_closed_session_error();
    }
    let mut message = format!("Failed to {}: {}", action, format_postgres_error(error));
    let aborted = client.simple_query("SELECT 1").await.is_err_and(|probe| {
        probe.code() == Some(&tokio_postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION)
    });
    if aborted {
        message.push_str("; the open transaction was aborted, roll it back to continue");
    }
    ZqlzError::Query(message)
}

/// The savepoint guard behind `run_postgres_catalog_query`, for callers that
/// already hold the client lock. `read` is any driver-issued read on `client`;
/// it is told whether a transaction is open (and therefore a savepoint is
/// active) so it can nest its own savepoints. Costs one extra round trip to
/// learn the transaction state, so only call it when `read` will really be sent.
///
/// Remaining window: the state probe and the `SAVEPOINT` are two statements
/// that cannot be merged (outside a transaction `SAVEPOINT` is an error that
/// would be logged on the server), so a cancel landing exactly on one of them
/// aborts the user's transaction; that is reported as an error, not hidden.
pub(crate) async fn with_postgres_catalog_savepoint<T, Fut>(
    client: &Client,
    read: impl FnOnce(bool) -> Fut,
) -> Result<T>
where
    Fut: Future<Output = Result<T>>,
{
    if !postgres_in_transaction_block(client).await? {
        return read(false).await;
    }
    with_postgres_savepoint(client, "zqlz_catalog", read(true)).await
}

/// Run `read` under a savepoint on an already-open transaction: released on
/// success, rolled back on error so the transaction stays usable.
pub(crate) async fn with_postgres_savepoint<T>(
    client: &Client,
    name: &str,
    read: impl Future<Output = Result<T>>,
) -> Result<T> {
    let savepoint_error = |action: &str, error: tokio_postgres::Error| {
        ZqlzError::Query(format!(
            "Failed to {} the {} savepoint: {}",
            action,
            name,
            format_postgres_error(&error)
        ))
    };
    if let Err(error) = client.batch_execute(&format!("SAVEPOINT {name}")).await {
        return Err(
            postgres_guard_error(client, &format!("create the {name} savepoint"), &error).await,
        );
    }
    // A read that swallowed a failure of its own leaves the subtransaction
    // aborted; RELEASE then fails and must be rolled back like a failed read.
    let error = match read.await {
        Ok(result) => match client
            .batch_execute(&format!("RELEASE SAVEPOINT {name}"))
            .await
        {
            Ok(()) => return Ok(result),
            Err(release_error) => savepoint_error("release", release_error),
        },
        Err(error) => error,
    };
    match client
        .batch_execute(&format!(
            "ROLLBACK TO SAVEPOINT {name}; RELEASE SAVEPOINT {name}"
        ))
        .await
    {
        Ok(()) => Err(error),
        Err(rollback_error) => {
            let message = match error {
                ZqlzError::Query(message) => message,
                other => other.to_string(),
            };
            Err(ZqlzError::Query(format!(
                "{}; rolling back to the {} savepoint also failed, so the open transaction is aborted: {}",
                message,
                name,
                format_postgres_error(&rollback_error)
            )))
        }
    }
}

fn format_postgres_cell_update_error(
    error: &tokio_postgres::Error,
    request: &CellUpdateRequest,
) -> String {
    let Some(db_error) = error.as_db_error() else {
        return format_postgres_error(error);
    };

    if db_error.code().code() == "23503" {
        return format_postgres_foreign_key_cell_update_error(
            request,
            db_error.table(),
            db_error.constraint(),
            db_error.detail(),
        );
    }

    format_postgres_error(error)
}

fn format_postgres_foreign_key_cell_update_error(
    request: &CellUpdateRequest,
    referenced_table: Option<&str>,
    constraint: Option<&str>,
    detail: Option<&str>,
) -> String {
    let referenced_table = referenced_table
        .filter(|table| !table.trim().is_empty())
        .unwrap_or("another table");
    let constraint = constraint
        .filter(|constraint| !constraint.trim().is_empty())
        .unwrap_or("a foreign key constraint");

    let mut message = format!(
        "Cannot update {}.{} because {} still references this value via {}. Change the FK to ON UPDATE CASCADE or update referencing rows manually.",
        request.table_name, request.column_name, referenced_table, constraint
    );

    if let Some(detail) = detail.filter(|detail| !detail.trim().is_empty()) {
        message.push_str(&format!(" Detail: {}", detail));
    }

    message
}

/// PostgreSQL connection wrapper
pub struct PostgresConnection {
    client: Arc<Mutex<Client>>,
    pub(crate) statements: Arc<RunningStatements>,
    cancel_token: CancelToken,
    tls: Option<MakeTlsConnector>,
    /// Set once the tokio-postgres connection task terminates, which is the only
    /// authoritative signal that the client can no longer reach the server.
    closed: Arc<AtomicBool>,
    /// Notices raised by the server, drained into each statement's warnings.
    notices: NoticeBuffer,
    subscriber: NotificationSubscriber,
    /// `money` layout probed from this session's `lc_monetary`.
    money_format: MoneyFormatCache,
    client_target: ClientTarget,
    _ssh_tunnel: Option<PostgresSshTunnel>,
    pub(crate) schema_engine: SchemaEngine,
    /// The database this session connected to.
    database: String,
    /// `server_version_num`, e.g. 160002; at least `MIN_POSTGRES_SERVER_VERSION_NUM`.
    pub(crate) server_version_num: i32,
}

/// How another program, such as `pg_dump`, reaches the server this connection reached. A tunnel
/// lives as long as the connection does.
#[derive(Clone)]
pub struct ClientTarget {
    pub host: String,
    pub hostaddr: Option<std::net::IpAddr>,
    pub port: u16,
    pub database: String,
    pub user: Option<String>,
    pub password: Option<String>,
    pub ssl_mode: String,
    pub ssl_ca_cert: Option<String>,
    pub ssl_client_cert: Option<String>,
    pub ssl_client_key: Option<String>,
}

/// A running `COPY ... FROM STDIN`. Dropping it unfinished makes the server discard the rows.
pub struct CopyIn(std::pin::Pin<Box<tokio_postgres::CopyInSink<bytes::Bytes>>>);

impl CopyIn {
    pub async fn send(&mut self, rows: Vec<u8>) -> Result<()> {
        futures::SinkExt::send(&mut self.0, rows.into())
            .await
            .map_err(query_error)
    }

    pub async fn finish(mut self) -> Result<u64> {
        self.0.as_mut().finish().await.map_err(query_error)
    }
}

/// The rows of a running `COPY ... TO STDOUT`, decoded as a query decodes them. The session runs
/// nothing else until the last row is read; dropping this earlier cancels the copy.
pub struct CopyOut {
    rows: std::pin::Pin<Box<BinaryCopyOutStream>>,
    statement: tokio_postgres::Statement,
    money: MoneyFormat,
    cancel: PostgresCancelHandle,
    finished: bool,
}

impl CopyOut {
    pub fn column_names(&self) -> impl Iterator<Item = &str> {
        self.statement.columns().iter().map(|column| column.name())
    }

    pub async fn next_row(&mut self) -> Result<Option<Vec<Value>>> {
        let row = match futures::TryStreamExt::try_next(&mut self.rows).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                self.finished = true;
                return Ok(None);
            }
            Err(error) => {
                self.finished = true;
                return Err(query_error(error));
            }
        };
        with_money_format(&self.money, || {
            self.statement
                .columns()
                .iter()
                .enumerate()
                .map(|(idx, column)| postgres_to_value(&row, column, idx))
                .collect::<Result<Vec<_>>>()
        })
        .map(Some)
    }
}

impl Drop for CopyOut {
    fn drop(&mut self) {
        if !self.finished {
            self.cancel.cancel();
        }
    }
}

fn query_error(error: tokio_postgres::Error) -> ZqlzError {
    ZqlzError::Query(format_postgres_error(&error))
}

/// PostgreSQL 11: catalog SQL uses `prokind`, `indnkeyatts` and `conparentid`
/// unguarded; anything newer is gated on `server_version_num`.
const MIN_POSTGRES_SERVER_VERSION_NUM: i32 = 110000;

/// `version` is the server's `server_version` setting, e.g. "10.23 (Debian 10.23-1)".
fn check_postgres_server_version(version_num: i32, version: &str) -> Result<()> {
    if version_num >= MIN_POSTGRES_SERVER_VERSION_NUM {
        return Ok(());
    }
    let version = version.split_whitespace().next().unwrap_or(version);
    Err(ZqlzError::Connection(format!(
        "PostgreSQL {} is not supported; ZQLZ requires PostgreSQL 11 or newer",
        version
    )))
}

impl PostgresConnection {
    /// The PostgreSQL connection behind a trait object, for what only PostgreSQL can do.
    pub fn of(connection: &dyn zqlz_core::Connection) -> Result<&Self> {
        connection
            .as_any()
            .and_then(|connection| connection.downcast_ref())
            .ok_or_else(|| ZqlzError::NotSupported("This is not a PostgreSQL connection".into()))
    }

    pub fn client_target(&self) -> &ClientTarget {
        &self.client_target
    }

    pub fn server_version_num(&self) -> i32 {
        self.server_version_num
    }

    /// Runs one or more statements and ignores what they return.
    pub async fn batch(&self, sql: &str) -> Result<()> {
        let client = self.client.lock().await;
        self.statements
            .track(client.batch_execute(sql))
            .await
            .map_err(query_error)
    }

    /// Notices raised so far, even while a statement is running. They won't be in its warnings.
    pub fn take_notices(&self) -> Vec<String> {
        take_postgres_notices(&self.notices)
    }

    /// Runs `sql` over the simple protocol, for what the extended one refuses, such as
    /// `EXPLAIN (GENERIC_PLAN)` of a statement with parameters. Values come back as text.
    pub async fn simple_query(&self, sql: &str) -> Result<QueryResult> {
        let client = self.client.lock().await;
        let messages = self
            .statements
            .track(client.simple_query(sql))
            .await
            .map_err(query_error)?;
        drop(client);
        let mut result = QueryResult::empty();
        let mut names = Vec::new();
        for message in messages {
            match message {
                SimpleQueryMessage::RowDescription(columns) => {
                    names = columns.iter().map(|column| column.name().into()).collect();
                    result.columns = columns
                        .iter()
                        .map(|column| postgres_text_column(column.name()))
                        .collect();
                }
                SimpleQueryMessage::Row(row) => {
                    let values = (0..row.len())
                        .map(|index| match row.get(index) {
                            Some(text) => Value::String(text.to_string()),
                            None => Value::Null,
                        })
                        .collect();
                    result.rows.push(Row::new(names.clone(), values));
                }
                _ => {}
            }
        }
        Ok(result)
    }

    pub async fn copy_in(&self, sql: &str) -> Result<CopyIn> {
        let sink = self.client.lock().await.copy_in(sql).await;
        Ok(CopyIn(Box::pin(sink.map_err(query_error)?)))
    }

    /// Every notification this session receives from now on, until it ends. A second call takes
    /// them over from the first.
    pub fn notifications(&self) -> UnboundedReceiver<Notification> {
        let (sender, receiver) = unbounded_channel();
        let mut subscriber = self.subscriber.lock().unwrap_or_else(|e| e.into_inner());
        if !self.closed.load(Ordering::SeqCst) {
            *subscriber = Some(sender);
        }
        receiver
    }

    /// Whether the session has a transaction open.
    pub async fn in_transaction(&self) -> Result<bool> {
        postgres_in_transaction_block(&*self.client.lock().await).await
    }

    /// Loads rows with one `COPY`, in a transaction: every row lands, or none does. `target` is a
    /// quoted table and its columns, `"t" ("a", "b")`, and `values` holds the rows one after
    /// another, stored just as `INSERT INTO "t" ("a", "b") VALUES ($1, $2)` would store them.
    /// Refused when a transaction is already open, since a failure would abort it.
    pub async fn copy_rows(
        &self,
        target: &str,
        column_count: usize,
        values: &[Value],
    ) -> Result<u64> {
        if column_count == 0 || !values.len().is_multiple_of(column_count) {
            return Err(ZqlzError::Query("The rows do not fit the columns".into()));
        }
        let client = self.client.lock().await;
        if postgres_in_transaction_block(&client).await? {
            return Err(ZqlzError::NotSupported(
                "A transaction is open in this session".into(),
            ));
        }
        let placeholders = (1..=column_count)
            .map(|number| format!("${number}"))
            .collect::<Vec<_>>()
            .join(", ");
        // Its own transaction, because `finish` returns before the server commits and would miss a
        // deferred constraint failing.
        client.batch_execute("BEGIN").await.map_err(query_error)?;
        let loaded = async {
            // Only prepared: it names the types the values are encoded for, and fails where an
            // INSERT would but COPY would not, such as on a generated identity column.
            let insert = client
                .prepare(&format!("INSERT INTO {target} VALUES ({placeholders})"))
                .await?;
            let sink = client
                .copy_in(&format!("COPY {target} FROM STDIN (FORMAT binary)"))
                .await?;
            let writer = BinaryCopyInWriter::new(sink, insert.params());
            futures::pin_mut!(writer);
            for row in values.chunks(column_count) {
                let row: Vec<PgValue> = row
                    .iter()
                    .zip(insert.params())
                    .map(|(value, target_type)| PgValue::from_value_for_type(value, target_type))
                    .collect();
                writer.as_mut().write_raw(row).await?;
            }
            let count = writer.finish().await?;
            client.batch_execute("COMMIT").await?;
            Ok(count)
        }
        .await;
        if loaded.is_err() {
            client
                .batch_execute("ROLLBACK")
                .await
                .map_err(query_error)?;
        }
        loaded.map_err(query_error)
    }

    /// Streams what `select_sql` returns. Not for columns of an OID alias type such as `regclass`:
    /// their names take a second query.
    pub async fn copy_out(&self, select_sql: &str) -> Result<CopyOut> {
        let client = self.client.lock().await;
        let statement = client.prepare(select_sql).await.map_err(query_error)?;
        let columns = statement.columns();
        if let Some(column) = columns
            .iter()
            .find(|column| OID_ALIAS_TYPES.contains(&column.type_().name()))
        {
            return Err(ZqlzError::NotSupported(format!(
                "COPY cannot name the values of column {}",
                column.name()
            )));
        }
        let types: Vec<_> = columns
            .iter()
            .map(|column| column.type_().clone())
            .collect();
        let money = money_format_for(&client, &self.money_format, columns).await;
        let stream = client
            .copy_out(&format!("COPY ({select_sql}) TO STDOUT (FORMAT binary)"))
            .await
            .map_err(query_error)?;
        Ok(CopyOut {
            rows: Box::pin(BinaryCopyOutStream::new(stream, &types)),
            statement,
            money,
            cancel: PostgresCancelHandle {
                cancel_token: self.cancel_token.clone(),
                tls: self.tls.clone(),
                statements: None,
            },
            finished: false,
        })
    }

    /// Catalog/introspection reads; see `run_postgres_catalog_query`.
    pub(crate) async fn catalog_query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        Box::pin(run_postgres_catalog_query(&self.client, sql, params)).await
    }
}

#[derive(Debug)]
pub struct PostgresConnectOptions {
    /// Also the name TLS verifies the server certificate against.
    pub host: String,
    /// Address to dial instead of resolving `host` (e.g. an SSH tunnel's local end).
    pub hostaddr: Option<std::net::IpAddr>,
    pub port: u16,
    pub database: String,
    pub user: Option<String>,
    pub password: Option<String>,
    pub ssl_mode: String,
    pub ssl_ca_cert: Option<String>,
    pub ssl_client_cert: Option<String>,
    pub ssl_client_key: Option<String>,
    pub connect_timeout_seconds: Option<u64>,
    pub application_name: Option<String>,
    pub search_path: Option<String>,
    pub keepalive: bool,
    pub ssh_tunnel: Option<PostgresSshTunnel>,
}

impl PostgresConnection {
    /// Connect to a PostgreSQL database
    pub async fn connect(options: PostgresConnectOptions) -> Result<Self> {
        tracing::info!(
            host = %options.host,
            port = %options.port,
            database = %options.database,
            ssl_mode = %options.ssl_mode,
            "connecting to PostgreSQL database"
        );

        // Build connection config
        let mut config = tokio_postgres::Config::new();
        config
            .host(&options.host)
            .port(options.port)
            .dbname(&options.database)
            .keepalives(options.keepalive);
        if let Some(hostaddr) = options.hostaddr {
            config.hostaddr(hostaddr);
        }

        if let Some(u) = options.user.as_deref() {
            config.user(u);
        }
        if let Some(p) = options.password.as_deref() {
            config.password(p);
        }
        if let Some(seconds) = options.connect_timeout_seconds {
            config.connect_timeout(Duration::from_secs(seconds));
        }
        if let Some(application_name) = options.application_name.as_deref() {
            config.application_name(application_name);
        }
        if let Some(search_path) = options.search_path.as_deref() {
            config.options(format!(
                "-c search_path={}",
                escape_startup_option(search_path)
            ));
        }

        let ssl_mode_enum = parse_ssl_mode(&options.ssl_mode)?;
        let client_identity = client_identity_paths(
            options.ssl_client_cert.as_deref(),
            options.ssl_client_key.as_deref(),
        )?;
        config.ssl_mode(ssl_mode_enum);

        // Get the dedicated PostgreSQL runtime
        let runtime = get_postgres_runtime();

        // Determine whether to use TLS or NoTls based on ssl_mode
        let use_tls = !options.ssl_mode.eq_ignore_ascii_case("disable");

        let closed = Arc::new(AtomicBool::new(false));
        let notices = NoticeBuffer::default();
        let subscriber = NotificationSubscriber::default();

        let (client, cancel_token, tls) = if use_tls {
            // Build TLS connector
            let mut tls_builder = TlsConnector::builder();

            // Load CA certificate if provided
            if let Some(ca_cert_path) = options.ssl_ca_cert.as_deref()
                && !ca_cert_path.is_empty()
            {
                let ca_cert_data = fs::read(ca_cert_path).map_err(|e| {
                    ZqlzError::Connection(format!("Failed to read CA certificate: {}", e))
                })?;
                let ca_cert = Certificate::from_pem(&ca_cert_data).map_err(|e| {
                    ZqlzError::Connection(format!("Failed to parse CA certificate: {}", e))
                })?;
                // libpq sslrootcert semantics: trust only the given CA.
                tls_builder.disable_built_in_roots(true);
                tls_builder.add_root_certificate(ca_cert);
            }

            // Load client certificate and key if provided
            if let Some((client_cert_path, client_key_path)) = client_identity {
                let client_cert_data = fs::read(client_cert_path).map_err(|e| {
                    ZqlzError::Connection(format!("Failed to read client certificate: {}", e))
                })?;
                let client_key_data = fs::read(client_key_path).map_err(|e| {
                    ZqlzError::Connection(format!("Failed to read client key: {}", e))
                })?;

                // Combine cert and key into PKCS12 identity
                let identity =
                    Identity::from_pkcs8(&client_cert_data, &client_key_data).map_err(|e| {
                        ZqlzError::Connection(format!(
                            "Failed to create identity from certificate and key: {}",
                            e
                        ))
                    })?;
                tls_builder.identity(identity);
            }

            let (accept_invalid_hostnames, accept_invalid_certs) =
                tls_verification_exemptions(&options.ssl_mode, options.ssl_ca_cert.as_deref());
            tls_builder.danger_accept_invalid_hostnames(accept_invalid_hostnames);
            tls_builder.danger_accept_invalid_certs(accept_invalid_certs);

            let tls_connector = tls_builder.build().map_err(|e| {
                ZqlzError::Connection(format!("Failed to build TLS connector: {}", e))
            })?;
            let tls = MakeTlsConnector::new(tls_connector);

            let (client, connection) = runtime
                .spawn({
                    let config = config.clone();
                    let tls = tls.clone();
                    async move { config.connect(tls).await }
                })
                .await
                .map_err(|e| {
                    ZqlzError::Connection(format!("PostgreSQL connection task failed: {}", e))
                })?
                .map_err(|e| {
                    ZqlzError::Connection(format_postgres_connect_error(
                        &e,
                        &options.host,
                        options.port,
                    ))
                })?;

            let cancel_token = client.cancel_token();

            spawn_postgres_connection_task(
                runtime,
                connection,
                Arc::clone(&closed),
                Arc::clone(&notices),
                Arc::clone(&subscriber),
            );

            (client, cancel_token, Some(tls))
        } else {
            // No TLS
            let (client, connection) = runtime
                .spawn({
                    let config = config.clone();
                    async move { config.connect(NoTls).await }
                })
                .await
                .map_err(|e| {
                    ZqlzError::Connection(format!("PostgreSQL connection task failed: {}", e))
                })?
                .map_err(|e| {
                    ZqlzError::Connection(format_postgres_connect_error(
                        &e,
                        &options.host,
                        options.port,
                    ))
                })?;

            let cancel_token = client.cancel_token();

            spawn_postgres_connection_task(
                runtime,
                connection,
                Arc::clone(&closed),
                Arc::clone(&notices),
                Arc::clone(&subscriber),
            );

            (client, cancel_token, None)
        };

        let version_error = |e: tokio_postgres::Error| {
            ZqlzError::Connection(format!(
                "Failed to read the PostgreSQL server version: {}",
                format_postgres_error(&e)
            ))
        };
        let version_row = client
            .query_one(
                "SELECT current_setting('server_version_num')::int4, current_setting('server_version')",
                &[],
            )
            .await
            .map_err(version_error)?;
        let server_version_num: i32 = version_row.try_get(0).map_err(version_error)?;
        let server_version: String = version_row.try_get(1).map_err(version_error)?;
        check_postgres_server_version(server_version_num, &server_version)?;

        tracing::info!(
            host = %options.host,
            port = %options.port,
            database = %options.database,
            ssl_mode = %options.ssl_mode,
            "PostgreSQL connection established"
        );
        let client = Arc::new(Mutex::new(client));
        let schema_engine = SchemaEngine::new(
            Arc::new(PostgresCatalog::new(client.clone())),
            Arc::new(DefaultDialect),
        );
        Ok(Self {
            client,
            statements: Arc::default(),
            cancel_token,
            tls,
            closed,
            notices,
            subscriber,
            money_format: MoneyFormatCache::default(),
            client_target: ClientTarget {
                host: options.host,
                hostaddr: options.hostaddr,
                port: options.port,
                database: options.database.clone(),
                user: options.user,
                password: options.password,
                ssl_mode: options.ssl_mode,
                ssl_ca_cert: options.ssl_ca_cert,
                ssl_client_cert: options.ssl_client_cert,
                ssl_client_key: options.ssl_client_key,
            },
            _ssh_tunnel: options.ssh_tunnel,
            schema_engine,
            database: options.database,
            server_version_num,
        })
    }
}

/// Escape a value for SQL literal inclusion (for PostgreSQL)
#[cfg(test)]
mod tests {
    use super::pg_value::{PgArrayValue, PgNumericString, encode_pg_numeric};
    use super::value_format::{
        format_postgres_binary_display_value, format_postgres_network_value,
        format_postgres_tstzrange_value, format_postgres_tsvector_value,
    };
    use super::value_literal::value_to_pg_literal_for_type;
    use super::{
        client_identity_paths, escape_startup_option,
        format_postgres_foreign_key_cell_update_error, is_postgres_foreign_table_browse_error,
        is_postgres_missing_user_mapping_error, leading_sql_keyword, parse_ssl_mode,
        postgres_closed_session_error, requires_simple_query_protocol, tls_verification_exemptions,
    };
    use bytes::BytesMut;
    use postgres_types::FromSql;
    use zqlz_core::{CellUpdateRequest, RowIdentifier, Value};

    /// The encoder must be the inverse of the decoder the driver already uses to
    /// read NUMERIC columns.
    ///
    /// Compared numerically because the decoder trims trailing fraction zeros,
    /// so `-6.0000` legitimately comes back as `-6`.
    #[track_caller]
    fn assert_numeric_round_trips(text: &str) {
        let mut buffer = BytesMut::new();
        encode_pg_numeric(text, &mut buffer).expect("numeric encodes");
        let decoded = PgNumericString::parse(&buffer).expect("numeric decodes");
        assert!(
            Value::Decimal(decoded.clone()).is_equivalent_to(&Value::Decimal(text.to_string())),
            "round trip changed the value: {} became {}",
            text,
            decoded
        );
    }

    #[test]
    fn rejects_servers_older_than_postgres_11() {
        assert!(super::check_postgres_server_version(110000, "11.0").is_ok());
        assert!(super::check_postgres_server_version(180001, "18.1").is_ok());
        let error =
            super::check_postgres_server_version(100023, "10.23 (Debian 10.23-1.pgdg110+1)")
                .expect_err("PostgreSQL 10 is rejected");
        assert_eq!(
            error.to_string(),
            "Connection error: PostgreSQL 10.23 is not supported; ZQLZ requires PostgreSQL 11 or newer"
        );
    }

    #[test]
    fn pg_numeric_encoding_round_trips() {
        assert_numeric_round_trips("0");
        assert_numeric_round_trips("1");
        assert_numeric_round_trips("-1");
        assert_numeric_round_trips("12345.6789");
        assert_numeric_round_trips("-6.0000");
        assert_numeric_round_trips("0.5");
        assert_numeric_round_trips("1000000");
        assert_numeric_round_trips("0.0001");
    }

    /// The whole reason decimals travel as text: these do not fit in an f64.
    #[test]
    fn pg_numeric_encoding_preserves_wide_values() {
        assert_numeric_round_trips("20000000000000000001.5");
        assert_numeric_round_trips("123456789012345678901234567890.123456789");
    }

    #[test]
    fn pg_numeric_encoding_rejects_non_numeric_text() {
        let mut buffer = BytesMut::new();
        assert!(encode_pg_numeric("0 WHERE 1=1 -- ", &mut buffer).is_err());
        assert!(encode_pg_numeric("abc", &mut buffer).is_err());
        assert!(encode_pg_numeric("", &mut buffer).is_err());
    }

    #[test]
    fn postgres_array_literals_include_cast_when_type_known() {
        assert_eq!(
            value_to_pg_literal_for_type(
                &Value::Array(vec![Value::String("one".to_string())]),
                Some("text[]")
            ),
            "ARRAY['one']::text[]"
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::Array(vec![]), Some("TextArray")),
            "ARRAY[]::text[]"
        );
        assert_eq!(
            value_to_pg_literal_for_type(
                &Value::Array(vec![Value::Json(serde_json::json!({ "enabled": true }))]),
                Some("jsonb[]")
            ),
            "ARRAY['{\"enabled\":true}']::jsonb[]"
        );
        assert_eq!(
            value_to_pg_literal_for_type(
                &Value::Array(vec![Value::Float64(12.5)]),
                Some("numeric[]")
            ),
            "ARRAY[12.5]::numeric[]"
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::Array(vec![]), Some("public.status[]")),
            "ARRAY[]::public.status[]"
        );
    }

    #[test]
    fn postgres_special_string_literals_include_cast_when_type_known() {
        assert_eq!(
            value_to_pg_literal_for_type(&Value::String("active".to_string()), Some("status")),
            "'active'::status"
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::String("[1,4)".to_string()), Some("int4range")),
            "'[1,4)'::int4range"
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::String("192.168.0.1".to_string()), Some("inet")),
            "'192.168.0.1'::inet"
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::String("plain".to_string()), Some("text")),
            "'plain'"
        );
    }

    #[test]
    fn postgres_foreign_table_browse_fallback_matches_user_mapping_failure() {
        assert!(is_postgres_foreign_table_browse_error(
            "Table operation failed: Query error: Failed to execute query: user mapping not found for user \"postgres\", server \"zqlz_feature_lab_postgres_server\" (code: SqlState(E42704))"
        ));
        assert!(is_postgres_missing_user_mapping_error(
            "Table operation failed: Query error: Failed to execute query: user mapping not found for user \"postgres\", server \"zqlz_feature_lab_postgres_server\" (code: SqlState(E42704))"
        ));
    }

    #[test]
    fn server_positions_become_lines_and_columns() {
        let sql = "SELECT 'é'\nFORM t";
        use super::line_and_column;
        assert_eq!(line_and_column(sql, 1), (1, 1));
        assert_eq!(line_and_column(sql, 12), (2, 1));
        assert_eq!(line_and_column(sql, 17), (2, 6));
    }

    #[test]
    fn startup_option_escapes_whitespace_and_backslashes() {
        assert_eq!(escape_startup_option("app, public"), "app,\\ public");
        assert_eq!(escape_startup_option("a\\b"), "a\\\\b");
        assert_eq!(escape_startup_option("public"), "public");
    }

    #[test]
    fn parse_ssl_mode_accepts_known_modes_and_rejects_the_rest() {
        use tokio_postgres::config::SslMode;
        assert_eq!(parse_ssl_mode("disable").ok(), Some(SslMode::Disable));
        assert_eq!(parse_ssl_mode("Allow").ok(), Some(SslMode::Prefer));
        assert_eq!(parse_ssl_mode("verify-full").ok(), Some(SslMode::Require));
        let error = parse_ssl_mode("verfy-full").unwrap_err().to_string();
        assert!(
            error.contains("verfy-full") && error.contains("verify-ca"),
            "{error}"
        );
    }

    #[test]
    fn client_identity_requires_both_cert_and_key() {
        assert_eq!(client_identity_paths(None, None).ok(), Some(None));
        assert_eq!(client_identity_paths(Some(""), Some("")).ok(), Some(None));
        assert_eq!(
            client_identity_paths(Some("c.pem"), Some("k.pem")).ok(),
            Some(Some(("c.pem", "k.pem")))
        );
        let missing_key = client_identity_paths(Some("c.pem"), None)
            .unwrap_err()
            .to_string();
        assert!(missing_key.contains("key file is missing"), "{missing_key}");
        let missing_cert = client_identity_paths(None, Some("k.pem"))
            .unwrap_err()
            .to_string();
        assert!(
            missing_cert.contains("certificate file is missing"),
            "{missing_cert}"
        );
    }

    #[test]
    fn tls_verification_follows_libpq_ssl_modes() {
        // (accept_invalid_hostnames, accept_invalid_certs)
        assert_eq!(tls_verification_exemptions("prefer", None), (true, true));
        assert_eq!(
            tls_verification_exemptions("require", Some("")),
            (true, true)
        );
        assert_eq!(
            tls_verification_exemptions("require", Some("/ca.pem")),
            (true, false)
        );
        assert_eq!(
            tls_verification_exemptions("verify-ca", Some("/ca.pem")),
            (true, false)
        );
        assert_eq!(
            tls_verification_exemptions("verify-full", Some("/ca.pem")),
            (false, false)
        );
        // No CA file: the chain is still verified, against the system roots.
        assert_eq!(
            tls_verification_exemptions("verify-ca", None),
            (true, false)
        );
        assert_eq!(
            tls_verification_exemptions("verify-full", None),
            (false, false)
        );
    }

    #[test]
    fn display_types_with_versioned_or_wide_binary_forms() {
        assert_eq!(
            format_postgres_binary_display_value("jsonpath", b"\x01$.a").unwrap(),
            "$.a"
        );
        assert_eq!(
            format_postgres_binary_display_value("ltree", b"\x01a.b").unwrap(),
            "a.b"
        );
        assert_eq!(
            format_postgres_binary_display_value("xid8", &750u64.to_be_bytes()).unwrap(),
            "750"
        );
        assert_eq!(
            format_postgres_binary_display_value("regconfig", &13_000u32.to_be_bytes()).unwrap(),
            "13000"
        );
    }

    #[test]
    fn tsvector_doubles_backslashes_like_tsvectorout() {
        let mut raw = 1i32.to_be_bytes().to_vec();
        raw.extend_from_slice(b"a\\b\0");
        raw.extend_from_slice(&0i16.to_be_bytes());
        assert_eq!(format_postgres_tsvector_value(&raw).unwrap(), "'a\\\\b'");
    }

    #[test]
    fn float4_literals_compare_in_float4() {
        assert_eq!(
            value_to_pg_literal_for_type(&Value::Float32(0.1), Some("real")),
            "'0.1'::float4"
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::Float64(0.1), Some("real")),
            "'0.1'::float4"
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::Float64(0.1), Some("float8")),
            "0.1"
        );
    }

    #[test]
    fn mixed_case_type_names_are_quoted_in_casts() {
        assert_eq!(
            value_to_pg_literal_for_type(&Value::String("b".into()), Some("Status")),
            "'b'::\"Status\""
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::String("b".into()), Some("\"Status\"")),
            "'b'::\"Status\""
        );
        assert_eq!(
            value_to_pg_literal_for_type(&Value::String("b".into()), Some("app.status")),
            "'b'::app.status"
        );
        assert_eq!(
            value_to_pg_literal_for_type(
                &Value::Array(vec![Value::String("b".into())]),
                Some("Status[]")
            ),
            "ARRAY['b']::\"Status\"[]"
        );
    }

    #[test]
    fn postgres_foreign_table_browse_fallback_ignores_regular_syntax_error() {
        assert!(!is_postgres_foreign_table_browse_error(
            "syntax error at or near \"select\""
        ));
    }

    #[test]
    fn postgres_network_binary_values_render_like_postgres_text() {
        assert_eq!(
            format_postgres_network_value("inet", &[2, 32, 0, 4, 192, 168, 10, 20]).unwrap(),
            "192.168.10.20"
        );
        assert_eq!(
            format_postgres_network_value("cidr", &[2, 24, 1, 4, 192, 168, 10, 0]).unwrap(),
            "192.168.10.0/24"
        );
    }

    #[test]
    fn postgres_tsvector_binary_value_renders_lexemes_and_positions() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&1_i32.to_be_bytes());
        raw.extend_from_slice(b"ada");
        raw.push(0);
        raw.extend_from_slice(&1_i16.to_be_bytes());
        raw.extend_from_slice(&(0xc000_u16 | 1).to_be_bytes());

        assert_eq!(format_postgres_tsvector_value(&raw).unwrap(), "'ada':1A");
    }

    #[test]
    fn postgres_tstzrange_binary_value_renders_range_bounds() {
        let mut raw = Vec::new();
        raw.push(0x12);
        raw.extend_from_slice(&8_i32.to_be_bytes());
        raw.extend_from_slice(&789_004_800_000_000_i64.to_be_bytes());

        assert_eq!(
            format_postgres_tstzrange_value(&raw).unwrap(),
            "[\"2025-01-01 00:00:00+00\",)"
        );
    }

    #[test]
    fn postgres_hstore_binary_value_renders_key_value_pairs() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&2_i32.to_be_bytes());
        for (key, value) in [("source", "api"), ("segment", "developer")] {
            raw.extend_from_slice(&(key.len() as i32).to_be_bytes());
            raw.extend_from_slice(key.as_bytes());
            raw.extend_from_slice(&(value.len() as i32).to_be_bytes());
            raw.extend_from_slice(value.as_bytes());
        }

        assert_eq!(
            format_postgres_binary_display_value("hstore", &raw).unwrap(),
            "\"source\"=>\"api\", \"segment\"=>\"developer\""
        );
    }

    #[test]
    fn postgres_geometry_binary_values_render_text_shapes() {
        let mut point = Vec::new();
        point.extend_from_slice(&26.0_f64.to_be_bytes());
        point.extend_from_slice(&42.0_f64.to_be_bytes());
        assert_eq!(
            format_postgres_binary_display_value("point", &point).unwrap(),
            "(26,42)"
        );

        let mut polygon = Vec::new();
        polygon.extend_from_slice(&2_i32.to_be_bytes());
        for value in [0.0_f64, 0.0, 2.0, 2.0] {
            polygon.extend_from_slice(&value.to_be_bytes());
        }
        assert_eq!(
            format_postgres_binary_display_value("polygon", &polygon).unwrap(),
            "((0,0),(2,2))"
        );
    }

    #[test]
    fn postgres_range_binary_values_render_by_subtype() {
        let mut int4range = Vec::new();
        int4range.push(0x06);
        int4range.extend_from_slice(&4_i32.to_be_bytes());
        int4range.extend_from_slice(&1_i32.to_be_bytes());
        int4range.extend_from_slice(&4_i32.to_be_bytes());
        int4range.extend_from_slice(&4_i32.to_be_bytes());
        assert_eq!(
            format_postgres_binary_display_value("int4range", &int4range).unwrap(),
            "[1,4]"
        );

        let mut daterange = Vec::new();
        daterange.push(0x12);
        daterange.extend_from_slice(&4_i32.to_be_bytes());
        daterange.extend_from_slice(&9132_i32.to_be_bytes());
        assert_eq!(
            format_postgres_binary_display_value("daterange", &daterange).unwrap(),
            "[2025-01-01,)"
        );
    }

    #[test]
    fn postgres_binary_array_values_render_elements() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&1_i32.to_be_bytes());
        raw.extend_from_slice(&0_i32.to_be_bytes());
        raw.extend_from_slice(&869_i32.to_be_bytes());
        raw.extend_from_slice(&2_i32.to_be_bytes());
        raw.extend_from_slice(&1_i32.to_be_bytes());

        for address in [[192, 168, 10, 20], [10, 0, 1, 42]] {
            raw.extend_from_slice(&8_i32.to_be_bytes());
            raw.extend_from_slice(&[2, 32, 0, 4]);
            raw.extend_from_slice(&address);
        }

        assert_eq!(
            PgArrayValue::from_sql(&postgres_types::Type::INET_ARRAY, &raw)
                .unwrap()
                .0,
            Value::Array(vec![
                Value::String("192.168.10.20".to_string()),
                Value::String("10.0.1.42".to_string()),
            ])
        );
    }

    #[test]
    fn postgres_misc_binary_values_render_text() {
        assert_eq!(
            format_postgres_binary_display_value("money", &(-123456789_i64).to_be_bytes()).unwrap(),
            "-$1,234,567.89"
        );

        let mut interval = Vec::new();
        interval.extend_from_slice(&3_600_000_000_i64.to_be_bytes());
        interval.extend_from_slice(&2_i32.to_be_bytes());
        interval.extend_from_slice(&1_i32.to_be_bytes());
        assert_eq!(
            format_postgres_binary_display_value("interval", &interval).unwrap(),
            "1 mon 2 days 01:00:00"
        );

        let mut bits = Vec::new();
        bits.extend_from_slice(&4_i32.to_be_bytes());
        bits.push(0b1010_0000);
        assert_eq!(
            format_postgres_binary_display_value("bit", &bits).unwrap(),
            "1010"
        );

        assert_eq!(
            format_postgres_binary_display_value("pg_lsn", &0x16_B374_D848_u64.to_be_bytes())
                .unwrap(),
            "16/B374D848"
        );
    }

    #[test]
    fn postgres_foreign_key_cell_update_error_names_dependent_table_and_constraint() {
        let request = CellUpdateRequest {
            table_name: "zqlz_lab.tenants".to_string(),
            column_name: "tenant_id".to_string(),
            column_type: Some("uuid".to_string()),
            row_column_types: vec![("tenant_id".to_string(), "uuid".to_string())],
            new_value: Some(Value::String(
                "00000000-0000-0000-0000-000000020001".to_string(),
            )),
            row_identifier: RowIdentifier::PrimaryKey(vec![(
                "tenant_id".to_string(),
                Value::String("00000000-0000-0000-0000-000000000001".to_string()),
            )]),
        };

        let message = format_postgres_foreign_key_cell_update_error(
            &request,
            Some("customers"),
            Some("customers_tenant_id_fkey"),
            Some(
                "Key (tenant_id)=(00000000-0000-0000-0000-000000000001) is still referenced from table \"customers\".",
            ),
        );

        assert!(message.contains("Cannot update zqlz_lab.tenants.tenant_id"));
        assert!(message.contains("customers still references this value"));
        assert!(message.contains("customers_tenant_id_fkey"));
        assert!(message.contains("ON UPDATE CASCADE"));
        assert!(message.contains("Key (tenant_id)="));
    }

    #[test]
    fn leading_sql_keyword_skips_whitespace_and_comments() {
        assert_eq!(leading_sql_keyword("VACUUM t").as_deref(), Some("VACUUM"));
        assert_eq!(
            leading_sql_keyword("  \n\t vacuum t").as_deref(),
            Some("VACUUM")
        );
        assert_eq!(
            leading_sql_keyword("-- warm up\nVACUUM t").as_deref(),
            Some("VACUUM")
        );
        assert_eq!(
            leading_sql_keyword("/* warm up */ VACUUM t").as_deref(),
            Some("VACUUM")
        );
        assert_eq!(leading_sql_keyword("   ").as_deref(), None);
        assert_eq!(leading_sql_keyword("-- only a comment").as_deref(), None);
    }

    #[test]
    fn requires_simple_query_protocol_detects_non_transactable_statements() {
        assert!(requires_simple_query_protocol("VACUUM users;"));
        assert!(requires_simple_query_protocol("vacuum (analyze) users"));
        assert!(requires_simple_query_protocol("-- x\nVACUUM t"));
        assert!(requires_simple_query_protocol("/* x */ VACUUM t"));
        assert!(requires_simple_query_protocol("\n\n   REINDEX TABLE users"));
        assert!(requires_simple_query_protocol("CLUSTER users USING idx"));
        assert!(requires_simple_query_protocol("DISCARD ALL"));
        assert!(requires_simple_query_protocol("CREATE DATABASE demo"));
        assert!(requires_simple_query_protocol(
            "DROP DATABASE IF EXISTS demo"
        ));
        assert!(requires_simple_query_protocol(
            "ALTER SYSTEM SET work_mem = '64MB'"
        ));
        assert!(requires_simple_query_protocol(
            "CREATE TABLESPACE ts LOCATION '/x'"
        ));
        assert!(requires_simple_query_protocol(
            "CREATE INDEX CONCURRENTLY idx ON users (id)"
        ));
        assert!(requires_simple_query_protocol(
            "CREATE UNIQUE INDEX CONCURRENTLY idx ON users (id)"
        ));
        assert!(requires_simple_query_protocol(
            "DROP INDEX CONCURRENTLY idx"
        ));
    }

    #[test]
    fn requires_simple_query_protocol_ignores_ordinary_statements() {
        assert!(!requires_simple_query_protocol("SELECT 1"));
        assert!(!requires_simple_query_protocol("INSERT INTO t VALUES (1)"));
        assert!(!requires_simple_query_protocol("UPDATE t SET a = 1"));
        assert!(!requires_simple_query_protocol(
            "CREATE INDEX idx ON users (id)"
        ));
        assert!(!requires_simple_query_protocol("CREATE TABLE t (id int)"));
        assert!(!requires_simple_query_protocol(
            "SELECT 'VACUUM users' AS note"
        ));
        assert!(!requires_simple_query_protocol(
            "INSERT INTO logs (message) VALUES ('VACUUM users')"
        ));
        assert!(!requires_simple_query_protocol("SELECT \"VACUUM\" FROM t"));
        assert!(!requires_simple_query_protocol("-- VACUUM users\nSELECT 1"));
        assert!(!requires_simple_query_protocol(""));
    }

    /// Connects to the opt-in test server described by the `ZQLZ_PG_TEST_*` env vars.
    async fn connect_live_test_server(application_name: &str) -> super::PostgresConnection {
        use super::{PostgresConnectOptions, PostgresConnection};

        let port: u16 = std::env::var("ZQLZ_PG_TEST_PORT")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(5432);

        let options = PostgresConnectOptions {
            host: std::env::var("ZQLZ_PG_TEST_HOST").unwrap_or_else(|_| "localhost".to_string()),
            port,
            database: std::env::var("ZQLZ_PG_TEST_DB").unwrap_or_else(|_| "postgres".to_string()),
            user: Some(
                std::env::var("ZQLZ_PG_TEST_USER").unwrap_or_else(|_| "postgres".to_string()),
            ),
            password: Some(
                std::env::var("ZQLZ_PG_TEST_PASSWORD").unwrap_or_else(|_| "postgres".to_string()),
            ),
            ssl_mode: "disable".to_string(),
            ssl_ca_cert: None,
            ssl_client_cert: None,
            ssl_client_key: None,
            connect_timeout_seconds: Some(10),
            application_name: Some(application_name.to_string()),
            search_path: None,
            keepalive: true,
            ssh_tunnel: None,
            hostaddr: None,
        };

        PostgresConnection::connect(options)
            .await
            .expect("connect to test PostgreSQL server")
    }

    /// App database work runs on GCD worker threads (512 KiB stacks), and debug builds give every
    /// async frame room for its child's whole future, so the catalog path must stay shallow: this
    /// runs it on a thread with 192 KiB, leaving the rest for the callers above it.
    #[test]
    #[ignore = "requires a live PostgreSQL server"]
    fn catalog_reads_fit_a_small_thread_stack() {
        let stack = std::env::var("ZQLZ_PG_TEST_STACK_KIB")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(192);
        std::thread::Builder::new()
            .stack_size(stack * 1024)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("runtime");
                runtime.block_on(async {
                    use zqlz_core::Connection as _;
                    let connection = Box::pin(connect_live_test_server("zqlz-stack-test")).await;
                    connection
                        .resolve_scope(zqlz_core::ConnectionScope::Default)
                        .await
                        .expect("resolve scope");
                    connection.execute("BEGIN", &[]).await.expect("begin");
                    connection
                        .resolve_scope(zqlz_core::ConnectionScope::Default)
                        .await
                        .expect("resolve scope in a transaction");
                    connection.execute("ROLLBACK", &[]).await.expect("rollback");
                });
            })
            .expect("spawn")
            .join()
            .expect("catalog reads overflowed the stack");
    }

    /// A failing catalog read must not abort a transaction the user has open,
    /// whether typed as BEGIN or started by the driver, and must still see its
    /// uncommitted DDL.
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn failing_catalog_read_leaves_the_open_transaction_usable() {
        use zqlz_core::Connection as _;

        let connection = connect_live_test_server("zqlz-catalog-savepoint-test").await;
        assert!(connection.catalog_query("SELECT 1/0", &[]).await.is_err());
        connection
            .execute("SELECT 1", &[])
            .await
            .expect("no transaction to abort");

        connection.execute("BEGIN", &[]).await.expect("begin");
        connection
            .execute("CREATE TEMP TABLE zqlz_catalog_savepoint (id int)", &[])
            .await
            .expect("create temp table");
        assert!(connection.catalog_query("SELECT 1/0", &[]).await.is_err());
        let visible = connection
            .catalog_query(
                "SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 'zqlz_catalog_savepoint'",
                &[],
            )
            .await
            .expect("catalog read inside the transaction");
        assert_eq!(
            visible
                .rows
                .first()
                .and_then(|row| row.get(0))
                .and_then(|value| value.as_i64()),
            Some(1)
        );
        connection
            .execute("ROLLBACK", &[])
            .await
            .expect("typed transaction still usable");

        let transaction = connection
            .begin_transaction()
            .await
            .expect("begin transaction");
        assert!(connection.catalog_query("SELECT 1/0", &[]).await.is_err());
        transaction
            .query("SELECT 1", &[])
            .await
            .expect("driver transaction still usable");
        transaction.rollback().await.expect("rollback");
    }

    /// The money probe and OID-name lookup the driver runs after a user query
    /// must not abort the user's transaction when they fail. Shadowing `money`
    /// and `regclass` on the search_path makes both fail deterministically.
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn failing_follow_up_lookups_leave_the_open_transaction_usable() {
        use zqlz_core::{Connection as _, Value};

        let connection = connect_live_test_server("zqlz-follow-up-savepoint-test").await;
        for statement in [
            "BEGIN",
            "CREATE SCHEMA zqlz_follow_up_guard",
            "CREATE DOMAIN zqlz_follow_up_guard.money AS int",
            "CREATE DOMAIN zqlz_follow_up_guard.regclass AS int CHECK (VALUE < 0)",
            "SET LOCAL search_path = zqlz_follow_up_guard, pg_catalog",
        ] {
            connection.execute(statement, &[]).await.expect(statement);
        }
        let sql = "SELECT 1::pg_catalog.money, 'pg_class'::pg_catalog.regclass";
        let fallback = Some(vec![
            Value::String("$1.00".to_string()),
            Value::String("1259".to_string()),
        ]);
        let result = connection
            .query(sql, &[])
            .await
            .expect("query whose follow-up lookups fail");
        assert_eq!(result.rows.first().map(|row| row.values.clone()), fallback);
        // A catalog read is already under a savepoint, so its follow-ups nest one.
        let result = connection
            .catalog_query(sql, &[])
            .await
            .expect("catalog read whose follow-up lookups fail");
        assert_eq!(result.rows.first().map(|row| row.values.clone()), fallback);
        connection
            .execute("SELECT 1", &[])
            .await
            .expect("transaction still usable");
        connection.execute("ROLLBACK", &[]).await.expect("rollback");
    }

    /// Opt-in end-to-end check against a real PostgreSQL server. Set the
    /// `ZQLZ_PG_TEST_*` env vars and run with `--ignored`.
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn vacuum_runs_outside_transaction_and_is_refused_inside_one() {
        use zqlz_core::Connection as _;

        let connection = connect_live_test_server("zqlz-vacuum-test").await;

        connection
            .execute("DROP TABLE IF EXISTS zqlz_vacuum_demo", &[])
            .await
            .expect("drop demo table");
        connection
            .execute("CREATE TABLE zqlz_vacuum_demo (id int primary key)", &[])
            .await
            .expect("create demo table");
        connection
            .execute("INSERT INTO zqlz_vacuum_demo VALUES (1), (2), (3)", &[])
            .await
            .expect("seed demo table");

        connection
            .execute("VACUUM zqlz_vacuum_demo", &[])
            .await
            .expect("VACUUM must succeed outside a transaction");
        connection
            .execute("-- warm up\nVACUUM (ANALYZE) zqlz_vacuum_demo", &[])
            .await
            .expect("commented VACUUM (ANALYZE) must succeed");
        connection
            .query("VACUUM zqlz_vacuum_demo", &[])
            .await
            .expect("VACUUM through query() must succeed");

        let transaction = connection
            .begin_transaction()
            .await
            .expect("begin transaction");
        let error = transaction
            .execute("VACUUM zqlz_vacuum_demo", &[])
            .await
            .expect_err("VACUUM inside a transaction must be refused");
        assert!(
            error
                .to_string()
                .contains("cannot run inside a transaction block"),
            "unexpected error: {error}"
        );
        transaction.rollback().await.expect("rollback");

        connection
            .execute("SELECT 1", &[])
            .await
            .expect("connection still usable after refusal");
        connection
            .execute("DROP TABLE zqlz_vacuum_demo", &[])
            .await
            .expect("cleanup demo table");
    }

    #[test]
    fn copy_stdio_direction_detects_only_stdio_copies() {
        use super::{CopyStdioDirection, copy_stdio_direction};

        assert_eq!(
            copy_stdio_direction("COPY (SELECT 1) TO STDOUT"),
            Some(CopyStdioDirection::ToStdout)
        );
        assert_eq!(
            copy_stdio_direction("/* x */ copy t to stdout with (format csv)"),
            Some(CopyStdioDirection::ToStdout)
        );
        assert_eq!(
            copy_stdio_direction("COPY t (a, b) FROM STDIN"),
            Some(CopyStdioDirection::FromStdin)
        );
        assert_eq!(copy_stdio_direction("COPY t TO '/tmp/out.csv'"), None);
        assert_eq!(copy_stdio_direction("COPY t FROM PROGRAM 'cat x'"), None);
        assert_eq!(copy_stdio_direction("SELECT 'COPY t TO STDOUT'"), None);
        assert_eq!(copy_stdio_direction("SELECT 1 -- COPY t TO STDOUT"), None);
        assert_eq!(copy_stdio_direction("COPY t TO \"stdout\""), None);
    }

    #[test]
    fn statement_result_follows_the_result_set_not_the_verb() {
        use super::statement_result_from_query_result;
        use zqlz_core::{ColumnMeta, QueryResult, Row, Value};

        let result = |columns: usize, rows: usize, affected_rows: u64, warnings: &[&str]| {
            let columns: Vec<ColumnMeta> = (0..columns)
                .map(|i| ColumnMeta {
                    name: format!("c{i}"),
                    data_type: "int4".to_string(),
                    nullable: true,
                    ordinal: i,
                    max_length: None,
                    precision: None,
                    scale: None,
                    auto_increment: false,
                    default_value: None,
                    comment: None,
                    enum_values: None,
                })
                .collect::<Vec<_>>();
            let rows = (0..rows)
                .map(|_| Row::new(vec!["c0".to_string()], vec![Value::Int32(1)]))
                .collect::<Vec<_>>();
            QueryResult {
                id: uuid::Uuid::new_v4(),
                columns,
                total_rows: Some(rows.len() as u64),
                rows,
                is_estimated_total: false,
                affected_rows,
                execution_time_ms: 0,
                warnings: warnings.iter().map(|w| w.to_string()).collect(),
            }
        };

        // INSERT ... RETURNING: columns present, so the rows come back.
        let returning = statement_result_from_query_result(result(1, 2, 0, &[]));
        assert!(returning.is_query);
        assert_eq!(returning.affected_rows, 2);
        assert_eq!(returning.result.expect("rows").rows.len(), 2);

        // Zero-row RETURNING still reports its columns.
        let empty = statement_result_from_query_result(result(1, 0, 0, &[]));
        assert!(empty.is_query && empty.result.is_some());

        // Plain command: only the affected row count.
        let command = statement_result_from_query_result(result(0, 0, 5, &[]));
        assert!(!command.is_query && command.result.is_none());
        assert_eq!(command.affected_rows, 5);

        // Plain command that raised notices keeps them on an empty result.
        let noisy = statement_result_from_query_result(result(0, 0, 0, &["NOTICE: hi"]));
        assert!(!noisy.is_query);
        assert_eq!(noisy.result.expect("warnings").warnings, vec!["NOTICE: hi"]);
    }

    /// A dead session is what a server that went away mid-session leaves behind,
    /// and every statement path then fails on it. The message has to name the
    /// connection rather than whichever internal step noticed first, and it has
    /// to be a connection error so reconnecting paths treat it as transport loss.
    #[test]
    fn a_closed_session_reports_the_connection_not_an_internal_step() {
        let error = postgres_closed_session_error();
        let message = error.to_string().to_ascii_lowercase();
        assert!(
            message.contains("postgresql connection was closed"),
            "unexpected error: {error}"
        );
        assert!(
            !message.contains("transaction state") && !message.contains("savepoint"),
            "the message must not name an internal guard step: {error}"
        );
        assert!(
            matches!(error, zqlz_core::ZqlzError::Connection(_)),
            "transport loss must be a connection error, got {error:?}"
        );
    }

    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn a_notification_shows_with_the_next_query() {
        use zqlz_core::Connection as _;

        let listener = connect_live_test_server("zqlz-listen-test").await;
        let sender = connect_live_test_server("zqlz-notify-test").await;
        listener.execute("LISTEN zqlz", &[]).await.expect("listen");
        sender
            .execute("NOTIFY zqlz, 'hello'", &[])
            .await
            .expect("notify");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let result = listener.query("SELECT 1", &[]).await.expect("query");
        assert!(
            result
                .warnings
                .iter()
                .any(|text| text.starts_with("NOTIFY zqlz") && text.ends_with(": hello")),
            "{:?}",
            result.warnings
        );
    }

    /// Opt-in: result-set-vs-command is decided by the server, for every verb,
    /// on a plain connection and inside a transaction; notices and COPY work.
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn result_sets_notices_and_copy_work_for_every_statement_kind() {
        use zqlz_core::{Connection as _, Value};

        let connection = connect_live_test_server("zqlz-dispatch-test").await;
        for sql in [
            "CREATE SCHEMA IF NOT EXISTS zqlz_test",
            "CREATE OR REPLACE PROCEDURE zqlz_test.p(INOUT x int) LANGUAGE plpgsql \
             AS $$ BEGIN x := x * 2; END $$",
            "DROP TABLE IF EXISTS zqlz_test.c_dml",
            "DROP TABLE IF EXISTS zqlz_test.c_into",
            "CREATE TABLE zqlz_test.c_dml (id serial PRIMARY KEY, v text UNIQUE, n numeric)",
            "CREATE OR REPLACE FUNCTION zqlz_test.c_noisy() RETURNS int LANGUAGE plpgsql \
             AS $$ BEGIN RAISE NOTICE 'from fn'; RETURN 1; END $$",
        ] {
            connection.execute(sql, &[]).await.expect(sql);
        }

        // The same scenarios run against the connection and against a transaction.
        macro_rules! scenarios {
            ($t:expr, $tag:expr) => {{
                let t = &$t;
                let tag = $tag;
                let s = |text: &str| Value::String(text.to_string());

                // Write verbs with RETURNING return rows through execute() and query().
                let r = t
                    .execute(&format!("INSERT INTO zqlz_test.c_dml (v, n) VALUES ('a{tag}', 1.5), ('b{tag}', 2) RETURNING id, v, n"), &[])
                    .await
                    .expect("insert returning");
                assert!(r.is_query, "insert returning must be a result set");
                let rows = r.result.expect("rows").rows;
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0].values[1], s(&format!("a{tag}")));
                assert_eq!(rows[0].values[2], Value::Decimal("1.5".to_string()));

                let q = t
                    .query(&format!("UPDATE zqlz_test.c_dml SET n = n + 1 WHERE v LIKE '%{tag}' RETURNING v, n"), &[])
                    .await
                    .expect("update returning");
                assert_eq!(q.rows.len(), 2);
                let r = t
                    .execute(&format!("UPDATE zqlz_test.c_dml SET n = n + 1 WHERE v LIKE '%{tag}' RETURNING v"), &[])
                    .await
                    .expect("update returning via execute");
                assert_eq!(r.result.expect("rows").rows.len(), 2);

                let r = t
                    .execute(&format!("INSERT INTO zqlz_test.c_dml (v, n) VALUES ('a{tag}', 9) ON CONFLICT (v) DO UPDATE SET n = EXCLUDED.n RETURNING v"), &[])
                    .await
                    .expect("upsert returning");
                assert_eq!(r.result.expect("rows").rows[0].values[0], s(&format!("a{tag}")));

                let r = t
                    .execute(&format!("WITH ins AS (INSERT INTO zqlz_test.c_dml (v) VALUES ('c{tag}') RETURNING id, v) SELECT v FROM ins"), &[])
                    .await
                    .expect("data-modifying CTE");
                assert_eq!(r.result.expect("rows").rows[0].values[0], s(&format!("c{tag}")));

                let r = t
                    .execute(&format!("MERGE INTO zqlz_test.c_dml d USING (VALUES ('m{tag}')) src(v) ON d.v = src.v WHEN NOT MATCHED THEN INSERT (v) VALUES (src.v) RETURNING d.v"), &[])
                    .await
                    .expect("merge returning");
                assert_eq!(r.result.expect("rows").rows[0].values[0], s(&format!("m{tag}")));

                let r = t
                    .execute(&format!("DELETE FROM zqlz_test.c_dml WHERE v = 'c{tag}' RETURNING id"), &[])
                    .await
                    .expect("delete returning");
                assert_eq!(r.result.expect("rows").rows.len(), 1);

                // Without RETURNING only the affected row count comes back.
                let r = t
                    .execute(&format!("INSERT INTO zqlz_test.c_dml (v) VALUES ('p{tag}')"), &[])
                    .await
                    .expect("plain insert");
                assert!(!r.is_query && r.result.is_none());
                assert_eq!(r.affected_rows, 1);
                let q = t
                    .query(&format!("DELETE FROM zqlz_test.c_dml WHERE v = 'p{tag}'"), &[])
                    .await
                    .expect("plain delete through query");
                assert!(q.columns.is_empty());
                assert_eq!(q.affected_rows, 1);

                // CALL with an INOUT argument returns its row.
                let r = t.execute("CALL zqlz_test.p(21)", &[]).await.expect("call");
                assert_eq!(r.result.expect("call row").rows[0].values[0], Value::Int32(42));
                let q = t.query("CALL zqlz_test.p(21)", &[]).await.expect("call query");
                assert_eq!(q.rows[0].values[0], Value::Int32(42));

                // PREPARE / EXECUTE / DEALLOCATE.
                let prepare = t
                    .execute(&format!("PREPARE q_{tag}(int) AS SELECT $1 + 1 AS r"), &[])
                    .await
                    .expect("prepare");
                assert!(!prepare.is_query);
                let r = t.execute(&format!("EXECUTE q_{tag}(41)"), &[]).await.expect("execute");
                assert_eq!(r.result.expect("execute row").rows[0].values[0], Value::Int32(42));
                t.execute(&format!("DEALLOCATE q_{tag}"), &[]).await.expect("deallocate");
                t.execute(&format!("PREPARE qi_{tag}(text) AS INSERT INTO zqlz_test.c_dml (v) VALUES ($1) RETURNING id"), &[])
                    .await
                    .expect("prepare insert");
                let r = t.execute(&format!("EXECUTE qi_{tag}('e{tag}')"), &[]).await.expect("execute insert");
                assert_eq!(r.result.expect("execute insert row").rows.len(), 1);
                t.execute(&format!("DEALLOCATE qi_{tag}"), &[]).await.expect("deallocate");

                // Other row-returning commands.
                for sql in ["SHOW search_path", "TABLE zqlz_test.c_dml", "VALUES (1), (2)", "EXPLAIN SELECT 1"] {
                    let r = t.execute(sql, &[]).await.expect(sql);
                    assert!(r.is_query && !r.result.expect(sql).rows.is_empty(), "{sql}");
                }

                // SELECT ... INTO has no result set, just a row count.
                let r = t
                    .execute("SELECT * INTO zqlz_test.c_into FROM zqlz_test.c_dml", &[])
                    .await
                    .expect("select into");
                assert!(!r.is_query && r.affected_rows > 0);
                t.execute("DROP TABLE zqlz_test.c_into", &[]).await.expect("drop select-into table");

                // LISTEN / DO produce no rows.
                for sql in ["LISTEN zqlz_dispatch_test", "UNLISTEN zqlz_dispatch_test", "DO $$ BEGIN NULL; END $$"] {
                    assert!(!t.execute(sql, &[]).await.expect(sql).is_query, "{sql}");
                }

                // RAISE NOTICE / WARNING / INFO are captured per statement.
                let r = t
                    .execute("DO $$ BEGIN RAISE NOTICE 'hello %', 1; RAISE WARNING 'careful'; RAISE INFO 'fyi' USING DETAIL = 'det', HINT = 'hnt'; END $$", &[])
                    .await
                    .expect("do raise");
                assert!(!r.is_query);
                assert_eq!(
                    r.result.expect("notices").warnings,
                    vec![
                        "NOTICE: hello 1".to_string(),
                        "WARNING: careful".to_string(),
                        "INFO: fyi\nDETAIL: det\nHINT: hnt".to_string(),
                    ]
                );
                let q = t.query("SELECT zqlz_test.c_noisy()", &[]).await.expect("noisy function");
                assert_eq!(q.warnings, vec!["NOTICE: from fn".to_string()]);
                let q = t.query("SELECT 1", &[]).await.expect("quiet");
                assert!(q.warnings.is_empty(), "notices must not leak into later statements");

                // COPY ... TO STDOUT returns text lines; COPY FROM STDIN is refused kindly.
                let q = t
                    .query("COPY (SELECT g AS a, 'x' AS b FROM generate_series(1, 3) g) TO STDOUT", &[])
                    .await
                    .expect("copy out");
                assert_eq!(q.columns[0].name, "copy");
                let lines: Vec<_> = q.rows.iter().map(|row| row.values[0].clone()).collect();
                assert_eq!(lines, vec![s("1\tx"), s("2\tx"), s("3\tx")]);
                let r = t
                    .execute("COPY (SELECT 1, 'a,b') TO STDOUT WITH (FORMAT csv)", &[])
                    .await
                    .expect("copy out csv via execute");
                assert!(r.is_query);
                assert_eq!(r.result.expect("rows").rows[0].values[0], s("1,\"a,b\""));
                let error = t
                    .execute("COPY zqlz_test.c_dml FROM STDIN", &[])
                    .await
                    .expect_err("copy from stdin");
                assert!(error.to_string().contains("Import wizard"), "{error}");
                let q = t
                    .query("COPY (SELECT generate_series(1, 10050)) TO STDOUT", &[])
                    .await
                    .expect("big copy out");
                assert_eq!(q.rows.len(), 10_000);
                assert!(q.warnings.iter().any(|w| w.contains("truncated")), "{:?}", q.warnings);
                let q = t.query("SELECT 1", &[]).await.expect("connection still usable after truncated copy");
                assert_eq!(q.rows.len(), 1);
            }};
        }

        scenarios!(connection, "c");

        // Cursors on the plain connection: BEGIN is session state.
        connection.execute("BEGIN", &[]).await.expect("begin");
        connection
            .execute(
                "DECLARE zqlz_c CURSOR FOR SELECT generate_series(1, 5)",
                &[],
            )
            .await
            .expect("declare");
        let fetched = connection
            .execute("FETCH 2 FROM zqlz_c", &[])
            .await
            .expect("fetch");
        assert_eq!(fetched.result.expect("fetch rows").rows.len(), 2);
        let moved = connection
            .execute("MOVE 1 FROM zqlz_c", &[])
            .await
            .expect("move");
        assert!(!moved.is_query);
        assert_eq!(moved.affected_rows, 1);
        connection.execute("ROLLBACK", &[]).await.expect("rollback");

        let transaction = connection.begin_transaction().await.expect("begin");
        scenarios!(transaction, "t");
        transaction
            .execute(
                "DECLARE zqlz_c CURSOR FOR SELECT generate_series(1, 5)",
                &[],
            )
            .await
            .expect("declare in transaction");
        let fetched = transaction
            .query("FETCH 2 FROM zqlz_c", &[])
            .await
            .expect("fetch");
        assert_eq!(fetched.rows.len(), 2);
        transaction.rollback().await.expect("rollback");

        for sql in [
            "DROP TABLE zqlz_test.c_dml",
            "DROP FUNCTION zqlz_test.c_noisy()",
        ] {
            connection.execute(sql, &[]).await.expect(sql);
        }
    }

    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn numeric_array_and_temporal_values_match_psql() {
        use zqlz_core::{Connection as _, Value};

        let connection = connect_live_test_server("zqlz-numeric-array-test").await;
        let sql = "SELECT (-0.5)::numeric, 0.0000001::numeric, (-0.000100)::numeric, \
                   1.50::numeric, 0.00::numeric(10,2), 1.000::numeric, 'NaN'::numeric, \
                   'Infinity'::numeric, '-Infinity'::numeric, \
                   12345678901234567890.0123456789::numeric, \
                   ARRAY[1.10, 2.25]::numeric[], ARRAY[1, NULL, 3], ARRAY[[1, 2], [3, 4]], \
                   ARRAY['a', NULL, 'b c'], '{}'::int[], ARRAY['infinity'::date], \
                   'infinity'::date, '-infinity'::timestamp, 'infinity'::timestamptz, \
                   '0044-03-15 BC'::date, '0044-03-15 10:00:00 BC'::timestamp";
        let decimal = |text: &str| Value::Decimal(text.to_string());
        let string = |text: &str| Value::String(text.to_string());
        let ints = |values: &[i32]| Value::Array(values.iter().map(|v| Value::Int32(*v)).collect());
        let expected = vec![
            decimal("-0.5"),
            decimal("0.0000001"),
            decimal("-0.000100"),
            decimal("1.50"),
            decimal("0.00"),
            decimal("1.000"),
            decimal("NaN"),
            decimal("Infinity"),
            decimal("-Infinity"),
            decimal("12345678901234567890.0123456789"),
            Value::Array(vec![decimal("1.10"), decimal("2.25")]),
            Value::Array(vec![Value::Int32(1), Value::Null, Value::Int32(3)]),
            Value::Array(vec![ints(&[1, 2]), ints(&[3, 4])]),
            Value::Array(vec![string("a"), Value::Null, string("b c")]),
            Value::Array(vec![]),
            Value::Array(vec![string("infinity")]),
            string("infinity"),
            string("-infinity"),
            string("infinity"),
            string("0044-03-15 BC"),
            string("0044-03-15 10:00:00 BC"),
        ];

        let result = connection.query(sql, &[]).await.expect("query values");
        assert_eq!(result.rows[0].values, expected);

        let transaction = connection.begin_transaction().await.expect("begin");
        let result = transaction
            .query(sql, &[])
            .await
            .expect("query in transaction");
        assert_eq!(result.rows[0].values, expected);
        transaction.rollback().await.expect("rollback");

        // Values the decoder shows must also be writable back through bound parameters.
        let result = connection
            .query(
                "SELECT $1::numeric, $2::numeric, $3::date, $4::timestamp, $5::date",
                &[
                    decimal("-0.000100"),
                    decimal("NaN"),
                    string("infinity"),
                    string("0044-03-15 10:00:00 BC"),
                    string("0044-03-15 BC"),
                ],
            )
            .await
            .expect("round trip through parameters");
        assert_eq!(
            result.rows[0].values,
            vec![
                decimal("-0.000100"),
                decimal("NaN"),
                string("infinity"),
                string("0044-03-15 10:00:00 BC"),
                string("0044-03-15 BC"),
            ]
        );
    }

    /// Composite, record, tsquery, multirange, snapshot, interval, range and
    /// geometric values must read exactly like the server's own text output
    /// (what psql prints), which `expr::text` gives us as the oracle.
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn composite_and_special_types_display_like_psql() {
        use zqlz_core::{Connection as _, Value};

        let connection = connect_live_test_server("zqlz-special-values-test").await;
        let expressions = [
            "(SELECT price FROM zqlz_lab.products WHERE price IS NOT NULL ORDER BY price::text LIMIT 1)",
            "ROW(1, 'a')",
            "ROW(NULL, '', 'a,b', 'c\"d', 'e\\f', 'g h', '(x)', true)",
            "ROW(ROW(1, 2), ARRAY[1, 2], ARRAY['a b', NULL])",
            "ROW(DATE '2025-01-01', TIMESTAMP '2025-01-01 10:00:00.5', 1.50::numeric, 2.5::float8, '\\xdead'::bytea, '550e8400-e29b-41d4-a716-446655440000'::uuid)",
            "ROW(NULL::int)",
            "'quick & fox'::tsquery",
            "'a | (b & c)'::tsquery",
            "'(a | b) & c'::tsquery",
            "'a <-> (b <-> c)'::tsquery",
            "'a <3> b'::tsquery",
            "'!(a & b) & c:*AB'::tsquery",
            "'it''s'::tsquery",
            "'{[1,3),[5,7)}'::int4multirange",
            "'{[1,3),[5,7)}'::int8multirange",
            "'{[1.5,3.5),[5,7)}'::nummultirange",
            "'{[2025-01-01 10:00, 2025-01-01 12:00:00.5)}'::tsmultirange",
            "'{[2025-01-01 10:00+00, 2025-01-01 12:00+00)}'::tstzmultirange",
            "'{[2025-01-01, 2025-02-01), [2025-03-01,)}'::datemultirange",
            "'{}'::int4multirange",
            "'[2025-01-01 10:00, 2025-01-01 12:00)'::tsrange",
            "'[2025-01-01 10:00:00.25+00, infinity)'::tstzrange",
            "'(,5]'::int4range",
            "'10:20:10,14,15'::txid_snapshot",
            "pg_current_snapshot()",
            "'1 year 2 mons 3 days 04:05:06.7'::interval",
            "'-3 days -00:00:01'::interval",
            "'-14 mons'::interval",
            "'1 mon -1 day +01:00:00'::interval",
            "'[(0,0),(1,1)]'::lseg",
            "'(1,1),(0,0)'::box",
            "'<(0,0),2>'::circle",
            "'((1,2),(3,4))'::path",
            "'[(1.5,2e20),(1,1)]'::path",
        ];
        let mut mismatches = Vec::new();
        for expression in expressions {
            let sql = format!("SELECT {expression} AS value, ({expression})::text AS expected");
            let result = connection
                .query(&sql, &[])
                .await
                .expect("query special value");
            let expected = match &result.rows[0].values[1] {
                Value::String(text) => text.clone(),
                other => panic!("expected text for {expression}, got {other:?}"),
            };
            // pg_current_snapshot() differs between statements, so only the shape is checked.
            if expression == "pg_current_snapshot()" {
                let Value::String(actual) = &result.rows[0].values[0] else {
                    panic!("snapshot did not decode to a string");
                };
                assert_eq!(actual.split(':').count(), 3, "snapshot shape: {actual}");
                continue;
            }
            if result.rows[0].values[0] != Value::String(expected.clone()) {
                mismatches.push(format!(
                    "{expression}: got {:?}, psql prints {expected:?}",
                    result.rows[0].values[0]
                ));
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));

        let result = connection
            .query(
                "SELECT ARRAY[ROW('a,b', 1.5)::zqlz_lab.currency_amount, NULL] AS composites, \
                        ARRAY[ROW(1, 'x')] AS records",
                &[],
            )
            .await
            .expect("query composite arrays");
        assert_eq!(
            result.rows[0].values,
            vec![
                Value::Array(vec![
                    Value::String("(\"a,b\",1.50)".to_string()),
                    Value::Null
                ]),
                Value::Array(vec![Value::String("(1,x)".to_string())]),
            ]
        );

        let transaction = connection.begin_transaction().await.expect("begin");
        let result = transaction
            .query("SELECT ROW(1, 'a') AS r, 'a & b'::tsquery AS q", &[])
            .await
            .expect("query in transaction");
        assert_eq!(
            result.rows[0].values,
            vec![
                Value::String("(1,a)".to_string()),
                Value::String("'a' & 'b'".to_string())
            ]
        );
        transaction.rollback().await.expect("rollback");
    }

    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn catalog_char_and_regclass_values_display_like_psql() {
        use zqlz_core::{Connection as _, Value};

        let connection = connect_live_test_server("zqlz-catalog-values-test").await;
        let sql = "SELECT relkind, oid::regclass AS rel, relnamespace::regnamespace AS ns \
                   FROM pg_class WHERE relname = 'pg_class'";
        let expected = vec![
            Value::String("r".to_string()),
            Value::String("pg_class".to_string()),
            Value::String("pg_catalog".to_string()),
        ];

        let result = connection.query(sql, &[]).await.expect("query catalog");
        assert_eq!(result.rows[0].values, expected);

        let transaction = connection.begin_transaction().await.expect("begin");
        let result = transaction
            .query(sql, &[])
            .await
            .expect("query in transaction");
        assert_eq!(result.rows[0].values, expected);
        transaction.rollback().await.expect("rollback");
    }

    /// `money` must read exactly like psql in every container: scalars, arrays and
    /// composite fields, on a plain connection and inside a transaction, and the
    /// displayed text must be accepted back on write.
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn money_values_display_like_psql_and_round_trip() {
        use zqlz_core::{Connection as _, Value};

        let connection = connect_live_test_server("zqlz-money-test").await;
        let amounts = "(0.00), (0.05), (-0.05), (12.34), (-1234567.89), (1234567890123.45), (-92233720368547758.08)";
        let sql = format!(
            "SELECT m, m::text AS expected, ARRAY[m, NULL, m] AS arr, \
             ROW(m, 1)::text AS rec \
             FROM (SELECT v::money AS m FROM (VALUES {amounts}) t(v)) q"
        );
        let check = |result: zqlz_core::QueryResult| {
            assert_eq!(result.rows.len(), 7);
            for row in &result.rows {
                let Value::String(shown) = &row.values[0] else {
                    panic!("money must be a string, got {:?}", row.values[0]);
                };
                assert_eq!(Value::String(shown.clone()), row.values[1], "scalar money");
                assert_eq!(
                    row.values[2],
                    Value::Array(vec![
                        Value::String(shown.clone()),
                        Value::Null,
                        Value::String(shown.clone())
                    ]),
                    "money[] elements"
                );
            }
        };
        check(connection.query(&sql, &[]).await.expect("query money"));

        let transaction = connection.begin_transaction().await.expect("begin");
        check(
            transaction
                .query(&sql, &[])
                .await
                .expect("query money in tx"),
        );
        transaction.rollback().await.expect("rollback");

        // A changed lc_monetary invalidates the cached layout.
        connection
            .execute("SET lc_monetary = 'C'", &[])
            .await
            .expect("set C");
        check(connection.query(&sql, &[]).await.expect("query money in C"));
        connection
            .execute("RESET lc_monetary", &[])
            .await
            .expect("reset");

        // Money inside a composite (and an array of them) uses the same layout.
        connection
            .execute(
                "CREATE TYPE pg_temp.zqlz_money_pair AS (m money, n int)",
                &[],
            )
            .await
            .expect("create composite");
        let composite = connection
            .query(
                "SELECT ROW((-1234.5)::money, 1)::pg_temp.zqlz_money_pair AS c, \
                 ARRAY[ROW(7.5::money, 2)::pg_temp.zqlz_money_pair] AS ca",
                &[],
            )
            .await
            .expect("query composite money");
        let rendered = format!("{:?}", composite.rows[0].values);
        assert!(rendered.contains("-$1,234.50"), "composite: {rendered}");
        assert!(rendered.contains("$7.50"), "composite array: {rendered}");

        // Edit round trip: the text shown is accepted back by the server.
        connection
            .execute(
                "CREATE TEMP TABLE zqlz_money_rt (id int primary key, m money)",
                &[],
            )
            .await
            .expect("create temp table");
        for shown in ["$1,234.56", "-$1,234,567.89", "$0.05"] {
            let literal = super::value_literal::value_to_pg_literal_for_type(
                &Value::String(shown.to_string()),
                Some("money"),
            );
            connection
                .execute(&format!("INSERT INTO zqlz_money_rt VALUES (1, {literal}) ON CONFLICT (id) DO UPDATE SET m = EXCLUDED.m"), &[])
                .await
                .expect("write displayed money");
            let back = connection
                .query("SELECT m FROM zqlz_money_rt WHERE id = 1", &[])
                .await
                .expect("read back");
            assert_eq!(back.rows[0].values[0], Value::String(shown.to_string()));
        }
    }

    /// The completions warm-up must see tables in every user schema even though the
    /// session's search_path is just `public`.
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server with the feature-lab data"]
    async fn bulk_columns_cover_every_user_schema() {
        use zqlz_core::SchemaIntrospection as _;

        let connection = connect_live_test_server("zqlz-bulk-columns-test").await;
        let introspection = &connection;

        let all = introspection
            .list_all_columns(None)
            .await
            .expect("bulk columns")
            .expect("postgres has a bulk form");
        for relation in [
            "zqlz_lab.customers",
            "zqlz_lab.orders",
            "zqlz_lab.documents",
            "zqlz_weird_names.select",
        ] {
            assert!(
                all.get(relation).is_some_and(|columns| !columns.is_empty()),
                "missing columns for {relation}; got {:?}",
                all.keys().collect::<Vec<_>>()
            );
        }
        assert!(
            all.keys()
                .all(|key| !key.starts_with("pg_catalog.")
                    && !key.starts_with("information_schema.")),
            "system schemas must stay out"
        );

        // An explicit schema keeps bare keys.
        let lab = introspection
            .list_all_columns(Some("zqlz_lab"))
            .await
            .expect("bulk columns for one schema")
            .expect("postgres has a bulk form");
        assert!(lab.contains_key("customers"));
        assert_eq!(
            lab.get("customers").map(Vec::len),
            all.get("zqlz_lab.customers").map(Vec::len)
        );

        let foreign_keys = introspection
            .list_all_foreign_keys(None)
            .await
            .expect("bulk foreign keys")
            .expect("postgres has a bulk form");
        assert!(
            foreign_keys.keys().any(|key| key.starts_with("zqlz_lab.")),
            "expected qualified foreign key owners, got {:?}",
            foreign_keys.keys().collect::<Vec<_>>()
        );
    }

    /// Connect failures must surface the server's / OS's own message, not
    /// tokio-postgres' bare "db error" / "error connecting to server".
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL server"]
    async fn connect_errors_carry_server_and_io_details() {
        use super::{PostgresConnectOptions, PostgresConnection};

        let env =
            |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.to_string());
        let options =
            |host: &str, port: u16, database: &str, password: &str| PostgresConnectOptions {
                host: host.to_string(),
                port,
                database: database.to_string(),
                user: Some(env("ZQLZ_PG_TEST_USER", "postgres")),
                password: Some(password.to_string()),
                ssl_mode: "disable".to_string(),
                ssl_ca_cert: None,
                ssl_client_cert: None,
                ssl_client_key: None,
                connect_timeout_seconds: Some(5),
                application_name: None,
                search_path: None,
                keepalive: true,
                ssh_tunnel: None,
                hostaddr: None,
            };
        let host = env("ZQLZ_PG_TEST_HOST", "localhost");
        let port: u16 = env("ZQLZ_PG_TEST_PORT", "5432").parse().expect("port");
        let password = env("ZQLZ_PG_TEST_PASSWORD", "postgres");
        let error_of = |result: zqlz_core::Result<PostgresConnection>| match result {
            Ok(_) => panic!("connect unexpectedly succeeded"),
            Err(error) => error.to_string(),
        };

        let missing_database = error_of(
            PostgresConnection::connect(options(&host, port, "zqlz_does_not_exist", &password))
                .await,
        );
        assert!(
            missing_database.contains("database \"zqlz_does_not_exist\" does not exist")
                && missing_database.contains("3D000")
                && missing_database.contains(&format!("{host}:{port}")),
            "unexpected error: {missing_database}"
        );

        let bad_password = error_of(
            PostgresConnection::connect(options(
                &host,
                port,
                &env("ZQLZ_PG_TEST_DB", "postgres"),
                "definitely-not-the-password",
            ))
            .await,
        );
        assert!(
            bad_password.contains("password authentication failed")
                && bad_password.contains("28P01"),
            "unexpected error: {bad_password}"
        );
        assert!(!bad_password.contains("definitely-not-the-password"));

        let refused = error_of(
            PostgresConnection::connect(options("127.0.0.1", 1, "postgres", &password)).await,
        );
        assert!(
            refused.contains("127.0.0.1:1") && refused.to_lowercase().contains("refused"),
            "unexpected error: {refused}"
        );
    }
}
