//! Talks to the server over its HTTP interface.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tokio::sync::Notify;
use uuid::Uuid;
use zqlz_core::{ColumnMeta, QueryCancelHandle, QueryResult, Result, Row, Value, ZqlzError};
use zqlz_ssh_tunnel::ForwardErrorRecord;

use crate::types;

/// Column names and types first, then one array per row.
const RESULT_FORMAT: &str = "JSONCompactEachRowWithNamesAndTypes";

/// Numbers unquoted, because quoting is what tells a string from a number in a `Dynamic`
/// value.
const RESULT_SETTINGS: &[(&str, &str)] = &[
    ("output_format_json_quote_64bit_integers", "0"),
    ("output_format_json_quote_64bit_floats", "0"),
    ("output_format_json_quote_decimals", "0"),
    ("output_format_json_quote_denormals", "1"),
    ("output_format_json_named_tuples_as_objects", "0"),
    ("output_format_json_escape_forward_slashes", "0"),
];

/// Maps as pairs, because an object turns every key into a string. Version 24.8 cannot.
pub(crate) const MAPS_AS_PAIRS: &str = "output_format_json_map_as_array_of_tuples";

const SESSION_IS_LOCKED: u32 = 373;
const NOTHING_TO_KILL: u32 = 785;
const SESSION_LOCK_WAIT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Default)]
pub(crate) enum Credentials {
    #[default]
    None,
    Password {
        user: String,
        password: String,
    },
    AccessToken(String),
    /// The user is named by the client certificate of the TLS connection.
    Certificate {
        user: String,
    },
}

impl Credentials {
    pub(crate) fn headers(&self) -> Result<Vec<(HeaderName, HeaderValue)>> {
        let value = |text: &str| {
            let mut value = HeaderValue::from_bytes(text.as_bytes()).map_err(|_| {
                ZqlzError::Configuration(
                    "The username, password or access token holds a line break".to_string(),
                )
            })?;
            value.set_sensitive(true);
            Ok::<_, ZqlzError>(value)
        };
        let user = HeaderName::from_static("x-clickhouse-user");
        Ok(match self {
            Self::None => Vec::new(),
            Self::Password {
                user: name,
                password,
            } => vec![
                (user, value(name)?),
                (
                    HeaderName::from_static("x-clickhouse-key"),
                    value(password)?,
                ),
            ],
            Self::AccessToken(token) => vec![(
                reqwest::header::AUTHORIZATION,
                value(&format!("Bearer {token}"))?,
            )],
            Self::Certificate { user: name } => vec![
                (user, value(name)?),
                (
                    HeaderName::from_static("x-clickhouse-ssl-certificate-auth"),
                    HeaderValue::from_static("on"),
                ),
            ],
        })
    }
}

/// How requests are sent, the same for every one of a connection.
#[derive(Debug, Clone)]
pub(crate) struct Client {
    pub(crate) http: reqwest::Client,
    pub(crate) url: url::Url,
    pub(crate) headers: HeaderMap,
    /// Settings the user gave for the connection.
    pub(crate) settings: Vec<(String, String)>,
    pub(crate) roles: Vec<String>,
    /// Users with `readonly = 1` get an error for any request that carries a setting.
    pub(crate) sends_settings: bool,
    pub(crate) maps_as_pairs: bool,
    pub(crate) tunnel_errors: Option<ForwardErrorRecord>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Request {
    pub(crate) sql: String,
    pub(crate) database: Option<String>,
    pub(crate) session: Option<SessionId>,
    pub(crate) query_id: Option<String>,
    /// Has the server finish before it answers, so that the answer has the final counts.
    pub(crate) wait_for_end: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionId {
    pub(crate) id: String,
    pub(crate) timeout_seconds: u32,
}

#[derive(Debug, Default)]
pub(crate) struct Response {
    pub(crate) columns: Vec<ColumnMeta>,
    pub(crate) rows: Vec<Vec<Value>>,
    pub(crate) written_rows: u64,
}

impl Response {
    pub(crate) fn into_query_result(self, elapsed: Duration) -> QueryResult {
        let names: Vec<String> = self
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        QueryResult {
            id: Uuid::new_v4(),
            rows: self
                .rows
                .into_iter()
                .map(|values| Row::new(names.clone(), values))
                .collect(),
            columns: self.columns,
            total_rows: None,
            is_estimated_total: false,
            affected_rows: self.written_rows,
            execution_time_ms: elapsed.as_millis() as u64,
            warnings: Vec::new(),
        }
    }
}

impl Client {
    pub(crate) async fn send(&self, request: &Request) -> Result<Response> {
        let started = Instant::now();
        let mut pause = Duration::from_millis(50);
        loop {
            match self.send_once(request).await {
                // The server lets go of a session a moment after a cancelled query in it ends.
                Err(error)
                    if request.session.is_some()
                        && error_code(&error.to_string()) == Some(SESSION_IS_LOCKED)
                        && started.elapsed() < SESSION_LOCK_WAIT =>
                {
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_secs(1));
                }
                outcome => return outcome,
            }
        }
    }

    async fn send_once(&self, request: &Request) -> Result<Response> {
        let mut url = self.url.clone();
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("default_format", RESULT_FORMAT);
            if let Some(database) = request.database.as_deref().filter(|name| !name.is_empty()) {
                query.append_pair("database", database);
            }
            if let Some(query_id) = &request.query_id {
                query.append_pair("query_id", query_id);
            }
            if let Some(session) = &request.session {
                query.append_pair("session_id", &session.id);
                query.append_pair("session_timeout", &session.timeout_seconds.to_string());
            }
            for role in &self.roles {
                query.append_pair("role", role);
            }
            if request.wait_for_end {
                query.append_pair("wait_end_of_query", "1");
            }
            if self.sends_settings {
                for (name, value) in RESULT_SETTINGS {
                    query.append_pair(name, value);
                }
                if self.maps_as_pairs {
                    query.append_pair(MAPS_AS_PAIRS, "1");
                }
                for (name, value) in &self.settings {
                    query.append_pair(name, value);
                }
            }
        }
        let response = self
            .http
            .post(url)
            .headers(self.headers.clone())
            .body(request.sql.clone())
            .send()
            .await
            .map_err(|error| self.transport_error(error))?;

        let status = response.status();
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string)
        };
        let format = header("x-clickhouse-format");
        let exception_tag = header("x-clickhouse-exception-tag");
        let has_exception_code = header("x-clickhouse-exception-code").is_some();
        let written_rows = header("x-clickhouse-summary")
            .and_then(|summary| serde_json::from_str::<serde_json::Value>(&summary).ok())
            .and_then(|summary| {
                let rows = summary.get("written_rows")?;
                rows.as_u64().or_else(|| rows.as_str()?.parse().ok())
            })
            .unwrap_or(0);

        let body = response
            .bytes()
            .await
            .map_err(|error| self.transport_error(error))?;
        if !status.is_success() || has_exception_code {
            let body = String::from_utf8_lossy(&body);
            return Err(server_error(status, &body, has_exception_code));
        }
        let mut parsed = match format.as_deref() {
            Some(RESULT_FORMAT) | None => parse_rows(&body, exception_tag.as_deref())?,
            Some(other) => other_format(&body, other, exception_tag.as_deref())?,
        };
        parsed.written_rows = written_rows;
        Ok(parsed)
    }

    fn transport_error(&self, error: reqwest::Error) -> ZqlzError {
        // The URL has the query's parameters, which say nothing about what went wrong.
        let error = error.without_url();
        let mut message = error.to_string();
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            let cause_text = cause.to_string();
            if !message.contains(&cause_text) {
                message.push_str(": ");
                message.push_str(&cause_text);
            }
            source = cause.source();
        }
        let error = if error.is_timeout() {
            ZqlzError::Timeout(message)
        } else {
            ZqlzError::Connection(message)
        };
        match &self.tunnel_errors {
            Some(errors) => errors.annotate(error),
            None => error,
        }
    }
}

fn server_error(status: reqwest::StatusCode, body: &str, is_from_server: bool) -> ZqlzError {
    let mut body = body.trim();
    // An error after the header of the result comes as one more row of it.
    let row = body
        .lines()
        .last()
        .and_then(|line| serde_json::from_str::<[String; 1]>(line).ok());
    if let Some([text]) = &row {
        body = text;
    }
    if let Some(message) = exception_message(body) {
        return ZqlzError::Query(message.to_string());
    }
    if is_from_server && !body.is_empty() {
        return ZqlzError::Query(body.to_string());
    }
    let detail: String = body.chars().take(300).collect();
    ZqlzError::Connection(format!(
        "The address answered with HTTP status {status}, and not as a ClickHouse server does. {detail}"
    ))
}

/// `Code: 60. DB::Exception: …`, without the server version at its end.
fn exception_message(text: &str) -> Option<&str> {
    let start = text
        .match_indices("Code: ")
        .map(|(index, _)| index)
        .find(|index| error_code(&text[*index..]).is_some())?;
    let message = text[start..].trim_end();
    Some(match message.rfind(" (version ") {
        Some(end) if message.ends_with(')') || message.ends_with("))") => &message[..end],
        _ => message,
    })
}

/// The server's number for the error, such as 60 for an unknown table.
pub(crate) fn error_code(message: &str) -> Option<u32> {
    let after = &message[message.find("Code: ")? + "Code: ".len()..];
    let end = after.find(|character: char| !character.is_ascii_digit())?;
    after[end..]
        .starts_with(". DB::")
        .then(|| after[..end].parse().ok())
        .flatten()
}

fn parse_rows(body: &[u8], exception_tag: Option<&str>) -> Result<Response> {
    let mut lines = body
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.trim_ascii().is_empty());
    let mut header = || -> Result<Option<Vec<String>>> {
        let Some(line) = lines.next() else {
            return Ok(None);
        };
        let (text, _) = types::line_text(line);
        serde_json::from_str(&text)
            .map(Some)
            .map_err(|_| broken_off(body, exception_tag))
    };
    let (Some(names), Some(column_types)) = (header()?, header()?) else {
        return Ok(Response::default());
    };
    let columns: Vec<ColumnMeta> = names
        .into_iter()
        .zip(column_types)
        .enumerate()
        .map(|(ordinal, (name, data_type))| types::column_meta(ordinal, name, data_type))
        .collect();
    let mut rows = Vec::new();
    for line in lines {
        let (text, escaped) = types::line_text(line);
        let values = serde_json::from_str::<Vec<&serde_json::value::RawValue>>(&text)
            .ok()
            .filter(|values| values.len() == columns.len())
            .ok_or_else(|| broken_off(body, exception_tag))?;
        rows.push(
            values
                .into_iter()
                .zip(&columns)
                .map(|(value, column)| types::decode(value, &column.data_type, escaped))
                .collect(),
        );
    }
    Ok(Response {
        columns,
        rows,
        written_rows: 0,
    })
}

/// The status is sent before the rows, so an error that comes after them is written into the
/// body.
fn broken_off(body: &[u8], exception_tag: Option<&str>) -> ZqlzError {
    ZqlzError::Query(
        late_exception(body, exception_tag)
            .unwrap_or_else(|| "The server's answer broke off before the last row".to_string()),
    )
}

fn late_exception(body: &[u8], exception_tag: Option<&str>) -> Option<String> {
    let tail = &body[body.len().saturating_sub(64 * 1024)..];
    let tail = String::from_utf8_lossy(tail);
    if let Some(tag) = exception_tag
        && let Some(start) = tail.rfind(&format!("__exception__\r\n{tag}"))
    {
        return exception_message(tail[start..].lines().nth(2)?).map(ToString::to_string);
    }
    let last_line = tail.trim_end().rfind("\nCode: ").unwrap_or(0);
    exception_message(&tail[last_line..])
        .filter(|message| message.contains("DB::Exception"))
        .map(ToString::to_string)
}

/// The statement chose its own format with `FORMAT …`, so its text is the result.
fn other_format(body: &[u8], format: &str, exception_tag: Option<&str>) -> Result<Response> {
    if exception_tag.is_some_and(|tag| {
        String::from_utf8_lossy(&body[body.len().saturating_sub(64 * 1024)..])
            .contains(&format!("__exception__\r\n{tag}"))
    }) {
        return Err(broken_off(body, exception_tag));
    }
    let column = types::column_meta(0, format.to_string(), "String".to_string());
    let rows = match std::str::from_utf8(body) {
        Ok(text) => text
            .lines()
            .map(|line| vec![Value::String(line.to_string())])
            .collect(),
        Err(_) => vec![vec![Value::Bytes(body.to_vec())]],
    };
    Ok(Response {
        columns: vec![column],
        rows,
        written_rows: 0,
    })
}

/// The app polls drivers on its own executor, and the HTTP client needs Tokio's.
pub(crate) fn runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RUNTIME: OnceLock<std::result::Result<tokio::runtime::Runtime, String>> =
        OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .thread_name("zqlz-clickhouse-runtime")
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| ZqlzError::Driver(format!("Could not start the network threads: {error}")))
}

/// Requests in progress, which Cancel stops on the server and here.
#[derive(Default)]
pub(crate) struct Running {
    queries: Mutex<Vec<(String, Arc<Notify>)>>,
    presses: AtomicU64,
}

impl Running {
    fn queries(&self) -> std::sync::MutexGuard<'_, Vec<(String, Arc<Notify>)>> {
        self.queries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `request` on the network threads until it ends, Cancel is pressed or the caller
    /// stops waiting for it.
    pub(crate) async fn run<F, T>(
        self: &Arc<Self>,
        client: &Client,
        query_id: String,
        request: F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let cancelled = Arc::new(Notify::new());
        self.queries().push((query_id.clone(), cancelled.clone()));
        let mut registration = Registration {
            running: self.clone(),
            client: client.clone(),
            query_id,
            finished: false,
            task: None,
        };
        let task = runtime()?.spawn(request);
        registration.task = Some(task.abort_handle());
        let outcome = tokio::select! {
            outcome = task => {
                registration.finished = true;
                outcome.map_err(|error| {
                    ZqlzError::Driver(format!("The request stopped unexpectedly: {error}"))
                })?
            }
            () = cancelled.notified() => Err(ZqlzError::Cancelled),
        };
        outcome
    }
}

struct Registration {
    running: Arc<Running>,
    client: Client,
    query_id: String,
    finished: bool,
    task: Option<tokio::task::AbortHandle>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.running
            .queries()
            .retain(|(query_id, _)| *query_id != self.query_id);
        if self.finished {
            return;
        }
        if let Some(task) = &self.task {
            task.abort();
        }
        kill_query(&self.client, &self.query_id);
    }
}

fn kill_query(client: &Client, query_id: &str) {
    let client = client.clone();
    let request = Request {
        sql: format!(
            "KILL QUERY WHERE query_id = {} ASYNC",
            crate::sql::quote_string(query_id)
        ),
        ..Default::default()
    };
    let Ok(runtime) = runtime() else {
        return;
    };
    runtime.spawn(async move {
        if let Err(error) = client.send(&request).await
            && error_code(&error.to_string()) != Some(NOTHING_TO_KILL)
        {
            tracing::warn!(%error, "could not stop a cancelled ClickHouse query on the server");
        }
    });
}

impl QueryCancelHandle for Running {
    fn cancel(&self) {
        self.presses.fetch_add(1, Ordering::SeqCst);
        for (_, cancelled) in self.queries().iter() {
            // Kept for a query that has not started to wait for it yet.
            cancelled.notify_one();
        }
    }

    fn presses(&self) -> u64 {
        self.presses.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_read_with_their_types() {
        let body = b"[\"a\", \"b\"]\n[\"UInt8\", \"Nullable(String)\"]\n[1, null]\n[2, \"x\"]\n";
        let response = parse_rows(body, None).unwrap();
        assert_eq!(response.columns[1].data_type, "Nullable(String)");
        assert_eq!(
            response.rows[1],
            vec![Value::Int16(2), Value::String("x".into())]
        );
        assert!(parse_rows(b"", None).unwrap().columns.is_empty());
    }

    #[test]
    fn an_exception_after_some_rows_is_an_error() {
        let head = "[\"a\"]\n[\"UInt8\"]\n[1]\n";
        let message = "Code: 395. DB::Exception: boom: While executing. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)";
        let tagged = format!(
            "{head}\r\n__exception__\r\nabc\r\n{message} (version 27.1 (official build))\n120 abc\r\n__exception__\r\n"
        );
        let older = format!("{head}{message} (version 24.8.14.39 (official build))\n");
        for (body, tag) in [(tagged, Some("abc")), (older, None)] {
            let error = parse_rows(body.as_bytes(), tag).unwrap_err().to_string();
            assert_eq!(error, format!("Query error: {message}"));
        }
    }

    #[test]
    fn a_result_that_was_cut_off_is_an_error() {
        let error = parse_rows(b"[\"a\"]\n[\"UInt8\"]\n[1]\n[2", None).unwrap_err();
        assert!(error.to_string().contains("broke off"), "{error}");
    }

    #[test]
    fn error_codes_are_only_read_from_server_errors() {
        assert_eq!(
            error_code("Query error: Code: 60. DB::Exception: x"),
            Some(60)
        );
        assert_eq!(error_code("Code: abc"), None);
        assert_eq!(error_code("Code: 12"), None);
    }

    #[test]
    fn an_error_can_be_a_row_of_the_result() {
        let error = server_error(
            reqwest::StatusCode::NOT_FOUND,
            "[]\n[]\n[\"Code: 47. DB::Exception: Unknown `x`. (UNKNOWN_IDENTIFIER) (version 25.8.1.1 (official build))\"]",
            true,
        );
        assert_eq!(
            error.to_string(),
            "Query error: Code: 47. DB::Exception: Unknown `x`. (UNKNOWN_IDENTIFIER)"
        );
    }

    #[test]
    fn a_page_that_is_not_from_clickhouse_is_named_as_such() {
        let error = server_error(reqwest::StatusCode::NOT_FOUND, "<html>", false).to_string();
        assert!(error.contains("404"), "{error}");
    }
}
