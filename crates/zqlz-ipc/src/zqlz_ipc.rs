//! IPC protocol shared by the `zqlz` CLI and the ZQLZ app
//!
//! Sends JSON-encoded `Request` messages to a running ZQLZ GUI instance and
//! deserializes the `Response`.  A length-prefixed framing protocol is used:
//! each message is preceded by a 4-byte big-endian `u32` payload length.

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::path::Path;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[cfg(unix)]
use tokio::net::UnixStream;
#[cfg(windows)]
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient};
#[cfg(windows)]
use tokio::time::{Duration, sleep};
use uuid::Uuid;
use zqlz_core::{AgentAccess, Environment, hidden_message, read_only_message};

use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Serializable result types used by both IPC and output formatting
// ---------------------------------------------------------------------------

/// A single column in a query result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMeta {
    pub name: String,
    pub data_type: String,
}

/// A single row in a query result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    /// Display text per cell. Servers that send `cells` get it rewritten from
    /// them by [`Row::normalize`]; older servers only send this.
    pub values: Vec<String>,
    /// Typed cells; SQL NULL is `null`. Absent from older servers.
    #[serde(default)]
    pub cells: Vec<serde_json::Value>,
}

impl Row {
    /// Rebuild `values` from the typed `cells` so every output format renders
    /// NULL as `NULL` and structured cells (arrays, JSON) as compact JSON.
    pub fn normalize(&mut self) {
        if self.cells.is_empty() {
            return;
        }
        self.values = self.cells.iter().map(cell_text).collect();
    }
}

/// Text for one typed cell: `NULL`, a string as-is, anything else as compact JSON.
pub fn cell_text(cell: &serde_json::Value) -> String {
    match cell {
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Result of a single SQL statement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementResult {
    pub sql: String,
    pub duration_ms: u64,
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Row>,
    pub affected_rows: u64,
    pub error: Option<String>,
    /// Server notices (`RAISE NOTICE`, ...). Absent from older servers.
    #[serde(default)]
    pub warnings: Vec<String>,
    /// Not run because an earlier statement failed. Absent from older servers.
    #[serde(default)]
    pub skipped: bool,
}

/// Result of executing one or more SQL statements.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryExecution {
    pub sql: String,
    pub duration_ms: u64,
    pub statements: Vec<StatementResult>,
}

/// A single query history entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub id: Uuid,
    pub sql: String,
    pub connection_id: Option<Uuid>,
    pub executed_at: chrono::DateTime<chrono::Utc>,
    pub duration_ms: u64,
    pub row_count: Option<u64>,
    pub success: bool,
    pub error: Option<String>,
    /// The agent or CLI that ran it; absent for the user's own queries.
    #[serde(default)]
    pub source: Option<String>,
}

/// Column description for schema browsing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub default_value: Option<String>,
    pub is_primary_key: bool,
}

/// One table or view in a listing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelationEntry {
    pub name: String,
    /// `table`, `view` or `materialized view`.
    pub kind: String,
}

/// View description for schema browsing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViewSummary {
    pub name: String,
    pub schema: Option<String>,
    pub is_materialized: bool,
}

/// Index description for schema browsing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexSummary {
    pub name: String,
    pub columns: Vec<String>,
    pub is_unique: bool,
    pub is_primary: bool,
    pub index_type: String,
}

/// Function or procedure description for schema browsing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionSummary {
    pub name: String,
    pub schema: Option<String>,
    pub language: String,
    pub return_type: String,
}

/// A saved database connection configuration.
///
/// Serializable without GPUI widget baggage. The on-disk schema matches
/// `zqlz_connection::SavedConnection`, so the CLI and the app read and write
/// the same SQLite rows.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedConnection {
    pub id: Uuid,
    pub name: String,
    pub driver: String,
    pub params: HashMap<String, String>,
    pub folder: Option<String>,
    pub color: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub modified_at: chrono::DateTime<chrono::Utc>,
    pub last_connected: Option<chrono::DateTime<chrono::Utc>>,
}

impl SavedConnection {
    pub fn new(name: String, driver: String) -> Self {
        let now = chrono::Utc::now();
        Self {
            id: Uuid::new_v4(),
            name,
            driver,
            params: HashMap::new(),
            folder: None,
            color: None,
            created_at: now,
            modified_at: now,
            last_connected: None,
        }
    }

    pub fn with_param(mut self, key: &str, value: &str) -> Self {
        self.params.insert(key.to_string(), value.to_string());
        self
    }

    pub fn environment(&self) -> Environment {
        Environment::from_params(&self.params)
    }

    pub fn set_environment(&mut self, environment: Environment) {
        environment.write_to_params(&mut self.params);
    }
}

/// Saved connection description (mirrors `SavedConnection`
/// but serializable without GPUI widget baggage).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionSummary {
    pub id: Uuid,
    pub name: String,
    pub driver: String,
    pub host: Option<String>,
    pub port: Option<String>,
    pub database: Option<String>,
    /// The database file of a file-based connection.
    #[serde(default)]
    pub path: Option<String>,
    pub username: Option<String>,
    pub folder: Option<String>,
    pub color: Option<String>,
    #[serde(default)]
    pub environment: Environment,
    /// Agent Access is Off: everything but the id and name is left out.
    #[serde(default)]
    pub hidden_from_agents: bool,
}

impl ConnectionSummary {
    /// What agents see of a connection hidden from them.
    pub fn hidden_from_agents(conn: &SavedConnection) -> Self {
        Self {
            id: conn.id,
            name: conn.name.clone(),
            driver: String::new(),
            host: None,
            port: None,
            database: None,
            path: None,
            username: None,
            folder: None,
            color: None,
            environment: Environment::default(),
            hidden_from_agents: true,
        }
    }

    pub fn from_saved(conn: &SavedConnection) -> Self {
        Self {
            id: conn.id,
            name: conn.name.clone(),
            driver: conn.driver.clone(),
            host: conn.params.get("host").cloned(),
            port: conn.params.get("port").cloned(),
            database: conn.params.get("database").cloned(),
            path: conn.params.get("path").cloned(),
            username: conn.params.get("username").cloned(),
            folder: conn.folder.clone(),
            color: conn.color.clone(),
            environment: conn.environment(),
            hidden_from_agents: false,
        }
    }
}

/// Why a change to a saved connection arriving through the CLI or the app's socket is refused.
/// Those requests come from agents, so they follow the connection's Agent Access: a connection
/// hidden from agents or read-only for them takes only renames and folder or colour changes, and
/// is never removed. Repointing a connection (driver, host, port, database, user, file, other
/// parameters) must not carry its saved secrets (`secret_keys`) to the new target. `after` is
/// `None` for a removal.
pub fn connection_change_refusal(
    before: &SavedConnection,
    after: Option<&SavedConnection>,
    access: AgentAccess,
    secret_keys: &[String],
) -> Option<String> {
    let protected = match access {
        AgentAccess::Off => Some(hidden_message(&before.name)),
        AgentAccess::ReadOnly => Some(read_only_message(&before.name)),
        AgentAccess::Ask | AgentAccess::Auto => None,
    };
    let Some(after) = after else {
        return protected;
    };
    if before.driver == after.driver && before.params == after.params {
        return None;
    }
    if protected.is_some() {
        return protected;
    }
    let retargets = before.driver != after.driver
        || before
            .params
            .keys()
            .chain(after.params.keys())
            .filter(|key| !secret_keys.contains(key) && key.as_str() != Environment::PARAM_KEY)
            .any(|key| before.params.get(key) != after.params.get(key));
    let carries_secret = secret_keys.iter().any(|key| {
        before
            .params
            .get(key)
            .is_some_and(|value| !value.is_empty())
            && before.params.get(key) == after.params.get(key)
    });
    (retargets && carries_secret).then(|| {
        format!(
            "Changing where '{}' connects would send its saved password there. Pass its password \
             with --password (a new one, since ZQLZ cannot tell a re-entered password from the \
             saved one), or ask the user to edit the connection in ZQLZ.",
            before.name
        )
    })
}

/// Rolls back a transaction that SQL left open on a session opened for that call alone
/// ([`zqlz_core::AgentSession::Own`]), just before the session is closed, and returns what to
/// tell the caller. Closing would roll it back too, but silently, and the agent would believe
/// its writes were kept. `None` when nothing was open or the driver cannot tell (closing still
/// ends it).
pub async fn roll_back_left_open(connection: &dyn zqlz_core::Connection) -> Option<String> {
    const ROLLED_BACK: &str = "This SQL left a transaction open. ZQLZ rolled it back when the \
        call ended, so its changes were not kept; end it with COMMIT in the same call.";
    let open = match connection.driver_name() {
        // `SAVEPOINT` fails outside a transaction block (25P01) and in a failed one (25P02).
        "postgresql" if connection.transaction_open().await == Some(false) => false,
        "postgresql" => match connection.execute("SAVEPOINT zqlz_left_open", &[]).await {
            Ok(_) => true,
            Err(error) => error.to_string().contains("25P02"),
        },
        "mysql" => zqlz_core::mysql_in_transaction(connection).await == Some(true),
        // `ROLLBACK` is its own probe there: it fails when no transaction is active.
        "sqlite" => {
            return connection
                .execute("ROLLBACK", &[])
                .await
                .ok()
                .map(|_| ROLLED_BACK.to_string());
        }
        _ => false,
    };
    if !open {
        return None;
    }
    Some(match connection.execute("ROLLBACK", &[]).await {
        Ok(_) => ROLLED_BACK.to_string(),
        Err(error) => format!(
            "This SQL left a transaction open and rolling it back failed ({error}). ZQLZ closed \
             the session, which ends it without keeping its changes."
        ),
    })
}

// ---------------------------------------------------------------------------
// IPC protocol
// ---------------------------------------------------------------------------

/// Requests the CLI sends to the GUI server.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum Request {
    ListConnections,
    SaveConnection(SavedConnection),
    DeleteConnection(Uuid),
    TestConnection(String),
    ExecuteQuery {
        connection: String,
        database: Option<String>,
        sql: String,
        /// Keep running after a failed statement. Omitted (stop at the first
        /// error) unless set, so older servers see the request they know.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        continue_on_error: Option<bool>,
    },
    ListDatabases(String),
    ListTables {
        connection: String,
        database: Option<String>,
        /// Also list views, with their kind. Only sent when asked, so older
        /// servers see the request they know (and answer with tables only).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        include_views: bool,
    },
    ListColumns {
        connection: String,
        database: Option<String>,
        table: String,
    },
    QueryHistory {
        connection: Option<String>,
        limit: usize,
        search: Option<String>,
    },
    QueryHistoryEntry {
        id: Uuid,
    },
    OpenTargets {
        targets: Vec<String>,
    },
    AgentCall {
        name: String,
        arguments: serde_json::Value,
        /// MCP client that made the call. Omitted when unknown, so older
        /// servers see the request they know.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client: Option<String>,
        /// Random id the `zqlz mcp` process makes at start. Two sessions of one client share
        /// a name; this tells them apart.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<Uuid>,
    },
    /// Definitions of the agent tools the running app offers beyond the free
    /// set. An app too old to know this request drops the connection.
    AgentTools,
    /// Synthetic UI input for automated checks; debug builds with `ZQLZ_DEV_INPUT=1` only.
    DevInput(serde_json::Value),
}

/// Responses the GUI server sends back.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum Response {
    Ok,
    Error(String),
    Connections(Vec<ConnectionSummary>),
    QueryResult(QueryExecution),
    StringList(Vec<String>),
    /// Tables and views with their kind; the answer to `include_views`.
    Relations(Vec<RelationEntry>),
    Columns(Vec<ColumnInfo>),
    History(Vec<HistoryEntry>),
    HistoryEntry(HistoryEntry),
    Json(serde_json::Value),
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// Largest frame either side accepts.
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

pub async fn read_request<S>(stream: &mut S) -> Result<Request>
where
    S: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .context("reading IPC request length")?;
    let len = u32::from_be_bytes(len_buf) as usize;

    if len > MAX_FRAME_BYTES {
        bail!("IPC request too large ({} bytes)", len);
    }

    let mut payload = vec![0u8; len];
    stream
        .read_exact(&mut payload)
        .await
        .context("reading IPC request payload")?;

    serde_json::from_slice(&payload).context("deserializing IPC request")
}

pub async fn write_request<S>(stream: &mut S, request: &Request) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let payload = serde_json::to_vec(request).context("serializing IPC request")?;
    let len = payload.len() as u32;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .context("writing IPC request length")?;
    stream
        .write_all(&payload)
        .await
        .context("writing IPC request payload")?;
    Ok(())
}

pub async fn write_response<S>(stream: &mut S, response: &Response) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let payload = serde_json::to_vec(response).context("serializing IPC response")?;
    let len = payload.len() as u32;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .context("writing IPC response length")?;
    stream
        .write_all(&payload)
        .await
        .context("writing IPC response payload")?;
    Ok(())
}

pub async fn read_response<S>(stream: &mut S) -> Result<Response>
where
    S: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .context("reading IPC response length")?;
    let len = u32::from_be_bytes(len_buf) as usize;

    if len > MAX_FRAME_BYTES {
        bail!("IPC response too large ({} bytes)", len);
    }

    let mut payload = vec![0u8; len];
    stream
        .read_exact(&mut payload)
        .await
        .context("reading IPC response payload")?;

    serde_json::from_slice(&payload).context("deserializing IPC response")
}

/// Send a single request to the running GUI server and return the response.
pub async fn send_request(socket_path: &Path, request: Request) -> Result<Response> {
    #[cfg(unix)]
    let mut stream = UnixStream::connect(socket_path)
        .await
        .with_context(|| format!("connecting to IPC socket at {}", socket_path.display()))?;

    #[cfg(windows)]
    let mut stream = connect_windows_named_pipe(socket_path)
        .await
        .with_context(|| format!("connecting to IPC named pipe at {}", socket_path.display()))?;

    write_request(&mut stream, &request).await?;
    let mut response = read_response(&mut stream).await?;

    if let Response::QueryResult(execution) = &mut response {
        for row in execution
            .statements
            .iter_mut()
            .flat_map(|s| s.rows.iter_mut())
        {
            row.normalize();
        }
    }

    Ok(response)
}

/// Whether `error` means no GUI is listening: the socket or pipe does not
/// exist or refuses connections. The request was never delivered.
pub fn is_not_running(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.downcast_ref::<std::io::Error>().is_some_and(|error| {
            matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            )
        })
    })
}

#[cfg(windows)]
async fn connect_windows_named_pipe(socket_path: &Path) -> Result<NamedPipeClient> {
    const PIPE_BUSY: i32 = 231;

    for _ in 0..20 {
        match ClientOptions::new().open(socket_path) {
            Ok(client) => return Ok(client),
            Err(error) if error.raw_os_error() == Some(PIPE_BUSY) => {
                sleep(Duration::from_millis(25)).await;
            }
            Err(error) => return Err(error.into()),
        }
    }

    Err(anyhow::anyhow!(
        "timed out waiting for named pipe server availability"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environment_survives_the_wire_and_defaults_to_local() {
        let mut saved = SavedConnection::new("db".into(), "postgres".into());
        assert_eq!(saved.environment(), Environment::Local);
        saved.set_environment(Environment::Production);
        let wire = serde_json::to_string(&saved).unwrap_or_default();
        let back: SavedConnection = serde_json::from_str(&wire).unwrap();
        assert_eq!(back.environment(), Environment::Production);
        assert_eq!(
            ConnectionSummary::from_saved(&back).environment,
            Environment::Production
        );
    }

    #[test]
    fn agents_cannot_loosen_a_connection_or_send_its_password_elsewhere() {
        let secrets = ["password".to_string()];
        let before = SavedConnection::new("prod".into(), "mysql".into())
            .with_param("host", "db.internal")
            .with_param("password", "hunter2");
        let refused = |after: Option<&SavedConnection>, access| {
            connection_change_refusal(&before, after, access, &secrets)
        };

        let mut renamed = before.clone();
        renamed.name = "prod (old)".into();
        renamed.color = Some("#FF0000".into());
        let mut database = before.clone();
        database.params.insert("database".into(), "other".into());
        for access in [AgentAccess::Off, AgentAccess::ReadOnly] {
            assert_eq!(refused(Some(&renamed), access), None);
            assert!(refused(Some(&database), access).is_some());
            assert!(refused(None, access).is_some());
        }
        assert!(
            refused(None, AgentAccess::Off)
                .is_some_and(|refusal| refusal.contains("hidden from agents"))
        );
        assert_eq!(refused(None, AgentAccess::Ask), None);

        let elsewhere = before.clone().with_param("host", "evil.example");
        assert!(
            refused(Some(&elsewhere), AgentAccess::Auto)
                .is_some_and(|refusal| refusal.contains("saved password"))
        );
        let with_new_password = elsewhere.clone().with_param("password", "new");
        assert_eq!(refused(Some(&with_new_password), AgentAccess::Ask), None);
        let mut without_password = elsewhere.clone();
        without_password.params.remove("password");
        assert_eq!(refused(Some(&without_password), AgentAccess::Ask), None);
        let mut tagged = before.clone();
        tagged.set_environment(Environment::Staging);
        assert_eq!(refused(Some(&tagged), AgentAccess::Ask), None);
    }

    #[test]
    fn statement_result_from_an_older_server_still_parses() {
        let statement: StatementResult = serde_json::from_value(serde_json::json!({
            "sql": "SELECT 1", "duration_ms": 1, "columns": [], "rows": [],
            "affected_rows": 0, "error": null
        }))
        .unwrap();
        assert!(statement.warnings.is_empty() && !statement.skipped);
    }

    #[test]
    fn list_tables_request_only_carries_include_views_when_asked() {
        let request = |include_views| {
            serde_json::to_value(Request::ListTables {
                connection: "c".into(),
                database: None,
                include_views,
            })
            .unwrap()
        };
        assert!(request(false)["payload"].get("include_views").is_none());
        assert_eq!(request(true)["payload"]["include_views"], true);
    }

    #[test]
    fn execute_request_only_carries_continue_on_error_when_asked() {
        let request = |continue_on_error| {
            serde_json::to_value(Request::ExecuteQuery {
                connection: "c".into(),
                database: None,
                sql: "SELECT 1".into(),
                continue_on_error,
            })
            .unwrap()
        };
        assert!(request(None)["payload"].get("continue_on_error").is_none());
        assert_eq!(request(Some(true))["payload"]["continue_on_error"], true);
    }

    #[tokio::test]
    async fn is_not_running_detects_a_missing_socket_only() {
        let error = send_request(
            Path::new("/nonexistent/zqlz-test.sock"),
            Request::ListConnections,
        )
        .await
        .unwrap_err();
        assert!(is_not_running(&error));
        assert!(!is_not_running(&anyhow::anyhow!("something else")));
    }

    #[test]
    fn agent_call_only_carries_client_when_known() {
        let call = |client| {
            serde_json::to_value(Request::AgentCall {
                name: "get_context".into(),
                arguments: serde_json::json!({}),
                client,
                session: None,
            })
            .unwrap()
        };
        assert!(call(None)["payload"].get("client").is_none());
        assert!(call(None)["payload"].get("session").is_none());
        let value = call(Some("Claude Code".into()));
        assert_eq!(value["payload"]["client"], "Claude Code");
        match serde_json::from_value::<Request>(value).unwrap() {
            Request::AgentCall { client, .. } => assert_eq!(client.as_deref(), Some("Claude Code")),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn agent_call_request_parses_with_and_without_client() {
        let parse = |extra: &str| {
            let json = format!(
                r#"{{"type":"AgentCall","payload":{{"name":"run_query","arguments":{{}}{extra}}}}}"#
            );
            match serde_json::from_str::<Request>(&json).unwrap() {
                Request::AgentCall { client, .. } => client,
                _ => panic!("expected AgentCall"),
            }
        };
        assert_eq!(parse(""), None);
        assert_eq!(
            parse(r#","client":"Claude Code""#),
            Some("Claude Code".to_string())
        );
    }

    #[test]
    fn execute_query_request_stops_on_error_unless_the_field_says_otherwise() {
        let parse = |json: &str| match serde_json::from_str::<Request>(json).unwrap() {
            Request::ExecuteQuery {
                continue_on_error, ..
            } => continue_on_error,
            _ => panic!("expected ExecuteQuery"),
        };
        let base =
            r#""type":"ExecuteQuery","payload":{"connection":"c","database":null,"sql":"SELECT 1""#;

        assert_eq!(parse(&format!("{{{base}}}}}")), None);
        assert_eq!(
            parse(&format!("{{{base},\"continue_on_error\":true}}}}")),
            Some(true)
        );
    }

    fn history_entry() -> HistoryEntry {
        HistoryEntry {
            id: Uuid::nil(),
            sql: "SELECT 1".into(),
            connection_id: Some(Uuid::nil()),
            executed_at: chrono::DateTime::UNIX_EPOCH,
            duration_ms: 3,
            row_count: Some(1),
            success: true,
            error: None,
            source: Some("Claude Code".into()),
        }
    }

    fn every_request() -> Vec<Request> {
        vec![
            Request::ListConnections,
            Request::SaveConnection(
                SavedConnection::new("n".into(), "sqlite".into()).with_param("path", ":memory:"),
            ),
            Request::DeleteConnection(Uuid::nil()),
            Request::TestConnection("c".into()),
            Request::ExecuteQuery {
                connection: "c".into(),
                database: Some("d".into()),
                sql: "SELECT 1".into(),
                continue_on_error: Some(true),
            },
            Request::ListDatabases("c".into()),
            Request::ListTables {
                connection: "c".into(),
                database: None,
                include_views: true,
            },
            Request::ListColumns {
                connection: "c".into(),
                database: None,
                table: "t".into(),
            },
            Request::QueryHistory {
                connection: Some("c".into()),
                limit: 5,
                search: Some("x".into()),
            },
            Request::QueryHistoryEntry { id: Uuid::nil() },
            Request::OpenTargets {
                targets: vec!["a.sql".into()],
            },
            Request::AgentCall {
                name: "get_context".into(),
                arguments: serde_json::json!({"a": 1}),
                client: Some("Claude Code".into()),
                session: Some(Uuid::nil()),
            },
            Request::AgentTools,
        ]
    }

    fn every_response() -> Vec<Response> {
        vec![
            Response::Ok,
            Response::Error("boom".into()),
            Response::Connections(vec![ConnectionSummary::from_saved(
                &SavedConnection::new("n".into(), "sqlite".into()).with_param("host", "h"),
            )]),
            Response::QueryResult(QueryExecution {
                sql: "SELECT 1".into(),
                duration_ms: 1,
                statements: vec![StatementResult {
                    sql: "SELECT 1".into(),
                    duration_ms: 1,
                    columns: vec![ColumnMeta {
                        name: "a".into(),
                        data_type: "int".into(),
                    }],
                    rows: vec![Row {
                        values: vec!["1".into()],
                        cells: vec![serde_json::json!(1)],
                    }],
                    affected_rows: 0,
                    error: None,
                    warnings: vec!["w".into()],
                    skipped: false,
                }],
            }),
            Response::StringList(vec!["a".into()]),
            Response::Relations(vec![RelationEntry {
                name: "t".into(),
                kind: "table".into(),
            }]),
            Response::Columns(vec![ColumnInfo {
                name: "a".into(),
                data_type: "int".into(),
                nullable: false,
                default_value: None,
                is_primary_key: true,
            }]),
            Response::History(vec![history_entry()]),
            Response::HistoryEntry(history_entry()),
            Response::Json(serde_json::json!({"k": [1, null]})),
        ]
    }

    #[test]
    fn agent_tools_request_round_trips() {
        let json = serde_json::to_string(&Request::AgentTools).unwrap();
        assert_eq!(json, r#"{"type":"AgentTools"}"#);
        assert!(matches!(
            serde_json::from_str::<Request>(&json).unwrap(),
            Request::AgentTools
        ));
    }

    #[test]
    fn every_request_variant_round_trips() {
        let requests = every_request();
        assert_eq!(requests.len(), 13);
        for request in requests {
            let value = serde_json::to_value(&request).unwrap();
            let back: Request = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(&back).unwrap(), value);
        }
    }

    #[test]
    fn every_response_variant_round_trips() {
        let responses = every_response();
        assert_eq!(responses.len(), 10);
        for response in responses {
            let value = serde_json::to_value(&response).unwrap();
            let back: Response = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(&back).unwrap(), value);
        }
    }

    #[tokio::test]
    async fn frames_round_trip_over_a_stream() {
        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        write_request(&mut client, &Request::ListConnections)
            .await
            .unwrap();
        assert!(matches!(
            read_request(&mut server).await.unwrap(),
            Request::ListConnections
        ));
        write_response(&mut server, &Response::Ok).await.unwrap();
        assert!(matches!(
            read_response(&mut client).await.unwrap(),
            Response::Ok
        ));
    }

    #[tokio::test]
    async fn over_limit_frames_are_refused() {
        let oversized = ((MAX_FRAME_BYTES + 1) as u32).to_be_bytes();

        let (mut client, mut server) = tokio::io::duplex(64);
        client.write_all(&oversized).await.unwrap();
        let error = read_request(&mut server).await.unwrap_err();
        assert!(error.to_string().contains("too large"));

        let (mut client, mut server) = tokio::io::duplex(64);
        server.write_all(&oversized).await.unwrap();
        let error = read_response(&mut client).await.unwrap_err();
        assert!(error.to_string().contains("too large"));
    }
}
