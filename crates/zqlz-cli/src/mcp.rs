//! `zqlz mcp`: a Model Context Protocol server over stdio.
//!
//! Dual-era per the MCP versioning rules. Modern clients (2026-07-28) send
//! protocol metadata in every request's `_meta` and may probe with
//! `server/discover`. Legacy clients (2025-11-25 and earlier) open with an
//! `initialize` handshake. Tools run inside the ZQLZ GUI over IPC, so agents
//! act in the app the user is watching instead of behind its back.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::ipc::{Request, Response, is_not_running, send_request};

const MODERN_VERSIONS: &[&str] = &["2026-07-28"];
/// Legacy revisions whose server obligations this implementation meets.
/// 2025-03-26 is left out because it requires accepting JSON-RPC batches.
const LEGACY_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2024-11-05"];

const META_PROTOCOL_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const META_CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const META_SERVER_INFO: &str = "io.modelcontextprotocol/serverInfo";

const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const PARSE_ERROR: i64 = -32700;
const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;

const INSTRUCTIONS: &str = "ZQLZ is the database IDE the user has open. These tools act inside it, and the user watches every step live.\n\
1. Call get_context first. It lists the saved connections (driver, connected, agent_access) and the user's active tab and SQL.\n\
2. Call describe_schema before writing SQL. Never guess table or column names. Write SQL in the connection's dialect.\n\
3. run_query is read-only and returns at most max_rows (default 100, max 1000) rows per statement. Filter, aggregate and LIMIT in SQL. Never page through whole tables or compute totals from truncated rows.\n\
4. Every write goes through apply_changes with a one-sentence reason. With agent_access ask, the call waits until the user answers in ZQLZ. If they reject it, read their reason and change the SQL instead of resending it. With auto, routine writes run at once (INSERT, UPDATE and DELETE with a WHERE, CREATE TABLE/INDEX/VIEW, ALTER TABLE that adds or renames, Redis data commands); everything else still waits for the user: destructive SQL (UPDATE/DELETE without WHERE, DROP, TRUNCATE, Redis FLUSHALL/FLUSHDB/DEL/UNLINK/EVAL/KEYS, MongoDB drops), COPY, CALL, DO, SET ROLE and other session settings, BEGIN/COMMIT (except on a MySQL call that names a database, which runs on a session of its own; a transaction left open there is rolled back when the call ends), and SQL ZQLZ cannot parse. With read_only, do not attempt writes.\n\
5. Fix my query: get_context, edit_editor, run_query. Why is it slow: explain_query, then propose an index through apply_changes.\n\
6. open_table and open_designer only show things to the user.\n\
7. Before writing a query from scratch, find_queries checks the user's saved queries and history. get_ddl, compare_schemas and object_versions read definitions; they never change anything.\n\
8. If a tool says ZQLZ is not running or did not start, ask the user to open ZQLZ.";
const NOT_RUNNING: &str = "ZQLZ is not running. Open ZQLZ and try again.";
const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);
const LAUNCH_COOLDOWN: Duration = Duration::from_secs(20);
const LAUNCH_WAIT: Duration = Duration::from_secs(15);
const LAUNCH_POLL: Duration = Duration::from_millis(200);

type Launcher = Arc<dyn Fn() -> Result<()> + Send + Sync>;

struct PromptSpec {
    name: &'static str,
    title: &'static str,
    description: &'static str,
    /// `(name, description, required)`
    arguments: &'static [(&'static str, &'static str, bool)],
}

const PROMPTS: &[PromptSpec] = &[
    PromptSpec {
        name: "explore-database",
        title: "Explore the database",
        description: "Map the main tables and how they relate.",
        arguments: &[(
            "connection",
            "Saved connection to explore. Defaults to the active one.",
            false,
        )],
    },
    PromptSpec {
        name: "fix-my-query",
        title: "Fix my query",
        description: "Fix the query open in the editor and show it works.",
        arguments: &[],
    },
    PromptSpec {
        name: "why-is-this-slow",
        title: "Why is this slow",
        description: "Explain the current query's plan and propose indexes.",
        arguments: &[],
    },
    PromptSpec {
        name: "add-column-with-backfill",
        title: "Add a column with backfill",
        description: "Add a column, then backfill it, with approvals.",
        arguments: &[
            ("table", "Table to alter.", true),
            ("column", "New column name.", true),
            ("details", "Type, default or how to backfill.", false),
        ],
    },
    PromptSpec {
        name: "seed-test-data",
        title: "Seed test data",
        description: "Insert realistic rows that respect constraints.",
        arguments: &[
            ("table", "Table to fill.", true),
            ("rows", "Number of rows. Defaults to 20.", false),
        ],
    },
];

/// Tool title and hints: `(name, title, read_only, destructive, idempotent)`.
const TOOL_HINTS: &[(&str, &str, bool, bool, bool)] = &[
    ("get_context", "Get ZQLZ context", true, false, false),
    ("connect", "Connect a saved connection", false, false, true),
    ("describe_schema", "Describe schema", true, false, false),
    ("run_query", "Run read-only query", true, false, false),
    (
        "apply_changes",
        "Apply changes (asks approval)",
        false,
        true,
        false,
    ),
    ("explain_query", "Explain query plan", true, false, false),
    (
        "edit_editor",
        "Edit the user's query tab",
        false,
        false,
        true,
    ),
    ("open_table", "Open table grid", true, false, false),
    ("open_designer", "Open table designer", true, false, false),
    ("get_ddl", "Get object DDL", true, false, false),
    (
        "find_queries",
        "Find saved and past queries",
        true,
        false,
        false,
    ),
    ("compare_schemas", "Compare schemas", true, false, false),
    (
        "object_versions",
        "Object version history",
        true,
        false,
        false,
    ),
];

pub async fn run(socket_path: &Path) -> Result<()> {
    let (outgoing, mut outgoing_receiver) = mpsc::unbounded_channel::<Value>();
    let server = Arc::new(Server::new(
        socket_path.to_path_buf(),
        Some(outgoing.clone()),
    ));
    let in_flight = InFlight::default();
    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(message) = outgoing_receiver.recv().await {
            // serde_json never emits raw newlines, which keeps one message per line.
            let mut line = message.to_string();
            line.push('\n');
            stdout
                .write_all(line.as_bytes())
                .await
                .context("writing MCP response")?;
            stdout.flush().await.context("flushing MCP response")?;
        }
        anyhow::Ok(())
    });

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await.context("reading MCP request")? {
        if line.trim().is_empty() {
            continue;
        }
        let message: Value = match serde_json::from_str(&line) {
            Ok(message) => message,
            Err(error) => {
                send(
                    &outgoing,
                    error_response(Value::Null, PARSE_ERROR, &error.to_string(), None),
                );
                continue;
            }
        };

        if message.get("method").and_then(Value::as_str) == Some("notifications/cancelled") {
            if let Some(request_id) = message.pointer("/params/requestId") {
                in_flight.cancel(request_id);
            }
            continue;
        }

        // Requests run concurrently: an apply_changes call can wait minutes for
        // the user to approve it, and must not block other requests.
        let request_id = message.get("id").cloned();
        let server = server.clone();
        let outgoing = outgoing.clone();
        let in_flight_for_task = in_flight.clone();
        in_flight.spawn(request_id.clone(), async move {
            let Some(response) = server.respond(message).await else {
                return;
            };
            if in_flight_for_task.finish(request_id.as_ref()) {
                send(&outgoing, response);
            }
        });
    }

    // stdin closing is the client's shutdown signal; drop pending work and exit.
    in_flight.cancel_all();
    // The server holds a sender for progress notifications; the writer only
    // stops once every sender is gone.
    drop(server);
    drop(outgoing);
    writer.await.context("MCP writer task panicked")?
}

fn send(outgoing: &mpsc::UnboundedSender<Value>, message: Value) {
    if outgoing.send(message).is_err() {
        tracing::warn!("MCP writer stopped; dropping response");
    }
}

/// Requests still running, so `notifications/cancelled` can stop them. Exactly
/// one of `finish` and `cancel` wins for a request, so a cancelled request
/// never gets a response.
#[derive(Clone, Default)]
struct InFlight(Arc<Mutex<HashMap<String, AbortHandle>>>);

impl InFlight {
    fn spawn(&self, request_id: Option<Value>, task: impl Future<Output = ()> + Send + 'static) {
        // Holding the lock across spawn keeps a fast task from finishing
        // before its handle is registered.
        let mut requests = self.lock();
        let handle = tokio::spawn(task).abort_handle();
        if let Some(request_id) = request_id {
            requests.insert(request_id.to_string(), handle);
        }
    }

    /// Returns whether the request was still live and may be answered.
    fn finish(&self, request_id: Option<&Value>) -> bool {
        request_id.is_none_or(|request_id| self.lock().remove(&request_id.to_string()).is_some())
    }

    fn cancel(&self, request_id: &Value) {
        if let Some(handle) = self.lock().remove(&request_id.to_string()) {
            handle.abort();
        }
    }

    fn cancel_all(&self) {
        for (_, handle) in self.lock().drain() {
            handle.abort();
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, AbortHandle>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct RpcError {
    code: i64,
    message: String,
    data: Option<Value>,
}

impl RpcError {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }
}

struct Server {
    socket_path: PathBuf,
    /// Set once a legacy client has sent `initialize`; its later requests carry
    /// no per-request protocol metadata.
    legacy_initialized: AtomicBool,
    /// Client name from the legacy `initialize` handshake.
    legacy_client: Mutex<Option<String>>,
    /// Told to the app with every call so it can tell this process from another of the same client.
    session: uuid::Uuid,
    /// Sends progress notifications ahead of the final response.
    outgoing: Option<mpsc::UnboundedSender<Value>>,
    /// Starts the GUI when it is not running. `None` disables auto-launch.
    launcher: Option<Launcher>,
    last_launch: tokio::sync::Mutex<Option<Instant>>,
    progress_interval: Duration,
    launch_wait: Duration,
    /// Definitions of the licensed tools the app last offered; empty when it
    /// offers none or cannot be reached.
    pro_tools: Mutex<Vec<Value>>,
}

impl Server {
    fn new(socket_path: PathBuf, outgoing: Option<mpsc::UnboundedSender<Value>>) -> Self {
        let launch_disabled = std::env::var("ZQLZ_MCP_NO_LAUNCH").is_ok_and(|value| value == "1");
        let launcher: Option<Launcher> = (!launch_disabled).then(|| {
            Arc::new(|| {
                let gui = crate::locate_gui_executable()?;
                crate::launch_gui_process(&gui, &[])
            }) as Launcher
        });
        Self {
            socket_path,
            legacy_initialized: AtomicBool::new(false),
            legacy_client: Mutex::new(None),
            session: uuid::Uuid::new_v4(),
            outgoing,
            launcher,
            last_launch: tokio::sync::Mutex::new(None),
            progress_interval: PROGRESS_INTERVAL,
            launch_wait: LAUNCH_WAIT,
            pro_tools: Mutex::new(Vec::new()),
        }
    }

    fn cached_pro_tools(&self) -> Vec<Value> {
        self.pro_tools
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Asks the running app for its licensed tools, never launching it. Any
    /// failure (not running, an app too old to know the request drops the
    /// socket) means no licensed tools. Returns whether the set of names changed.
    async fn refresh_pro_tools(&self) -> bool {
        let fetched = match send_request(&self.socket_path, Request::AgentTools).await {
            Ok(Response::Json(Value::Array(definitions))) => definitions,
            _ => Vec::new(),
        };
        let names = |definitions: &[Value]| {
            definitions
                .iter()
                .map(|tool| tool["name"].as_str().unwrap_or_default().to_string())
                .collect::<Vec<_>>()
        };
        let mut cached = self
            .pro_tools
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let changed = names(&cached) != names(&fetched);
        *cached = fetched;
        changed
    }

    async fn all_tool_definitions(&self) -> Value {
        self.refresh_pro_tools().await;
        let mut tools = tool_definitions();
        if let Some(list) = tools.as_array_mut() {
            list.extend(self.cached_pro_tools());
        }
        tools
    }

    fn is_known_tool(&self, name: &str) -> bool {
        let free = tool_definitions()
            .as_array()
            .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == name));
        free || self
            .cached_pro_tools()
            .iter()
            .any(|tool| tool["name"] == name)
    }

    /// Answers one JSON-RPC message. Notifications and stray responses get no answer.
    async fn respond(&self, message: Value) -> Option<Value> {
        if message.get("result").is_some() || message.get("error").is_some() {
            return None;
        }
        let id = message.get("id").cloned();
        let Some(method) = message.get("method").and_then(Value::as_str) else {
            return Some(error_response(
                id.unwrap_or(Value::Null),
                INVALID_REQUEST,
                "Invalid Request: missing method",
                None,
            ));
        };
        let id = id?;
        if !(id.is_string() || id.is_i64() || id.is_u64()) {
            return Some(error_response(
                Value::Null,
                INVALID_REQUEST,
                "Invalid Request: id must be a string or integer",
                None,
            ));
        }
        let params = message.get("params").cloned().unwrap_or_else(|| json!({}));

        Some(match self.handle(method, &params).await {
            Ok(mut result) => {
                if let Some(result) = result.as_object_mut() {
                    result.insert("resultType".into(), json!("complete"));
                    result.insert("_meta".into(), json!({ META_SERVER_INFO: server_info() }));
                }
                json!({ "jsonrpc": "2.0", "id": id, "result": result })
            }
            Err(error) => error_response(id, error.code, &error.message, error.data),
        })
    }

    async fn handle(&self, method: &str, params: &Value) -> Result<Value, RpcError> {
        if method == "initialize" {
            return Ok(self.initialize(params));
        }
        self.check_request_meta(method, params)?;

        match method {
            "server/discover" => Ok(json!({
                "supportedVersions": MODERN_VERSIONS,
                "capabilities": { "tools": { "listChanged": true }, "prompts": {} },
                "instructions": INSTRUCTIONS,
            })),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({ "tools": self.all_tool_definitions().await })),
            "tools/call" => self.call_tool(params).await,
            "prompts/list" => {
                Ok(json!({ "prompts": PROMPTS.iter().map(prompt_definition).collect::<Vec<_>>() }))
            }
            "prompts/get" => get_prompt(params),
            _ => Err(RpcError::new(
                METHOD_NOT_FOUND,
                format!("Method not found: {method}"),
            )),
        }
    }

    /// Legacy handshake: echo the client's version when we support it,
    /// otherwise offer our latest legacy version.
    fn initialize(&self, params: &Value) -> Value {
        let version = params
            .get("protocolVersion")
            .and_then(Value::as_str)
            .filter(|version| LEGACY_VERSIONS.contains(version))
            .unwrap_or(LEGACY_VERSIONS[0]);
        if let Some(name) = client_name(params.get("clientInfo")) {
            *self
                .legacy_client
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(name);
        }
        self.legacy_initialized.store(true, Ordering::SeqCst);
        json!({
            "protocolVersion": version,
            "capabilities": { "tools": { "listChanged": true }, "prompts": {} },
            "serverInfo": server_info(),
            "instructions": INSTRUCTIONS,
        })
    }

    /// Modern requests must carry their protocol version and capabilities.
    /// Requests without them are only valid from an initialized legacy client.
    fn check_request_meta(&self, method: &str, params: &Value) -> Result<(), RpcError> {
        let meta = params.get("_meta");
        let Some(version) = meta.and_then(|meta| meta.get(META_PROTOCOL_VERSION)) else {
            if method == "ping" || self.legacy_initialized.load(Ordering::SeqCst) {
                return Ok(());
            }
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!(
                    "Missing _meta[\"{META_PROTOCOL_VERSION}\"]. Legacy clients must send \
                     initialize first."
                ),
            ));
        };

        let version = version.as_str().unwrap_or_default();
        if !MODERN_VERSIONS.contains(&version) {
            return Err(RpcError {
                code: UNSUPPORTED_PROTOCOL_VERSION,
                message: "Unsupported protocol version".into(),
                data: Some(json!({ "supported": MODERN_VERSIONS, "requested": version })),
            });
        }
        if !meta
            .and_then(|meta| meta.get(META_CLIENT_CAPABILITIES))
            .is_some_and(Value::is_object)
        {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!("Missing _meta[\"{META_CLIENT_CAPABILITIES}\"]."),
            ));
        }
        Ok(())
    }

    async fn call_tool(&self, params: &Value) -> Result<Value, RpcError> {
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return Err(RpcError::new(
                INVALID_PARAMS,
                "tools/call requires a string `name`",
            ));
        };
        if !self.is_known_tool(name) && {
            self.refresh_pro_tools().await;
            !self.is_known_tool(name)
        } {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!("Unknown tool: {name}"),
            ));
        }
        let arguments = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if !arguments.is_object() {
            return Err(RpcError::new(
                INVALID_PARAMS,
                "`arguments` must be an object",
            ));
        }

        // Failures past this point are tool execution errors: the model can
        // read them and adjust, so they go in the result with isError.
        let client = client_name(params.pointer("/_meta/io.modelcontextprotocol~1clientInfo"))
            .or_else(|| {
                self.legacy_client
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone()
            });
        let progress_token = params
            .pointer("/_meta/progressToken")
            .filter(|token| token.is_string() || token.is_i64() || token.is_u64())
            .cloned();
        let outcome = with_progress(
            self.outgoing.as_ref(),
            progress_token,
            self.progress_interval,
            self.dispatch(name, arguments, client),
        )
        .await;
        if matches!(outcome, Ok(Response::Json(_) | Response::Error(_)))
            && self.refresh_pro_tools().await
            && let Some(outgoing) = &self.outgoing
        {
            send(
                outgoing,
                json!({ "jsonrpc": "2.0", "method": "notifications/tools/list_changed" }),
            );
        }
        Ok(match outcome {
            Ok(Response::Json(value)) => tool_result(&value),
            Ok(Response::Error(error)) => error_result(error),
            Ok(_) => error_result("Unexpected response from ZQLZ.".to_string()),
            Err(text) => error_result(text),
        })
    }

    /// Sends the call to the GUI, starting it first when it is not running.
    async fn dispatch(
        &self,
        name: &str,
        arguments: Value,
        client: Option<String>,
    ) -> Result<Response, String> {
        let send = || {
            send_request(
                &self.socket_path,
                Request::AgentCall {
                    name: name.to_string(),
                    arguments: arguments.clone(),
                    client: client.clone(),
                    session: Some(self.session),
                },
            )
        };
        match send().await {
            Ok(response) => return Ok(response),
            Err(error) if is_not_running(&error) => {}
            Err(error) => return Err(format!("Could not reach ZQLZ: {error:#}")),
        }
        let Some(launcher) = &self.launcher else {
            return Err(NOT_RUNNING.to_string());
        };
        let failed = |reason: &str| {
            format!("ZQLZ did not start ({reason}). Open it manually and try again.")
        };

        {
            let mut last_launch = self.last_launch.lock().await;
            if last_launch.is_none_or(|at| at.elapsed() > LAUNCH_COOLDOWN) {
                *last_launch = Some(Instant::now());
                launcher().map_err(|error| failed(&format!("{error:#}")))?;
            }
        }

        // A refused connect means the request was never delivered, so retrying is safe.
        let deadline = Instant::now() + self.launch_wait;
        loop {
            tokio::time::sleep(LAUNCH_POLL).await;
            match send().await {
                Ok(response) => return Ok(response),
                Err(error) if is_not_running(&error) => {
                    if Instant::now() >= deadline {
                        return Err(failed("it did not open in time"));
                    }
                }
                Err(error) => return Err(format!("Could not reach ZQLZ: {error:#}")),
            }
        }
    }
}

/// Waits for `future`, sending `notifications/progress` every `interval` so
/// clients with request timeouts keep waiting (approvals can take minutes).
/// Dropping the future (cancellation) stops the ticker with it.
async fn with_progress<T>(
    outgoing: Option<&mpsc::UnboundedSender<Value>>,
    token: Option<Value>,
    interval: Duration,
    future: impl Future<Output = T>,
) -> T {
    let (Some(outgoing), Some(token)) = (outgoing, token) else {
        return future.await;
    };
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    let mut progress = 0u64;
    tokio::pin!(future);
    loop {
        tokio::select! {
            result = &mut future => return result,
            _ = ticker.tick() => {
                progress += 1;
                send(outgoing, json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": {
                        "progressToken": token,
                        "progress": progress,
                        "message": "Waiting for ZQLZ (approval or query)",
                    },
                }));
            }
        }
    }
}

/// Prefers the client's display title over its name.
fn client_name(client_info: Option<&Value>) -> Option<String> {
    let info = client_info?;
    ["title", "name"]
        .iter()
        .find_map(|key| {
            info.get(key)
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
        })
        .map(str::to_string)
}

fn error_result(text: String) -> Value {
    json!({ "content": [{ "type": "text", "text": text }], "isError": true })
}

/// Strings are returned as-is. Objects also go in `structuredContent`, which
/// must be an object, so other JSON is wrapped as `{"items": ...}`.
fn tool_result(value: &Value) -> Value {
    match value {
        Value::String(text) => {
            json!({ "content": [{ "type": "text", "text": text }], "isError": false })
        }
        Value::Object(_) => json!({
            "content": [{ "type": "text", "text": value.to_string() }],
            "structuredContent": value,
            "isError": false,
        }),
        other => json!({
            "content": [{ "type": "text", "text": other.to_string() }],
            "structuredContent": { "items": other },
            "isError": false,
        }),
    }
}

fn prompt_definition(prompt: &PromptSpec) -> Value {
    let arguments: Vec<Value> = prompt
        .arguments
        .iter()
        .map(|(name, description, required)| {
            json!({ "name": name, "description": description, "required": required })
        })
        .collect();
    json!({
        "name": prompt.name,
        "title": prompt.title,
        "description": prompt.description,
        "arguments": arguments,
    })
}

fn get_prompt(params: &Value) -> Result<Value, RpcError> {
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcError::new(INVALID_PARAMS, "prompts/get requires a string `name`"))?;
    let prompt = PROMPTS
        .iter()
        .find(|prompt| prompt.name == name)
        .ok_or_else(|| RpcError::new(INVALID_PARAMS, format!("Unknown prompt: {name}")))?;
    let argument = |key: &str| {
        params
            .pointer(&format!("/arguments/{key}"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    for (key, _, required) in prompt.arguments {
        if *required && argument(key).is_none() {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!("Missing required argument: {key}"),
            ));
        }
    }
    let required = |key: &str| argument(key).unwrap_or_default();
    let text = match name {
        "explore-database" => format!(
            "Explore the {} in ZQLZ. Call get_context, then describe_schema to list tables, then \
             describe_schema on the most central tables (the ones other tables reference). Run \
             only a few small run_query calls (COUNT(*), LIMIT 5 samples). Finish with a short \
             summary of the main entities and how they relate.",
            argument("connection").unwrap_or("database I have active")
        ),
        "fix-my-query" => "Fix the query I have open in ZQLZ. Call get_context to read it (use \
             selected_sql if I selected part of it), describe_schema for the tables it uses, then \
             edit_editor with the corrected SQL (replace_selection if I selected part), then \
             run_query on it with a LIMIT to show it works. Explain the fix in two sentences."
            .to_string(),
        "why-is-this-slow" => "Find out why my current query in ZQLZ is slow. Call get_context, \
             then explain_query on it, and describe_schema for the tables involved to see their \
             indexes. Propose at most two indexes or a rewrite. Create an index only through \
             apply_changes with a clear reason, then run explain_query again to compare."
            .to_string(),
        "add-column-with-backfill" => format!(
            "Add column {} to {}{}. Call open_designer on the table and describe_schema on it, \
             then apply_changes with the ALTER TABLE, then a separate apply_changes with the \
             backfill UPDATE (it must have a WHERE clause or cover all rows on purpose). Verify \
             with run_query.",
            required("column"),
            required("table"),
            argument("details")
                .map(|details| format!(": {details}"))
                .unwrap_or_default()
        ),
        _ => format!(
            "Insert {} realistic test rows into {}. Call describe_schema on the table and the \
             tables its foreign keys point to, open_table so I can watch, then one apply_changes \
             with a multi-row INSERT that respects the constraints. Verify with run_query SELECT \
             COUNT(*).",
            argument("rows").unwrap_or("20"),
            required("table")
        ),
    };
    Ok(json!({
        "description": prompt.description,
        "messages": [{ "role": "user", "content": { "type": "text", "text": text } }],
    }))
}

fn server_info() -> Value {
    json!({ "name": "zqlz", "title": "ZQLZ", "version": env!("CARGO_PKG_VERSION") })
}

fn error_response(id: Value, code: i64, message: &str, data: Option<Value>) -> Value {
    let mut error = json!({ "code": code, "message": message });
    if let Some(data) = data {
        error["data"] = data;
    }
    json!({ "jsonrpc": "2.0", "id": id, "error": error })
}

fn tool_definitions() -> Value {
    let connection = json!({
        "type": "string",
        "description": "Connection name (case-insensitive) from get_context. Optional: defaults to the active connection."
    });
    let database = json!({
        "type": "string",
        "description": "Optional. PostgreSQL/SQL Server: database name. MySQL: schema. Redis: db index like db0. Omit for the connection's current one."
    });
    let table = json!({ "type": "string", "description": "Table or view name. Qualify as schema.name on PostgreSQL/SQL Server when outside the default schema. Case-sensitive." });
    let sql = json!({ "type": "string", "description": "SQL to run." });
    let side = json!({
        "type": "object",
        "description": "One side of the comparison. Every field is optional.",
        "properties": {
            "connection": connection,
            "database": database,
            "schema": { "type": "string", "description": "PostgreSQL schema, like public. Omit for all schemas." }
        }
    });

    let mut tools = json!([
        {
            "name": "get_context",
            "description": "What the user is looking at in ZQLZ: saved connections (connected state and \
                agent_access level: read_only, ask or auto; connections set to off are never listed), \
                the active connection and database, the active tab and the user's local time. For a \
                query tab this includes its SQL and selection, so you can work on \"this query\". \
                Call this first.",
            "inputSchema": { "type": "object", "additionalProperties": false }
        },
        {
            "name": "connect",
            "description": "Connect a saved connection in ZQLZ; the user sees it connect in the sidebar. \
                Required before running SQL on a disconnected connection.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": connection }
            }
        },
        {
            "name": "describe_schema",
            "description": "Without `table`, list the tables. With `table`, list its columns (name, \
                type, nullable, default, primary key).",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": connection, "database": database, "table": table }
            }
        },
        {
            "name": "run_query",
            "description": "Run ONE read-only statement (SELECT, WITH, SHOW, EXPLAIN; Redis read commands; \
                MongoDB find/aggregate without $out) in the connection's dialect, shown in the user's Agent \
                tab. Returns columns and up to max_rows rows (default 100) as compact JSON with a notice \
                when truncated. Filter, aggregate and LIMIT in SQL. To run the user's own query use \
                from_editor. Anything that could write is refused; use apply_changes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "connection": connection,
                    "sql": sql,
                    "database": database,
                    "max_rows": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 1000,
                        "default": 100,
                        "description": "Rows returned per statement."
                    },
                    "from_editor": {
                        "type": "boolean",
                        "description": "With sql omitted, run the user's active query tab: its selection, or all of its text."
                    }
                }
            }
        },
        {
            "name": "apply_changes",
            "description": "Run SQL that changes data or schema (INSERT, UPDATE, DELETE, CREATE, ALTER, \
                DROP, ...). Depending on the connection's agent_access the user first approves it in a \
                dialog (ask), it runs immediately when it is a routine write (auto: INSERT, UPDATE and \
                DELETE with a WHERE, CREATE, ALTER TABLE that adds or renames; anything else, such as \
                DROP, TRUNCATE, COPY, CALL, DO, SET ROLE, BEGIN/COMMIT or SQL ZQLZ cannot parse, \
                still needs approval; BEGIN/COMMIT runs too on MySQL when database is given, as that \
                call has a session of its own and rolls back a transaction left open), or it is \
                refused (read_only). Statements run in \
                order and stop at the first error; earlier ones are not rolled back unless you wrap them \
                in BEGIN/COMMIT. Add a WHERE to UPDATE and DELETE; check the row count with run_query first. \
                Open table grids and the schema sidebar refresh afterwards. With agent_access ask this \
                call waits for the user.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "connection": connection,
                    "sql": sql,
                    "reason": {
                        "type": "string",
                        "description": "One sentence shown to the user in the approval dialog: what this does and why."
                    },
                    "database": database
                },
                "required": ["sql", "reason"]
            }
        },
        {
            "name": "explain_query",
            "description": "Show the query plan for `sql` in ZQLZ's visual EXPLAIN view and return the \
                plan rows. Does not run the query.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": connection, "sql": sql, "database": database },
                "required": ["sql"]
            }
        },
        {
            "name": "edit_editor",
            "description": "Replace the text of the user's query tab (the focused one, or their most \
                recent one if the Agent tab is focused). One undo step, so the user can Cmd+Z. Does \
                not run it.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sql": { "type": "string", "description": "New text." },
                    "replace_selection": {
                        "type": "boolean",
                        "description": "Replace only the selected text instead of the whole tab."
                    }
                },
                "required": ["sql"]
            }
        },
        {
            "name": "open_table",
            "description": "Open a table's data grid for the user.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "connection": connection,
                    "table": table,
                    "database": database,
                    "where": {
                        "type": "string",
                        "description": "Optional filter shown in the grid: a SQL predicate without the WHERE keyword."
                    },
                    "order_by": {
                        "type": "string",
                        "description": "Optional sort shown in the grid, like \"created_at DESC, id\"."
                    }
                },
                "required": ["table"]
            }
        },
        {
            "name": "open_designer",
            "description": "Open the table designer on an existing table for the user.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": connection, "table": table, "database": database },
                "required": ["table"]
            }
        },
        {
            "name": "get_ddl",
            "description": "The CREATE statement of a table, view, function, procedure, trigger, index, \
                sequence or type, as the database reports it.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "connection": connection,
                    "database": database,
                    "object": { "type": "string", "description": "Object name, optionally schema-qualified." },
                    "kind": {
                        "type": "string",
                        "enum": ["table", "view", "materialized_view", "index", "constraint", "function", "procedure", "trigger", "sequence", "type", "event"],
                        "description": "Optional. Found by name when omitted."
                    },
                    "table": { "type": "string", "description": "Table of an index or constraint (needed on MySQL)." }
                },
                "required": ["object"]
            }
        },
        {
            "name": "find_queries",
            "description": "Search the user's saved queries and query history (newest first) by SQL or \
                name. Without connection it searches every connection.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "text": { "type": "string", "description": "Text to look for, case-insensitive. Omit to list recent ones." },
                    "connection": { "type": "string", "description": "Connection name from get_context. Optional." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 20, "description": "Results per list." }
                }
            }
        },
        {
            "name": "compare_schemas",
            "description": "Structural diff of two schemas: tables, views, columns, indexes, foreign keys, \
                constraints and primary keys only in the source, only in the target, or different. \
                Does not generate migration SQL.",
            "inputSchema": {
                "type": "object",
                "properties": { "source": side.clone(), "target": side },
                "required": ["source", "target"]
            }
        },
        {
            "name": "object_versions",
            "description": "Earlier definitions of objects that ZQLZ recorded when they were changed in \
                the app. Without object, lists the objects that have versions. With object, lists its \
                versions newest first. With version, returns that version's text (table versions are \
                JSON snapshots).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "connection": connection,
                    "database": { "type": "string", "description": "Database whose history to read; needed when several databases hold an object of that name." },
                    "object": { "type": "string", "description": "Object name, optionally schema-qualified." },
                    "kind": { "type": "string", "description": "Optional filter, like view or function." },
                    "version": { "type": "string", "description": "Version id, or its first characters." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 20 }
                }
            }
        }
    ]);
    for tool in tools.as_array_mut().into_iter().flatten() {
        let Some((_, title, read_only, destructive, idempotent)) =
            TOOL_HINTS.iter().find(|(name, ..)| *name == tool["name"])
        else {
            continue;
        };
        let mut annotations = json!({
            "title": title,
            "readOnlyHint": read_only,
            "openWorldHint": false,
        });
        if !read_only {
            annotations["destructiveHint"] = json!(destructive);
            annotations["idempotentHint"] = json!(idempotent);
        }
        tool["title"] = json!(title);
        tool["annotations"] = annotations;
    }
    tools
}

#[cfg(test)]
mod tests {
    use super::*;

    fn modern_meta() -> Value {
        json!({
            META_PROTOCOL_VERSION: "2026-07-28",
            META_CLIENT_CAPABILITIES: {},
            "io.modelcontextprotocol/clientInfo": { "name": "test", "version": "1" }
        })
    }

    async fn request(server: &Server, id: i64, method: &str, params: Value) -> Value {
        server
            .respond(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .await
            .expect("requests are answered")
    }

    fn not_running_server() -> Server {
        let mut server = Server::new(PathBuf::from("/nonexistent/zqlz-test.sock"), None);
        server.launcher = None;
        server
    }

    #[tokio::test]
    async fn modern_requests_carry_their_own_protocol_metadata() {
        let server = not_running_server();

        let discover = request(
            &server,
            1,
            "server/discover",
            json!({ "_meta": modern_meta() }),
        )
        .await;
        assert_eq!(discover["result"]["resultType"], "complete");
        assert_eq!(
            discover["result"]["supportedVersions"],
            json!(MODERN_VERSIONS)
        );
        assert!(discover["result"]["_meta"][META_SERVER_INFO]["name"].is_string());

        let tools = request(&server, 2, "tools/list", json!({ "_meta": modern_meta() })).await;
        assert!(
            tools["result"]["tools"]
                .as_array()
                .is_some_and(|tools| tools.len() == 13)
        );

        let missing = request(&server, 3, "tools/list", json!({})).await;
        assert_eq!(missing["error"]["code"], INVALID_PARAMS);

        let mut old = modern_meta();
        old[META_PROTOCOL_VERSION] = json!("1900-01-01");
        let unsupported = request(&server, 4, "tools/list", json!({ "_meta": old })).await;
        assert_eq!(unsupported["error"]["code"], UNSUPPORTED_PROTOCOL_VERSION);
        assert_eq!(unsupported["error"]["data"]["requested"], "1900-01-01");

        let mut no_capabilities = modern_meta();
        no_capabilities
            .as_object_mut()
            .map(|meta| meta.remove(META_CLIENT_CAPABILITIES));
        let malformed = request(
            &server,
            5,
            "tools/list",
            json!({ "_meta": no_capabilities }),
        )
        .await;
        assert_eq!(malformed["error"]["code"], INVALID_PARAMS);
    }

    #[tokio::test]
    async fn legacy_clients_negotiate_with_initialize() {
        let server = not_running_server();

        let echoed = request(
            &server,
            1,
            "initialize",
            json!({ "protocolVersion": "2025-06-18" }),
        )
        .await;
        assert_eq!(echoed["result"]["protocolVersion"], "2025-06-18");
        assert!(echoed["result"]["capabilities"]["tools"].is_object());

        let fallback = request(
            &server,
            2,
            "initialize",
            json!({ "protocolVersion": "2025-03-26" }),
        )
        .await;
        assert_eq!(fallback["result"]["protocolVersion"], LEGACY_VERSIONS[0]);

        let tools = request(&server, 3, "tools/list", json!({})).await;
        assert!(tools["result"]["tools"].is_array());
    }

    #[tokio::test]
    async fn tool_errors_are_split_between_protocol_and_execution() {
        let server = not_running_server();
        let params = |name: &str| json!({ "_meta": modern_meta(), "name": name, "arguments": {} });

        let unknown = request(&server, 1, "tools/call", params("drop_everything")).await;
        assert_eq!(unknown["error"]["code"], INVALID_PARAMS);

        let offline = request(&server, 2, "tools/call", params("get_context")).await;
        assert_eq!(offline["result"]["isError"], true);
        assert_eq!(offline["result"]["content"][0]["text"], NOT_RUNNING);

        let unknown_method = request(&server, 3, "nope", json!({ "_meta": modern_meta() })).await;
        assert_eq!(unknown_method["error"]["code"], METHOD_NOT_FOUND);

        let notification = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
        assert!(server.respond(notification).await.is_none());
    }

    #[tokio::test]
    async fn cancelled_requests_are_never_answered() {
        let in_flight = InFlight::default();
        let request_id = json!(7);
        in_flight.spawn(Some(request_id.clone()), std::future::pending());
        in_flight.cancel(&request_id);
        assert!(!in_flight.finish(Some(&request_id)));

        in_flight.spawn(Some(json!(8)), async {});
        assert!(in_flight.finish(Some(&json!(8))));
        assert!(in_flight.finish(None));
    }

    #[test]
    fn instructions_are_short_and_name_the_core_tools() {
        assert!(INSTRUCTIONS.len() < 2000);
        for tool in ["get_context", "describe_schema", "apply_changes"] {
            assert!(INSTRUCTIONS.contains(tool));
        }
    }

    #[test]
    fn connection_is_optional_and_tools_take_the_shared_arguments() {
        let tools = tool_definitions();
        let tools = tools.as_array().expect("array");
        let schema = |name: &str| {
            tools
                .iter()
                .find(|tool| tool["name"] == name)
                .map(|tool| tool["inputSchema"].clone())
                .expect("tool exists")
        };
        for tool in tools {
            let required = tool["inputSchema"]["required"].as_array();
            assert!(
                required.is_none_or(|required| !required.iter().any(|name| name == "connection")),
                "{} requires connection",
                tool["name"]
            );
        }
        let run_query = schema("run_query");
        assert!(run_query["properties"]["max_rows"].is_object());
        assert!(run_query["properties"]["from_editor"].is_object());
        assert!(run_query["required"].is_null());
        assert!(schema("open_designer")["properties"]["database"].is_object());
        assert!(schema("open_table")["properties"]["where"].is_object());
        assert!(INSTRUCTIONS.contains("max_rows"));
    }

    #[test]
    fn tools_carry_titles_and_annotations() {
        let tools = tool_definitions();
        let tools = tools.as_array().expect("array");
        for tool in tools {
            assert!(
                tool["title"]
                    .as_str()
                    .is_some_and(|title| !title.is_empty())
            );
            assert_eq!(tool["annotations"]["openWorldHint"], false);
        }
        let hints = |name: &str| {
            tools
                .iter()
                .find(|tool| tool["name"] == name)
                .map(|tool| tool["annotations"].clone())
                .expect("tool exists")
        };
        let apply = hints("apply_changes");
        assert_eq!(apply["readOnlyHint"], false);
        assert_eq!(apply["destructiveHint"], true);
        for name in [
            "get_context",
            "run_query",
            "describe_schema",
            "explain_query",
            "open_table",
            "open_designer",
            "get_ddl",
            "find_queries",
            "compare_schemas",
            "object_versions",
        ] {
            assert_eq!(hints(name)["readOnlyHint"], true);
            assert!(hints(name).get("destructiveHint").is_none());
        }
    }

    #[test]
    fn tool_results_are_compact_and_structured() {
        let object = json!({ "a": [1, 2], "b": "x" });
        let result = tool_result(&object);
        let text = result["content"][0]["text"].as_str().expect("text");
        assert!(!text.contains('\n'));
        assert_eq!(result["structuredContent"], object);

        let array = json!([1, 2]);
        assert_eq!(
            tool_result(&array)["structuredContent"],
            json!({ "items": [1, 2] })
        );

        let string = tool_result(&json!("plain\ntext"));
        assert_eq!(string["content"][0]["text"], "plain\ntext");
        assert!(string.get("structuredContent").is_none());
    }

    #[tokio::test]
    async fn prompts_are_advertised_listed_and_rendered() {
        let server = not_running_server();
        let discover = request(
            &server,
            1,
            "server/discover",
            json!({ "_meta": modern_meta() }),
        )
        .await;
        assert!(discover["result"]["capabilities"]["prompts"].is_object());
        let initialize = request(&server, 2, "initialize", json!({})).await;
        assert!(initialize["result"]["capabilities"]["prompts"].is_object());

        let list = request(
            &server,
            3,
            "prompts/list",
            json!({ "_meta": modern_meta() }),
        )
        .await;
        assert_eq!(list["result"]["prompts"].as_array().map(Vec::len), Some(5));

        let get = |name: &str, arguments: Value| json!({ "_meta": modern_meta(), "name": name, "arguments": arguments });
        let rendered = request(
            &server,
            4,
            "prompts/get",
            get(
                "add-column-with-backfill",
                json!({ "table": "tbl", "column": "col" }),
            ),
        )
        .await;
        let text = rendered["result"]["messages"][0]["content"]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("col") && text.contains("tbl"));

        let missing = request(&server, 5, "prompts/get", get("seed-test-data", json!({}))).await;
        assert_eq!(missing["error"]["code"], INVALID_PARAMS);
        let unknown = request(&server, 6, "prompts/get", get("nope", json!({}))).await;
        assert_eq!(unknown["error"]["code"], INVALID_PARAMS);
    }

    #[tokio::test]
    async fn progress_is_sent_only_with_a_token() {
        let (sender, mut receiver) = mpsc::unbounded_channel::<Value>();
        let interval = Duration::from_millis(20);
        let wait = Duration::from_millis(100);

        let _ = tokio::time::timeout(
            wait,
            with_progress(
                Some(&sender),
                Some(json!("tok")),
                interval,
                std::future::pending::<()>(),
            ),
        )
        .await;
        let notification = receiver.try_recv().expect("progress sent");
        assert_eq!(notification["method"], "notifications/progress");
        assert_eq!(notification["params"]["progressToken"], "tok");
        assert_eq!(notification["params"]["progress"], 1);

        let _ = tokio::time::timeout(
            wait,
            with_progress(Some(&sender), None, interval, std::future::pending::<()>()),
        )
        .await;
        while receiver.try_recv().is_ok() {}
        let _ = tokio::time::timeout(
            wait,
            with_progress(Some(&sender), None, interval, std::future::pending::<()>()),
        )
        .await;
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn concurrent_offline_calls_launch_once() {
        let launches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut server = not_running_server();
        server.launch_wait = Duration::from_millis(300);
        server.launcher = Some({
            let launches = launches.clone();
            Arc::new(move || {
                launches.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        });
        let params = json!({ "_meta": modern_meta(), "name": "get_context", "arguments": {} });
        let (first, second) = tokio::join!(
            request(&server, 1, "tools/call", params.clone()),
            request(&server, 2, "tools/call", params),
        );
        assert_eq!(launches.load(Ordering::SeqCst), 1);
        for response in [first, second] {
            assert_eq!(response["result"]["isError"], true);
            let text = response["result"]["content"][0]["text"]
                .as_str()
                .expect("text");
            assert!(text.starts_with("ZQLZ did not start"));
        }
    }
}
