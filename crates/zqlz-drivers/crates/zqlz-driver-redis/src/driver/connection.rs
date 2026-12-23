//! Redis connection: command execution, key-value store, and schema-security glue

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Mutex;
use uuid::Uuid;
use zqlz_core::{
    ColumnMeta, Connection, ConnectionConfig, ConnectionScope, ConnectionSecurity, DriverCategory,
    DropTableOptions, DropTriggerOptions, DropViewOptions, ExplainParserKind,
    KeyValueCellUpdateRequest, KeyValueDatabaseInfo, KeyValueDeleteOutcome, KeyValueDeleteRequest,
    KeyValueEntry, KeyValueKeySummary, KeyValueKind, KeyValueSaveOutcome, KeyValueSaveRequest,
    KeyValueScanRequest, KeyValueScanResult, KeyValueStore, QueryResult, ResolvedConnectionScope,
    Result, Row, SchemaIntrospection, SqlObjectName, StatementResult, Transaction, Value,
    ZqlzError, parse_redis_database_index,
    security::{TlsConfig, TlsMode},
};

use super::cluster;
use super::dedicated::Dedicated;
use super::node::NodeConnection;
use super::resp::Frame;
use super::parsing::{
    StreamEntries, array_preview, bytes_to_display_string, hash_scan_preview,
    parse_single_redis_command, parse_stream_entries, scan_items_preview, stream_entries_to_json,
    stream_preview, string_key_preview, truncate_text, zset_preview,
};
use super::rows::{redis_reply_to_result_set, redis_value_to_rows, redis_value_to_zqlz_value};
use super::sentinel;
use super::topology::Topology;

/// Liveness command issued by connection heartbeats.
pub(super) const REDIS_PING_COMMAND: &str = "PING";

/// Leads with the server's own error code (`WRONGTYPE …`, `ERR …`), as `redis-cli` prints it.
/// The client library's wording buries the code behind "An error was signalled by the server",
/// which is all that fits in a narrow results panel.
pub(super) fn command_error(error: redis::RedisError) -> ZqlzError {
    match (error.code(), error.detail()) {
        (Some("CROSSSLOT"), Some(detail)) => ZqlzError::Driver(format!(
            "CROSSSLOT {detail}. In a cluster, the keys of one command must share a hash slot: \
             give them a common {{tag}}, as in user:{{42}}:name and user:{{42}}:email"
        )),
        (Some(code), Some(detail)) => ZqlzError::Driver(format!("{code} {detail}")),
        _ => ZqlzError::Driver(error.to_string()),
    }
}

/// A score as a number, or as the text Redis prints for one, which keeps `inf` and `-inf`.
fn zset_score(value: &serde_json::Value) -> Option<f64> {
    match value {
        serde_json::Value::String(text) => text.trim().parse::<f64>().ok(),
        other => other.as_f64(),
    }
    .filter(|score| !score.is_nan())
}

/// Swaps the saved copy over the key in one step, so no client sees a half-written key. With a
/// digest it refuses when the original (`KEYS[3]`) is not as loaded; a rename (`KEYS[3]` is not
/// `KEYS[2]`) refuses when the new name is taken and removes the original in the same step; with
/// keep it carries the original's expiry over to the millisecond. Returns the new key's digest.
const REPLACE_SCRIPT: &str = "\
local current = redis.call('DUMP', KEYS[3])
if ARGV[1] ~= '' and current ~= ARGV[1] then
  return redis.error_reply('CHANGED')
end
if KEYS[2] ~= KEYS[3] and redis.call('EXISTS', KEYS[2]) == 1 then
  return redis.error_reply('EXISTS')
end
local remaining = -1
if ARGV[2] == '1' then
  remaining = redis.call('PTTL', KEYS[3])
end
redis.call('RENAME', KEYS[1], KEYS[2])
if KEYS[2] ~= KEYS[3] then
  redis.call('DEL', KEYS[3])
end
if remaining > 0 then
  redis.call('PEXPIRE', KEYS[2], remaining)
end
return redis.call('DUMP', KEYS[2])";

/// The socket under a connection: one server, or every node of a cluster.
pub(super) enum Link {
    Node(NodeConnection),
    Cluster(redis::cluster_async::ClusterConnection),
}

impl Link {
    async fn send(&mut self, command: &redis::Cmd) -> redis::RedisResult<redis::Value> {
        match self {
            Link::Node(node) => command.query_async(&mut node.connection).await,
            Link::Cluster(connection) if cluster::is_scan(command) => {
                cluster::scan(connection, command).await
            }
            Link::Cluster(connection) => command.query_async(connection).await,
        }
    }

    async fn send_pipeline(
        &mut self,
        pipeline: &redis::Pipeline,
        count: usize,
    ) -> redis::RedisResult<Vec<redis::Value>> {
        use redis::aio::ConnectionLike as _;
        match self {
            Link::Node(node) => node.connection.req_packed_commands(pipeline, 0, count).await,
            Link::Cluster(connection) => connection.req_packed_commands(pipeline, 0, count).await,
        }
    }
}

/// A console reply as a statement result. The SQL classifier cannot tell `GET key` from a write,
/// so every command lands in `execute`; the reply has to travel with the statement or reads show
/// only "OK".
pub(super) fn statement_result(
    value: &redis::Value,
    with_scores: bool,
    execution_time_ms: u64,
) -> StatementResult {
    let affected_rows = match value {
        redis::Value::Int(count) => *count as u64,
        redis::Value::Nil => 0,
        _ => 1,
    };
    let reply = match value {
        redis::Value::Okay | redis::Value::Nil => None,
        _ => {
            let (columns, rows) = redis_reply_to_result_set(value, with_scores);
            (!columns.is_empty()).then(|| QueryResult {
                id: Uuid::new_v4(),
                columns,
                rows,
                total_rows: None,
                is_estimated_total: false,
                affected_rows: 0,
                execution_time_ms,
                warnings: Vec::new(),
            })
        }
    };
    StatementResult {
        is_query: reply.is_some(),
        result: reply,
        affected_rows,
        error: None,
    }
}

pub struct RedisConnection {
    link: Mutex<Link>,
    topology: Topology,
    config: ConnectionConfig,
    tls_config: Option<TlsConfig>,
    closed: AtomicBool,
    /// Counts the stops asked for; a blocking command that sees it change gives up.
    stops: Arc<tokio::sync::watch::Sender<u64>>,
}

/// Stops the blocking command the console is waiting on.
struct RedisStopHandle(Arc<tokio::sync::watch::Sender<u64>>);

impl zqlz_core::QueryCancelHandle for RedisStopHandle {
    fn cancel(&self) {
        self.0.send_modify(|stops| *stops += 1);
    }

    fn presses(&self) -> u64 {
        *self.0.borrow()
    }
}

const BLOCKING_COMMANDS: &[&str] = &[
    "BLPOP",
    "BRPOP",
    "BLMOVE",
    "BRPOPLPUSH",
    "BLMPOP",
    "BZPOPMIN",
    "BZPOPMAX",
    "BZMPOP",
    "WAIT",
    "WAITAOF",
];

/// True for commands that can hold their connection for as long as the caller likes.
fn blocks_connection(command: &str, arguments: &[String]) -> bool {
    BLOCKING_COMMANDS.contains(&command)
        || (matches!(command, "XREAD" | "XREADGROUP")
            && arguments
                .iter()
                .any(|argument| argument.eq_ignore_ascii_case("BLOCK")))
}

fn frame_to_value(frame: Frame) -> Result<redis::Value> {
    Ok(match frame {
        Frame::Simple(text) if text == "OK" => redis::Value::Okay,
        Frame::Simple(text) => redis::Value::SimpleString(text),
        Frame::Error(error) => return Err(ZqlzError::Driver(error)),
        Frame::Integer(number) => redis::Value::Int(number),
        Frame::Bulk(Some(bytes)) => redis::Value::BulkString(bytes),
        Frame::Bulk(None) | Frame::Array(None) => redis::Value::Nil,
        Frame::Array(Some(items)) => redis::Value::Array(
            items
                .into_iter()
                .map(|item| match item {
                    Frame::Error(error) => Ok(redis::Value::SimpleString(error)),
                    item => frame_to_value(item),
                })
                .collect::<Result<_>>()?,
        ),
    })
}

impl RedisConnection {
    pub(super) fn new(
        link: Link,
        topology: Topology,
        config: ConnectionConfig,
        tls_config: Option<TlsConfig>,
    ) -> Self {
        Self {
            link: Mutex::new(link),
            topology,
            config,
            tls_config,
            closed: AtomicBool::new(false),
            stops: Arc::new(tokio::sync::watch::channel(0).0),
        }
    }

    /// Runs a command that may wait for ever on a connection of its own, so the key browser and
    /// the editors keep working and Stop can end it by closing that connection.
    async fn send_blocking(&self, command: &redis::Cmd) -> Result<redis::Value> {
        self.ensure_not_closed()?;
        let mut stopped = self.stops.subscribe();
        let config = self.config.clone();
        let command = command.clone();
        let mut run = super::get_redis_runtime().spawn(async move {
            let mut connection = Dedicated::open(&config).await?;
            connection.send(&command).await?;
            frame_to_value(connection.read().await?)
        });
        tokio::select! {
            outcome = &mut run => outcome.map_err(|error| ZqlzError::Driver(format!("Redis command task failed: {error}")))?,
            _ = stopped.changed() => {
                run.abort();
                Err(ZqlzError::Driver("Stopped before the server answered".to_string()))
            }
        }
    }

    async fn send_command(&self, command: &redis::Cmd, blocking: bool) -> Result<redis::Value> {
        if blocking && !self.is_cluster() {
            self.send_blocking(command).await
        } else {
            self.send(command).await
        }
    }

    /// Connected by seed nodes to a Redis Cluster, where only database 0 exists.
    pub fn is_cluster(&self) -> bool {
        self.topology.is_cluster()
    }

    /// Sends one command. Through Sentinel, a lost or demoted master is looked up again and the
    /// command retried once on the new one.
    // ponytail: a command whose reply was lost with the old master may run twice; Redis gives no
    // way to tell, and failovers are rare enough that a retry beats a dead connection.
    pub(super) async fn send(&self, command: &redis::Cmd) -> Result<redis::Value> {
        self.ensure_not_closed()?;
        let mut link = self.link.lock().await;
        match (&self.topology, link.send(command).await) {
            (Topology::Sentinel(settings), Err(error)) if sentinel::lost_master(&error) => {
                tracing::info!(%error, master = %settings.master_name, "Redis master lost; asking the sentinels again");
                let tls_config = self.tls_config.clone().unwrap_or_else(TlsConfig::disabled);
                let node = sentinel::connect_master(&self.config, &tls_config, settings)
                    .await
                    .map_err(|reconnect_error| {
                        ZqlzError::Connection(format!(
                            "Lost the connection to the master ({error}) and could not reach a new one: {reconnect_error}"
                        ))
                    })?;
                *link = Link::Node(node);
                link.send(command).await.map_err(command_error)
            }
            (Topology::Standalone | Topology::Sentinel(_), Err(error))
                if error.is_connection_dropped() || error.is_io_error() =>
            {
                Err(self.reopen(&mut link, error).await)
            }
            (_, result) => result.map_err(command_error),
        }
    }

    /// Dials a fresh connection after the server closed the old one (a kill, a restart, an idle
    /// timeout), so the next command works. The failed command is not repeated: it may have run.
    async fn reopen(&self, link: &mut Link, error: redis::RedisError) -> ZqlzError {
        let tls_config = self.tls_config.clone().unwrap_or_else(TlsConfig::disabled);
        let reopened = match &self.topology {
            Topology::Sentinel(settings) => {
                sentinel::connect_master(&self.config, &tls_config, settings).await
            }
            _ => {
                let host = self
                    .config
                    .get_string("host")
                    .filter(|host| !host.is_empty())
                    .unwrap_or_else(|| "127.0.0.1".to_string());
                super::node::connect_node(
                    &self.config,
                    &tls_config,
                    &host,
                    super::config::redis_port(&self.config),
                )
                .await
            }
        };
        match reopened {
            Ok(node) => {
                *link = Link::Node(node);
                ZqlzError::Driver(format!(
                    "The connection to the server was closed ({error}). It is open again: run the command again"
                ))
            }
            Err(reconnect_error) => ZqlzError::Connection(format!(
                "The connection to the server was closed ({error}) and could not be reopened: {reconnect_error}"
            )),
        }
    }

    /// Get the current database number (0-15)
    pub fn database(&self) -> u16 {
        self.config
            .get_string("database")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }

    fn ensure_not_closed(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(ZqlzError::Driver("Connection is closed".to_string()));
        }
        Ok(())
    }

    /// A block of commands in one round trip, on whichever link this connection holds.
    pub(super) async fn send_pipeline(
        &self,
        pipeline: &redis::Pipeline,
        count: usize,
    ) -> Result<Vec<redis::Value>> {
        self.ensure_not_closed()?;
        let mut link = self.link.lock().await;
        match link.send_pipeline(pipeline, count).await {
            Err(error)
                if !self.topology.is_cluster()
                    && (error.is_connection_dropped() || error.is_io_error()) =>
            {
                Err(self.reopen(&mut link, error).await)
            }
            result => result.map_err(command_error),
        }
    }

    async fn run_redis_command(
        &self,
        command: &str,
        configure: impl FnOnce(&mut redis::Cmd),
    ) -> Result<redis::Value> {
        let mut command_builder = redis::cmd(command);
        configure(&mut command_builder);
        self.send(&command_builder).await
    }

    /// Runs a command with bound arguments and shapes the reply like `query`.
    /// Arguments never pass through the console tokenizer, so key names with
    /// spaces, quotes or `#` reach Redis unchanged.
    pub(crate) async fn query_command(
        &self,
        command: &str,
        configure: impl FnOnce(&mut redis::Cmd),
    ) -> Result<QueryResult> {
        let value = self.run_redis_command(command, configure).await?;
        let (columns, rows) = redis_value_to_rows(&value);
        Ok(QueryResult {
            id: Uuid::new_v4(),
            columns,
            rows,
            total_rows: None,
            is_estimated_total: false,
            affected_rows: 0,
            execution_time_ms: 0,
            warnings: Vec::new(),
        })
    }

    /// Collects up to `item_limit` items from HSCAN/SSCAN instead of loading the
    /// whole collection, which would block the server on large keys.
    async fn scan_collection(
        &self,
        command: &str,
        key: &str,
        item_limit: usize,
    ) -> Result<Vec<redis::Value>> {
        let mut items = Vec::new();
        let mut cursor = 0u64;
        loop {
            let value = self
                .run_redis_command(command, |command| {
                    command.arg(key).arg(cursor).arg("COUNT").arg(item_limit);
                })
                .await?;
            let redis::Value::Array(mut parts) = value else {
                break;
            };
            if parts.len() < 2 {
                break;
            }
            cursor = Self::value_to_string(&parts[0]).parse::<u64>().unwrap_or(0);
            if let redis::Value::Array(batch) = parts.swap_remove(1) {
                items.extend(batch);
            }
            if cursor == 0 || items.len() >= item_limit {
                break;
            }
        }
        items.truncate(item_limit);
        Ok(items)
    }

    /// Runs `script` on one key, mapping its `CHANGED` refusal to words for the user.
    async fn run_cell_script(
        &self,
        key: &str,
        script: &str,
        arguments: &[&[u8]],
    ) -> Result<redis::Value> {
        self.run_redis_command("EVAL", |command| {
            command.arg(script).arg(1).arg(key);
            for argument in arguments {
                command.arg(*argument);
            }
        })
        .await
        .map_err(|error| Self::changed_error(error, key))
    }

    /// Gives the rebuilt stream the history the original had: ids the server has handed out
    /// are never handed out again, and the count of entries ever added keeps counting. Without
    /// it a rebuilt stream restarts both from what it holds now.
    async fn carry_stream_history(&self, original: &str, rebuilt: &str) -> Result<()> {
        let info = match self
            .run_redis_command("XINFO", |command| {
                command.arg("STREAM").arg(original);
            })
            .await
        {
            Ok(info) => info,
            // The original is gone or is not a stream, so there is no history to carry.
            Err(error)
                if error.to_string().contains("no such key")
                    || error.to_string().contains("WRONGTYPE") =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let field = |name: &str| -> Option<String> {
            let pairs: Vec<(&redis::Value, &redis::Value)> = match &info {
                redis::Value::Map(entries) => entries.iter().map(|(a, b)| (a, b)).collect(),
                redis::Value::Array(items) => items
                    .chunks(2)
                    .filter(|pair| pair.len() == 2)
                    .map(|pair| (&pair[0], &pair[1]))
                    .collect(),
                _ => return None,
            };
            pairs
                .into_iter()
                .find(|(key, _)| Self::value_to_string(key) == name)
                .map(|(_, value)| Self::value_to_string(value))
        };
        let stream_ids = |key: &str| {
            let key = key.to_string();
            async move {
                Ok::<_, ZqlzError>(
                    match self
                        .run_redis_command("XRANGE", |command| {
                            command.arg(&key).arg("-").arg("+");
                        })
                        .await?
                    {
                        redis::Value::Array(items) => items
                            .iter()
                            .filter_map(|item| match item {
                                redis::Value::Array(parts) => {
                                    parts.first().map(Self::value_to_string)
                                }
                                _ => None,
                            })
                            .collect(),
                        _ => Vec::<String>::new(),
                    },
                )
            }
        };
        let original_ids = stream_ids(original).await?;
        let kept_ids = stream_ids(rebuilt).await?;
        let id_order = |id: &str| -> (u64, u64) {
            let (milliseconds, sequence) = id.split_once('-').unwrap_or((id, "0"));
            (
                milliseconds.parse().unwrap_or(0),
                sequence.parse().unwrap_or(0),
            )
        };
        let newest_kept = kept_ids.iter().max_by_key(|id| id_order(id));
        let last_generated = [field("last-generated-id").as_deref(), newest_kept.map(String::as_str)]
            .into_iter()
            .flatten()
            .max_by_key(|id| id_order(id))
            .map(str::to_string);
        let Some(last_generated) = last_generated else {
            return Ok(());
        };
        let added_before = field("entries-added").and_then(|text| text.parse::<u64>().ok());
        let newly_added = kept_ids
            .iter()
            .filter(|id| !original_ids.contains(id))
            .count() as u64;
        let removed_now = original_ids
            .iter()
            .filter(|id| !kept_ids.contains(id))
            .max_by_key(|id| id_order(id))
            .cloned();
        let largest_deleted = [field("max-deleted-entry-id"), removed_now]
            .into_iter()
            .flatten()
            .max_by_key(|id| id_order(id));
        let with_counters = self
            .run_redis_command("XSETID", |command| {
                command.arg(rebuilt).arg(&last_generated);
                if let Some(added_before) = added_before {
                    command
                        .arg("ENTRIESADDED")
                        .arg((added_before + newly_added).max(kept_ids.len() as u64));
                }
                if let Some(largest_deleted) = &largest_deleted {
                    command.arg("MAXDELETEDID").arg(largest_deleted);
                }
            })
            .await;
        if with_counters.is_err() {
            // Before Redis 7 only the last id can be set.
            self.run_redis_command("XSETID", |command| {
                command.arg(rebuilt).arg(&last_generated);
            })
            .await?;
        }
        Ok(())
    }

    fn field_exists_error(error: ZqlzError, field: &str) -> ZqlzError {
        if error.to_string().contains("EXISTS") {
            ZqlzError::Driver(format!("Hash field '{field}' already exists"))
        } else {
            error
        }
    }

    /// Words the server's `CHANGED` refusal for the user, and passes other errors through.
    fn changed_error(error: ZqlzError, key: &str) -> ZqlzError {
        if error.to_string().contains("CHANGED") {
            ZqlzError::Driver(format!(
                "Redis key '{key}' changed or was removed since it was loaded. Reload it and apply the edit again."
            ))
        } else {
            error
        }
    }

    async fn is_redis_json_key(&self, key: &str) -> Result<bool> {
        let key_type = self
            .run_redis_command("TYPE", |command| {
                command.arg(key);
            })
            .await?;
        Ok(Self::value_to_string(&key_type).eq_ignore_ascii_case("ReJSON-RL"))
    }

    pub(crate) async fn run_redis_int_command(
        &self,
        command: &str,
        configure: impl FnOnce(&mut redis::Cmd),
    ) -> Result<i64> {
        let value = self.run_redis_command(command, configure).await?;
        match value {
            redis::Value::Int(value) => Ok(value),
            redis::Value::BulkString(bytes) => String::from_utf8_lossy(&bytes)
                .parse::<i64>()
                .map_err(|error| ZqlzError::Driver(format!("Invalid Redis integer: {}", error))),
            redis::Value::SimpleString(value) => value
                .parse::<i64>()
                .map_err(|error| ZqlzError::Driver(format!("Invalid Redis integer: {}", error))),
            redis::Value::Nil => Ok(0),
            other => Err(ZqlzError::Driver(format!(
                "Unexpected Redis integer response: {:?}",
                other
            ))),
        }
    }

    fn key_value_kind_from_type(value_type: &str) -> KeyValueKind {
        match value_type.to_ascii_lowercase().as_str() {
            "string" => KeyValueKind::String,
            "list" => KeyValueKind::List,
            "set" => KeyValueKind::Set,
            "zset" => KeyValueKind::ZSet,
            "hash" => KeyValueKind::Hash,
            "stream" => KeyValueKind::Stream,
            "json" | "rejson-rl" => KeyValueKind::Json,
            _ => KeyValueKind::None,
        }
    }

    pub(super) fn value_to_string(value: &redis::Value) -> String {
        match value {
            redis::Value::Nil => String::new(),
            redis::Value::Int(value) => value.to_string(),
            redis::Value::BulkString(bytes) => bytes_to_display_string(bytes),
            redis::Value::SimpleString(value) => value.clone(),
            redis::Value::Okay => "OK".to_string(),
            redis::Value::Double(value) => value.to_string(),
            redis::Value::Boolean(value) => value.to_string(),
            redis::Value::Array(values) => values
                .iter()
                .map(Self::value_to_string)
                .collect::<Vec<_>>()
                .join(", "),
            // A cluster answers `INFO` with each master's text under its address.
            redis::Value::Map(entries) => entries
                .iter()
                .map(|(_, value)| Self::value_to_string(value))
                .collect::<Vec<_>>()
                .join("\n"),
            other => format!("{:?}", other),
        }
    }

    fn string_column(name: &str, ordinal: usize) -> ColumnMeta {
        ColumnMeta {
            name: name.to_string(),
            data_type: "TEXT".to_string(),
            nullable: true,
            ordinal,
            max_length: None,
            precision: None,
            scale: None,
            auto_increment: false,
            default_value: None,
            comment: None,
            enum_values: None,
        }
    }

    fn rows_from_values(values: Vec<Value>, key_column_name: &str) -> QueryResult {
        let columns = vec![
            Self::string_column(key_column_name, 0),
            Self::string_column("value", 1),
        ];
        let column_names = vec![key_column_name.to_string(), "value".to_string()];
        let rows = values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                Row::new(
                    column_names.clone(),
                    vec![Value::String(index.to_string()), value],
                )
            })
            .collect::<Vec<_>>();
        QueryResult {
            id: Uuid::new_v4(),
            columns,
            total_rows: Some(rows.len() as u64),
            rows,
            is_estimated_total: false,
            affected_rows: 0,
            execution_time_ms: 0,
            warnings: Vec::new(),
        }
    }

    fn parse_collection_items(value: &str) -> Vec<String> {
        serde_json::from_str::<Vec<serde_json::Value>>(value)
            .map(|items| {
                items
                    .into_iter()
                    .map(|item| match item {
                        serde_json::Value::String(value) => value,
                        other => other.to_string(),
                    })
                    .collect()
            })
            .unwrap_or_else(|_| {
                value
                    .lines()
                    .map(str::trim)
                    .filter(|line| !line.is_empty())
                    .map(ToOwned::to_owned)
                    .collect()
            })
    }

    fn parse_hash_fields(value: &str) -> Result<Vec<(String, String)>> {
        let json = serde_json::from_str::<serde_json::Value>(value)
            .map_err(|error| ZqlzError::Driver(format!("Invalid hash payload JSON: {}", error)))?;
        let object = json
            .as_object()
            .ok_or_else(|| ZqlzError::Driver("Hash payload must be a JSON object".to_string()))?;
        Ok(object
            .iter()
            .map(|(key, value)| {
                let value = match value {
                    serde_json::Value::String(value) => value.clone(),
                    other => other.to_string(),
                };
                (key.clone(), value)
            })
            .collect())
    }

    pub(super) fn parse_zset_items(value: &str) -> Result<Vec<(f64, String)>> {
        let json = serde_json::from_str::<serde_json::Value>(value)
            .map_err(|error| ZqlzError::Driver(format!("Invalid zset payload JSON: {}", error)))?;

        if let Some(object) = json.as_object() {
            return object
                .iter()
                .map(|(member, score)| {
                    let score = zset_score(score).ok_or_else(|| {
                        ZqlzError::Driver(format!("ZSet member '{}' has invalid score", member))
                    })?;
                    Ok((score, member.clone()))
                })
                .collect();
        }

        let array = json.as_array().ok_or_else(|| {
            ZqlzError::Driver("ZSet payload must be a JSON object or array".to_string())
        })?;

        if array.iter().all(|item| item.as_object().is_some()) {
            return array
                .iter()
                .map(|item| {
                    let object = item.as_object().ok_or_else(|| {
                        ZqlzError::Driver("ZSet members must be JSON objects".to_string())
                    })?;
                    let score = object
                        .get("score")
                        .and_then(zset_score)
                        .ok_or_else(|| {
                            ZqlzError::Driver("ZSet member missing score".to_string())
                        })?;
                    let member = object
                        .get("member")
                        .and_then(|value| value.as_str())
                        .ok_or_else(|| {
                            ZqlzError::Driver("ZSet member missing member".to_string())
                        })?;
                    Ok((score, member.to_string()))
                })
                .collect();
        }

        array
            .chunks(2)
            .map(|chunk| {
                if chunk.len() != 2 {
                    return Err(ZqlzError::Driver(
                        "ZSet array payload must contain score/member pairs".to_string(),
                    ));
                }
                let score = zset_score(&chunk[0]).ok_or_else(|| {
                    ZqlzError::Driver("ZSet array pair missing score".to_string())
                })?;
                let member = chunk[1].as_str().ok_or_else(|| {
                    ZqlzError::Driver("ZSet array pair missing member".to_string())
                })?;
                Ok((score, member.to_string()))
            })
            .collect()
    }

    pub(super) fn parse_stream_entries(value: &str) -> Result<StreamEntries> {
        parse_stream_entries(value)
    }

    fn ensure_key_value_database(&self, database_index: u16) -> Result<()> {
        let current_database = self.database();
        if database_index != current_database {
            return Err(ZqlzError::Driver(format!(
                "Redis connection is scoped to database {}, but request targeted database {}",
                current_database, database_index
            )));
        }
        Ok(())
    }

    async fn keyspace_database_counts(&self) -> Result<HashMap<u16, i64>> {
        let value = self
            .run_redis_command("INFO", |command| {
                command.arg("keyspace");
            })
            .await?;
        let text = Self::value_to_string(&value);
        let mut counts = HashMap::new();

        for line in text.lines() {
            let Some((database_name, stats)) = line.split_once(':') else {
                continue;
            };
            let Some(index) = parse_redis_database_index(database_name) else {
                continue;
            };
            let key_count = stats
                .split(',')
                .find_map(|part| {
                    let (key, value) = part.split_once('=')?;
                    (key == "keys").then(|| value.parse::<i64>().ok()).flatten()
                })
                .unwrap_or(0);
            *counts.entry(index).or_insert(0) += key_count;
        }

        Ok(counts)
    }

    /// Up to `limit` key names as the server holds them, in no order.
    async fn scan_key_names(&self, limit: usize, batch_size: usize) -> Result<Vec<Vec<u8>>> {
        let limit = limit.max(1);
        let batch_size = batch_size.max(1);
        let mut keys = Vec::new();
        let mut cursor = 0u64;
        loop {
            let value = self
                .run_redis_command("SCAN", |command| {
                    command
                        .arg(cursor)
                        .arg("MATCH")
                        .arg("*")
                        .arg("COUNT")
                        .arg(batch_size);
                })
                .await?;
            let redis::Value::Array(items) = value else {
                break;
            };
            if items.len() < 2 {
                break;
            }
            cursor = Self::value_to_string(&items[0]).parse::<u64>().unwrap_or(0);
            if let redis::Value::Array(batch) = &items[1] {
                for key in batch {
                    keys.push(match key {
                        redis::Value::BulkString(bytes) => bytes.clone(),
                        other => Self::value_to_string(other).into_bytes(),
                    });
                    if keys.len() >= limit {
                        break;
                    }
                }
            }
            if cursor == 0 || keys.len() >= limit {
                break;
            }
        }
        Ok(keys)
    }

    async fn key_preview(&self, key: &[u8], kind: KeyValueKind) -> Option<String> {
        match kind {
            KeyValueKind::String => self
                .run_redis_command("GETRANGE", |command| {
                    command.arg(key).arg(0).arg(80);
                })
                .await
                .ok()
                .map(|value| string_key_preview(&String::from_utf8_lossy(key), &value)),
            KeyValueKind::Json => self
                .run_redis_command("JSON.GET", |command| {
                    command.arg(key);
                })
                .await
                .ok()
                .map(|value| truncate_text(&Self::value_to_string(&value), 120)),
            KeyValueKind::List => self
                .run_redis_command("LRANGE", |command| {
                    command.arg(key).arg(0).arg(2);
                })
                .await
                .ok()
                .map(|value| array_preview(value, "[", "]")),
            KeyValueKind::Set => self
                .run_redis_command("SSCAN", |command| {
                    command.arg(key).arg(0).arg("COUNT").arg(3);
                })
                .await
                .ok()
                .and_then(scan_items_preview)
                .map(|items| format!("{{{}}}", items.join(", "))),
            KeyValueKind::ZSet => self
                .run_redis_command("ZRANGE", |command| {
                    command.arg(key).arg(0).arg(2).arg("WITHSCORES");
                })
                .await
                .ok()
                .map(zset_preview),
            KeyValueKind::Hash => self
                .run_redis_command("HSCAN", |command| {
                    command.arg(key).arg(0).arg("COUNT").arg(3);
                })
                .await
                .ok()
                .and_then(hash_scan_preview),
            KeyValueKind::Stream => {
                let length = self
                    .run_redis_int_command("XLEN", |command| {
                        command.arg(key);
                    })
                    .await
                    .ok()
                    .unwrap_or(0);
                self.run_redis_command("XREVRANGE", |command| {
                    command.arg(key).arg("+").arg("-").arg("COUNT").arg(1);
                })
                .await
                .ok()
                .map(|value| stream_preview(value, length))
            }
            KeyValueKind::None => None,
        }
    }
}

#[async_trait]
impl Connection for RedisConnection {
    fn driver_name(&self) -> &str {
        "redis"
    }

    fn dialect_id(&self) -> Option<&'static str> {
        Some("redis")
    }

    fn requires_database_scoped_connection(&self) -> bool {
        true
    }

    fn normalize_database_scope_name(&self, database_name: &str) -> String {
        parse_redis_database_index(database_name)
            .map(|index| index.to_string())
            .unwrap_or_else(|| database_name.trim().to_string())
    }

    fn driver_category(&self) -> DriverCategory {
        DriverCategory::KeyValue
    }

    async fn resolve_scope(&self, scope: ConnectionScope) -> Result<ResolvedConnectionScope> {
        let mut resolved = ResolvedConnectionScope::default_scope();
        resolved.requested_scope = scope.clone();

        let database_index = match scope {
            ConnectionScope::Default => self.database(),
            ConnectionScope::KeyValueDatabase(index) => index,
            ConnectionScope::Database(database_name)
            | ConnectionScope::Namespace(database_name) => {
                parse_redis_database_index(&database_name).ok_or_else(|| {
                    ZqlzError::Driver(format!("Invalid Redis database scope: {}", database_name))
                })?
            }
        };

        let database_name = database_index.to_string();
        resolved.normalized_scope = ConnectionScope::KeyValueDatabase(database_index);
        resolved.effective_database = Some(database_name.clone());
        resolved.physical_database_key = Some(database_name);
        resolved.requires_dedicated_connection = true;

        Ok(resolved)
    }

    async fn current_database_name(&self) -> Result<Option<String>> {
        Ok(Some(self.database().to_string()))
    }

    fn explain_parser_kind(&self) -> ExplainParserKind {
        ExplainParserKind::None
    }

    fn rename_table_sql(
        &self,
        _table_name: &SqlObjectName,
        _new_table_name: &str,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL table rename operations".to_string(),
        ))
    }

    fn drop_table_sql(
        &self,
        _table_name: &SqlObjectName,
        _options: DropTableOptions,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL DROP TABLE operations".to_string(),
        ))
    }

    fn drop_view_sql(
        &self,
        _view_name: &SqlObjectName,
        _options: DropViewOptions,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL DROP VIEW operations".to_string(),
        ))
    }

    fn drop_trigger_sql(
        &self,
        _trigger_name: &SqlObjectName,
        _table_name: Option<&SqlObjectName>,
        _options: DropTriggerOptions,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL DROP TRIGGER operations".to_string(),
        ))
    }

    fn truncate_table_sql(&self, _table_name: &SqlObjectName) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL TRUNCATE TABLE operations".to_string(),
        ))
    }

    fn duplicate_table_sql(
        &self,
        _source_table_name: &SqlObjectName,
        _new_table_name: &SqlObjectName,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL table duplication operations".to_string(),
        ))
    }

    fn clear_table_sql(&self, _table_name: &SqlObjectName) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL table clear operations".to_string(),
        ))
    }

    fn table_has_rows_sql(&self, _table_name: &SqlObjectName) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL table row-existence queries".to_string(),
        ))
    }

    fn select_rows_sql(
        &self,
        _table_name: &SqlObjectName,
        _projected_columns: &[String],
        _where_clause_sql: Option<&str>,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL row-selection queries".to_string(),
        ))
    }

    fn select_distinct_rows_sql(
        &self,
        _table_name: &SqlObjectName,
        _projected_columns: &[String],
        _where_clause_sql: Option<&str>,
        _order_by_columns: &[String],
        _limit: u64,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL distinct-row queries".to_string(),
        ))
    }

    fn insert_row_sql(
        &self,
        _table_name: &SqlObjectName,
        _column_names: &[String],
        _value_count: usize,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL INSERT-row statement generation".to_string(),
        ))
    }

    fn performance_metrics_query_sql(&self) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "Redis does not support SQL performance metrics queries".to_string(),
        ))
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        self.ensure_not_closed()?;
        let start = std::time::Instant::now();

        let (command, args) = parse_single_redis_command(sql)?;
        let blocking = blocks_connection(&command, &args);
        let with_scores = args
            .iter()
            .any(|arg| arg.eq_ignore_ascii_case("WITHSCORES"));
        let mut cmd = redis::cmd(&command);

        for arg in args {
            cmd.arg(arg);
        }

        // Add any additional parameters
        for param in params {
            match param {
                Value::String(s) => cmd.arg(s.as_str()),
                Value::Int64(n) => cmd.arg(*n),
                Value::Float64(f) => cmd.arg(*f),
                Value::Bool(b) => cmd.arg(if *b { "1" } else { "0" }),
                Value::Bytes(b) => cmd.arg(b.as_slice()),
                Value::Null => cmd.arg(""),
                _ => cmd.arg(param.to_string().as_str()),
            };
        }

        let result = self.send_command(&cmd, blocking).await;

        let execution_time = start.elapsed();

        match result {
            Ok(value) => {
                tracing::debug!(
                    command = %command,
                    duration_ms = execution_time.as_millis() as u64,
                    "execute completed"
                );

                Ok(statement_result(
                    &value,
                    with_scores,
                    execution_time.as_millis() as u64,
                ))
            }
            Err(error) => Err(error),
        }
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        let start = std::time::Instant::now();

        let (command, args) = parse_single_redis_command(sql)?;
        let blocking = blocks_connection(&command, &args);
        let mut cmd = redis::cmd(&command);

        for arg in args {
            cmd.arg(arg);
        }

        for param in params {
            match param {
                Value::String(s) => cmd.arg(s.as_str()),
                Value::Int64(n) => cmd.arg(*n),
                Value::Float64(f) => cmd.arg(*f),
                Value::Bool(b) => cmd.arg(if *b { "1" } else { "0" }),
                Value::Bytes(b) => cmd.arg(b.as_slice()),
                Value::Null => cmd.arg(""),
                _ => cmd.arg(param.to_string().as_str()),
            };
        }

        let result = self.send_command(&cmd, blocking).await;

        let execution_time_ms = start.elapsed().as_millis() as u64;

        match result {
            Ok(value) => {
                let (columns, rows) = redis_value_to_rows(&value);

                tracing::debug!(
                    command = %command,
                    row_count = rows.len(),
                    duration_ms = execution_time_ms,
                    "query completed"
                );

                Ok(QueryResult {
                    id: Uuid::new_v4(),
                    columns,
                    rows,
                    total_rows: None,
                    is_estimated_total: false,
                    affected_rows: 0,
                    execution_time_ms,
                    warnings: Vec::new(),
                })
            }
            Err(error) => Err(error),
        }
    }

    async fn begin_transaction(&self) -> Result<Box<dyn Transaction>> {
        self.ensure_not_closed()?;
        Err(ZqlzError::NotImplemented(
            "Redis transactions (MULTI/EXEC) will be implemented in a future update".into(),
        ))
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        tracing::debug!("Redis connection closed");
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn ping_query_sql(&self) -> &'static str {
        REDIS_PING_COMMAND
    }

    fn is_busy(&self) -> bool {
        self.link.try_lock().is_err()
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn as_schema_introspection(&self) -> Option<&dyn SchemaIntrospection> {
        Some(self)
    }

    fn as_key_value_store(&self) -> Option<&dyn KeyValueStore> {
        Some(self)
    }

    fn cancel_handle(&self) -> Option<Arc<dyn zqlz_core::QueryCancelHandle>> {
        Some(Arc::new(RedisStopHandle(self.stops.clone())))
    }
}

impl ConnectionSecurity for RedisConnection {
    fn supports_ssh(&self) -> bool {
        true
    }

    fn supports_tls(&self) -> bool {
        true
    }

    fn tls_config(&self) -> Option<&TlsConfig> {
        self.tls_config.as_ref()
    }

    fn is_encrypted(&self) -> bool {
        self.tls_config
            .as_ref()
            .map(|config| config.mode != TlsMode::Disable)
            .unwrap_or(false)
    }

    fn is_tunneled(&self) -> bool {
        super::config::parse_bool(&self.config, "ssh_enabled", false)
    }
}

#[async_trait]
impl KeyValueStore for RedisConnection {
    async fn list_key_value_databases(&self) -> Result<Vec<KeyValueDatabaseInfo>> {
        let keyspace_counts = self.keyspace_database_counts().await.unwrap_or_default();
        let databases = self
            .as_schema_introspection()
            .ok_or_else(|| ZqlzError::Driver("Redis schema introspection unavailable".to_string()))?
            .list_databases()
            .await?;
        Ok(databases
            .into_iter()
            .filter_map(|database| {
                parse_redis_database_index(&database.name).map(|index| KeyValueDatabaseInfo {
                    index,
                    size_bytes: keyspace_counts.get(&index).copied().or(database.size_bytes),
                })
            })
            .collect())
    }

    async fn scan_keys(&self, request: KeyValueScanRequest) -> Result<KeyValueScanResult> {
        self.ensure_key_value_database(request.database_index)?;
        let mut keys: Vec<String> = self
            .scan_key_names(request.limit, request.scan_batch_size)
            .await?
            .iter()
            .map(|key| bytes_to_display_string(key))
            .collect();
        keys.sort();
        Ok(KeyValueScanResult { keys })
    }

    async fn load_key_summaries(&self, database_index: u16) -> Result<Vec<KeyValueKeySummary>> {
        self.ensure_key_value_database(database_index)?;
        let mut names = self.scan_key_names(1000, 100).await?;
        names.sort();

        let mut summaries = Vec::with_capacity(names.len());
        for name in names {
            let key_type = Self::value_to_string(
                &self
                    .run_redis_command("TYPE", |command| {
                        command.arg(name.as_slice());
                    })
                    .await?,
            );
            let kind = Self::key_value_kind_from_type(&key_type);
            let ttl_seconds = self
                .run_redis_int_command("TTL", |command| {
                    command.arg(name.as_slice());
                })
                .await
                .ok();
            let size_bytes = self
                .run_redis_int_command("MEMORY", |command| {
                    command.arg("USAGE").arg(name.as_slice());
                })
                .await
                .ok();
            let preview = self.key_preview(&name, kind).await;
            // A name that is not valid text is shown with replacement characters, and carried
            // as its bytes so nothing acts on the wrong key.
            let raw_key = std::str::from_utf8(&name).is_err().then(|| name.clone());
            summaries.push(KeyValueKeySummary {
                key: String::from_utf8_lossy(&name).into_owned(),
                raw_key,
                kind,
                ttl_seconds,
                size_bytes,
                preview,
            });
        }

        Ok(summaries)
    }

    async fn read_key(&self, key: &str, limit: usize) -> Result<KeyValueEntry> {
        let key_type = Self::value_to_string(
            &self
                .run_redis_command("TYPE", |command| {
                    command.arg(key);
                })
                .await?,
        );
        let kind = Self::key_value_kind_from_type(&key_type);
        let limit = limit.max(1);
        let ttl_seconds = self
            .run_redis_int_command("TTL", |command| {
                command.arg(key);
            })
            .await
            .ok();

        let data = match kind {
            KeyValueKind::String => {
                let value = self
                    .run_redis_command("GET", |command| {
                        command.arg(key);
                    })
                    .await?;
                Self::rows_from_values(vec![redis_value_to_zqlz_value(&value)], "index")
            }
            KeyValueKind::Json => {
                let value = self
                    .run_redis_command("JSON.GET", |command| {
                        command.arg(key);
                    })
                    .await?;
                Self::rows_from_values(vec![Value::String(Self::value_to_string(&value))], "index")
            }
            KeyValueKind::List => {
                let end = limit.saturating_sub(1);
                let value = self
                    .run_redis_command("LRANGE", |command| {
                        command.arg(key).arg(0).arg(end);
                    })
                    .await?;
                let values = match value {
                    redis::Value::Array(items) => items
                        .iter()
                        .map(|item| Value::String(Self::value_to_string(item)))
                        .collect(),
                    _ => Vec::new(),
                };
                Self::rows_from_values(values, "index")
            }
            KeyValueKind::Set => {
                let values = self
                    .scan_collection("SSCAN", key, limit)
                    .await?
                    .iter()
                    .map(|item| Value::String(Self::value_to_string(item)))
                    .collect();
                Self::rows_from_values(values, "member")
            }
            KeyValueKind::ZSet => {
                let end = limit.saturating_sub(1);
                let value = self
                    .run_redis_command("ZRANGE", |command| {
                        command.arg(key).arg(0).arg(end).arg("WITHSCORES");
                    })
                    .await?;
                let items = match value {
                    redis::Value::Array(items) => items,
                    _ => Vec::new(),
                };
                let columns = vec![
                    Self::string_column("member", 0),
                    Self::string_column("score", 1),
                ];
                let column_names = vec!["member".to_string(), "score".to_string()];
                let rows = items
                    .chunks(2)
                    .filter(|chunk| chunk.len() == 2)
                    .map(|chunk| {
                        Row::new(
                            column_names.clone(),
                            vec![
                                Value::String(Self::value_to_string(&chunk[0])),
                                Value::String(Self::value_to_string(&chunk[1])),
                            ],
                        )
                    })
                    .collect::<Vec<_>>();
                QueryResult {
                    id: Uuid::new_v4(),
                    columns,
                    total_rows: Some(rows.len() as u64),
                    rows,
                    is_estimated_total: false,
                    affected_rows: 0,
                    execution_time_ms: 0,
                    warnings: Vec::new(),
                }
            }
            KeyValueKind::Hash => {
                let items = self
                    .scan_collection("HSCAN", key, limit.saturating_mul(2))
                    .await?;
                let columns = vec![
                    Self::string_column("field", 0),
                    Self::string_column("value", 1),
                ];
                let column_names = vec!["field".to_string(), "value".to_string()];
                let rows = items
                    .chunks(2)
                    .filter(|chunk| chunk.len() == 2)
                    .map(|chunk| {
                        Row::new(
                            column_names.clone(),
                            vec![
                                Value::String(Self::value_to_string(&chunk[0])),
                                Value::String(Self::value_to_string(&chunk[1])),
                            ],
                        )
                    })
                    .collect::<Vec<_>>();
                QueryResult {
                    id: Uuid::new_v4(),
                    columns,
                    total_rows: Some(rows.len() as u64),
                    rows,
                    is_estimated_total: false,
                    affected_rows: 0,
                    execution_time_ms: 0,
                    warnings: Vec::new(),
                }
            }
            KeyValueKind::Stream => {
                let value = self
                    .run_redis_command("XRANGE", |command| {
                        command.arg(key).arg("-").arg("+").arg("COUNT").arg(limit);
                    })
                    .await?;
                let serialized = stream_entries_to_json(&value)?;
                Self::rows_from_values(vec![Value::String(serialized)], "entry")
            }
            KeyValueKind::None => QueryResult::empty(),
        };

        Ok(KeyValueEntry {
            key: key.to_string(),
            kind,
            ttl_seconds,
            data,
        })
    }

    async fn save_key(&self, request: KeyValueSaveRequest) -> Result<KeyValueSaveOutcome> {
        let temporary_key = &if self.is_cluster() {
            cluster::same_slot_key(&request.temporary_key, &request.new_key)
        } else {
            request.temporary_key.clone()
        };
        let should_protect_target =
            request.original_key.is_empty() || request.original_key != request.new_key;
        let was_renamed =
            !request.original_key.is_empty() && request.original_key != request.new_key;
        if should_protect_target
            && self
                .run_redis_int_command("EXISTS", |command| {
                    command.arg(&request.new_key);
                })
                .await?
                > 0
        {
            return Err(ZqlzError::Driver(format!(
                "Redis key '{}' already exists",
                request.new_key
            )));
        }

        let save_result = async {
            match request.kind {
                KeyValueKind::String => {
                    self.run_redis_command("SET", |command| {
                        command.arg(temporary_key).arg(&request.serialized_value);
                    })
                    .await?;
                }
                KeyValueKind::Json => {
                    let is_new = request.original_key.is_empty();
                    let is_redis_json = !is_new && self.is_redis_json_key(&request.original_key).await?;
                    // A new JSON key is a JSON document when the server has the module, and
                    // text otherwise.
                    let stored_as_document = if is_redis_json || is_new {
                        match self
                            .run_redis_command("JSON.SET", |command| {
                                command
                                    .arg(temporary_key)
                                    .arg("$")
                                    .arg(&request.serialized_value);
                            })
                            .await
                        {
                            Ok(_) => true,
                            Err(error)
                                if is_new
                                    && error.to_string().to_lowercase().contains("unknown command") =>
                            {
                                false
                            }
                            Err(error) => return Err(error),
                        }
                    } else {
                        false
                    };
                    if !stored_as_document {
                        self.run_redis_command("SET", |command| {
                            command.arg(temporary_key).arg(&request.serialized_value);
                        })
                        .await?;
                    }
                }
                KeyValueKind::List => {
                    let items = Self::parse_collection_items(&request.serialized_value);
                    if items.is_empty() {
                        return Err(ZqlzError::Driver(
                            "Cannot save an empty Redis list".to_string(),
                        ));
                    }
                    self.run_redis_command("RPUSH", |command| {
                        command.arg(temporary_key);
                        for item in items {
                            command.arg(item);
                        }
                    })
                    .await?;
                }
                KeyValueKind::Set => {
                    let items = Self::parse_collection_items(&request.serialized_value);
                    if items.is_empty() {
                        return Err(ZqlzError::Driver(
                            "Cannot save an empty Redis set".to_string(),
                        ));
                    }
                    self.run_redis_command("SADD", |command| {
                        command.arg(temporary_key);
                        for item in items {
                            command.arg(item);
                        }
                    })
                    .await?;
                }
                KeyValueKind::ZSet => {
                    let items = Self::parse_zset_items(&request.serialized_value)?;
                    if items.is_empty() {
                        return Err(ZqlzError::Driver(
                            "Cannot save an empty Redis sorted set".to_string(),
                        ));
                    }
                    self.run_redis_command("ZADD", |command| {
                        command.arg(temporary_key);
                        for (score, member) in items {
                            command.arg(score).arg(member);
                        }
                    })
                    .await?;
                }
                KeyValueKind::Hash => {
                    let fields = Self::parse_hash_fields(&request.serialized_value)?;
                    if fields.is_empty() {
                        return Err(ZqlzError::Driver(
                            "Cannot save an empty Redis hash".to_string(),
                        ));
                    }
                    self.run_redis_command("HSET", |command| {
                        command.arg(temporary_key);
                        for (field, value) in fields {
                            command.arg(field).arg(value);
                        }
                    })
                    .await?;
                }
                KeyValueKind::Stream => {
                    // The save rebuilds the stream and renames it over the original,
                    // which would drop its consumer groups and pending entries.
                    if !request.original_key.is_empty()
                        && let Ok(redis::Value::Array(groups)) = self
                            .run_redis_command("XINFO", |command| {
                                command.arg("GROUPS").arg(&request.original_key);
                            })
                            .await
                        && !groups.is_empty()
                    {
                        return Err(ZqlzError::Driver(format!(
                            "Stream '{}' has consumer groups that saving would delete. Edit it with XADD and XDEL instead.",
                            request.original_key
                        )));
                    }
                    let entries = Self::parse_stream_entries(&request.serialized_value)?;
                    if entries.is_empty() {
                        return Err(ZqlzError::Driver(
                            "Cannot save an empty Redis stream".to_string(),
                        ));
                    }
                    for (id, fields) in entries {
                        self.run_redis_command("XADD", |command| {
                            command.arg(temporary_key).arg(id);
                            for (field, value) in fields {
                                command.arg(field).arg(value);
                            }
                        })
                        .await?;
                    }
                    if !request.original_key.is_empty() {
                        self.carry_stream_history(&request.original_key, temporary_key)
                            .await?;
                    }
                }
                KeyValueKind::None => {
                    return Err(ZqlzError::Driver(
                        "Cannot save unknown Redis type".to_string(),
                    ));
                }
            }

            // A cluster cannot run one script over keys in different slots, so a rename there
            // keeps the steps apart.
            let atomic = !request.original_key.is_empty() && !(was_renamed && self.is_cluster());
            if !atomic {
                if request.keep_ttl {
                    if was_renamed {
                        let remaining = self
                            .run_redis_int_command("PTTL", |command| {
                                command.arg(&request.original_key);
                            })
                            .await?;
                        if remaining > 0 {
                            self.run_redis_command("PEXPIRE", |command| {
                                command.arg(temporary_key).arg(remaining);
                            })
                            .await?;
                        }
                    }
                } else if let Some(ttl_seconds) = request.ttl_seconds {
                    self.run_redis_command("EXPIRE", |command| {
                        command.arg(temporary_key).arg(ttl_seconds);
                    })
                    .await?;
                }
            } else if !request.keep_ttl
                && let Some(ttl_seconds) = request.ttl_seconds
            {
                self.run_redis_command("EXPIRE", |command| {
                    command.arg(temporary_key).arg(ttl_seconds);
                })
                .await?;
            }

            if atomic {
                let reply = self
                    .run_redis_command("EVAL", |command| {
                        command
                            .arg(REPLACE_SCRIPT)
                            .arg(3)
                            .arg(temporary_key)
                            .arg(&request.new_key)
                            .arg(&request.original_key)
                            .arg(request.expected_digest.as_deref().unwrap_or_default())
                            .arg(if request.keep_ttl { "1" } else { "0" });
                    })
                    .await
                    .map_err(|error| {
                        let error = Self::changed_error(error, &request.original_key);
                        if error.to_string().contains("EXISTS") {
                            ZqlzError::Driver(format!(
                                "Redis key '{}' already exists",
                                request.new_key
                            ))
                        } else {
                            error
                        }
                    })?;
                return Ok(match reply {
                    redis::Value::BulkString(digest) => Some(digest),
                    _ => None,
                });
            }

            if was_renamed
                && let Some(expected) = &request.expected_digest
                && self.key_digest(&request.original_key).await?.as_ref() != Some(expected)
            {
                return Err(Self::changed_error(
                    ZqlzError::Driver("CHANGED".to_string()),
                    &request.original_key,
                ));
            }
            let moved = self
                .run_redis_int_command("RENAMENX", |command| {
                    command.arg(temporary_key).arg(&request.new_key);
                })
                .await?;
            if moved == 0 {
                return Err(ZqlzError::Driver(format!(
                    "Redis key '{}' already exists",
                    request.new_key
                )));
            }

            if was_renamed {
                self.run_redis_command("DEL", |command| {
                    command.arg(&request.original_key);
                })
                .await?;
            }

            self.key_digest(&request.new_key).await
        }
        .await;

        let digest = match save_result {
            Ok(digest) => digest,
            Err(error) => {
                if let Err(cleanup_error) = self
                    .run_redis_command("DEL", |command| {
                        command.arg(temporary_key);
                    })
                    .await
                {
                    tracing::warn!(
                        key = temporary_key,
                        error = %cleanup_error,
                        "failed to clean up temporary Redis key after save failure"
                    );
                }
                return Err(error);
            }
        };

        Ok(KeyValueSaveOutcome {
            was_renamed,
            digest,
        })
    }

    async fn update_key_cell(&self, request: KeyValueCellUpdateRequest) -> Result<()> {
        // Bytes go in as they are; the editor's `0x…` text would store the digits, not the bytes.
        let new_bytes: Vec<u8> = match &request.new_value {
            Some(Value::Bytes(bytes)) => bytes.clone(),
            Some(value) => value.display_for_editor().into_bytes(),
            None => Vec::new(),
        };
        let new_value = String::from_utf8_lossy(&new_bytes).into_owned();
        let original = |index: usize| {
            request
                .row_values
                .get(index)
                .filter(|value| !value.is_null())
                .map(Value::display_for_editor)
        };
        let key = request.key.as_str();
        match request.kind {
            KeyValueKind::String | KeyValueKind::Json => {
                if self.is_redis_json_key(key).await? {
                    self.run_redis_command("JSON.SET", |command| {
                        command.arg(key).arg("$").arg(&new_value);
                    })
                    .await?;
                } else {
                    self.run_cell_script(
                        key,
                        "if redis.call('TYPE', KEYS[1]).ok ~= 'string' then return redis.error_reply('CHANGED') end \
                         redis.call('SET', KEYS[1], ARGV[1], 'KEEPTTL') return 1",
                        &[new_bytes.as_slice()],
                    )
                    .await?;
                }
            }
            KeyValueKind::Hash => {
                let field = original(0)
                    .ok_or_else(|| ZqlzError::Driver("No hash field selected".to_string()))?;
                if request.column_name == "field" {
                    if new_value.is_empty() {
                        return Err(ZqlzError::Driver(
                            "A hash field name cannot be empty".to_string(),
                        ));
                    }
                    self.run_cell_script(
                        key,
                        "if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then return redis.error_reply('CHANGED') end \
                         if ARGV[1] == ARGV[2] then return 1 end \
                         if redis.call('HEXISTS', KEYS[1], ARGV[2]) == 1 then return redis.error_reply('EXISTS') end \
                         local value = redis.call('HGET', KEYS[1], ARGV[1]) \
                         redis.call('HDEL', KEYS[1], ARGV[1]) \
                         redis.call('HSET', KEYS[1], ARGV[2], value) return 1",
                        &[field.as_bytes(), new_value.as_bytes()],
                    )
                    .await
                    .map_err(|error| Self::field_exists_error(error, &new_value))?;
                } else {
                    let expected = original(1).unwrap_or_default();
                    self.run_cell_script(
                        key,
                        "local current = redis.call('HGET', KEYS[1], ARGV[1]) \
                         if current == false or current ~= ARGV[2] then return redis.error_reply('CHANGED') end \
                         redis.call('HSET', KEYS[1], ARGV[1], ARGV[3]) return 1",
                        &[field.as_bytes(), expected.as_bytes(), new_bytes.as_slice()],
                    )
                    .await?;
                }
            }
            KeyValueKind::List => {
                let index = original(0)
                    .ok_or_else(|| ZqlzError::Driver("No list index selected".to_string()))?;
                let expected = original(1).unwrap_or_default();
                self.run_cell_script(
                    key,
                    "local current = redis.call('LINDEX', KEYS[1], ARGV[1]) \
                     if current == false or current ~= ARGV[2] then return redis.error_reply('CHANGED') end \
                     redis.call('LSET', KEYS[1], ARGV[1], ARGV[3]) return 1",
                    &[index.as_bytes(), expected.as_bytes(), new_bytes.as_slice()],
                )
                .await?;
            }
            KeyValueKind::ZSet if request.column_name == "score" => {
                let member = original(0).ok_or_else(|| {
                    ZqlzError::Driver("No sorted-set member selected".to_string())
                })?;
                self.run_cell_script(
                    key,
                    "if redis.call('ZSCORE', KEYS[1], ARGV[1]) == false then return redis.error_reply('CHANGED') end \
                     redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1]) return 1",
                    &[member.as_bytes(), new_value.trim().as_bytes()],
                )
                .await?;
            }
            KeyValueKind::Set => {
                return Err(ZqlzError::Driver(
                    "Set members cannot be updated directly".to_string(),
                ));
            }
            other => {
                return Err(ZqlzError::Driver(format!(
                    "Update not supported for key type {}",
                    other.as_str()
                )));
            }
        }

        Ok(())
    }

    async fn key_digest(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(match self
            .run_redis_command("DUMP", |command| {
                command.arg(key);
            })
            .await?
        {
            redis::Value::BulkString(bytes) => Some(bytes),
            _ => None,
        })
    }

    async fn delete_keys(&self, request: KeyValueDeleteRequest) -> Result<KeyValueDeleteOutcome> {
        let mut outcome = KeyValueDeleteOutcome::default();
        for key_name in request.key_names {
            let result = match self
                .run_redis_int_command("DEL", |command| {
                    command.arg(&key_name);
                })
                .await
            {
                Ok(0) => Err("key does not exist".to_string()),
                Ok(_) => Ok(()),
                Err(error) => Err(error.to_string()),
            };
            match result {
                Ok(()) => outcome.deleted_key_names.push(key_name),
                Err(error) => {
                    outcome.errors.push(format!("'{}': {}", key_name, error));
                    if !request.continue_on_error {
                        return Ok(outcome);
                    }
                }
            }
        }
        Ok(outcome)
    }
}

impl std::fmt::Debug for RedisConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisConnection")
            .field("database", &self.database())
            .field("closed", &self.closed.load(Ordering::SeqCst))
            .finish()
    }
}
