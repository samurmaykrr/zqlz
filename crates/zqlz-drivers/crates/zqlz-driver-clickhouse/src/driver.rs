//! ClickHouse driver implementation

use async_trait::async_trait;
use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use uuid::Uuid;
use zqlz_schema_engine::{DefaultDialect, SchemaEngine};

use crate::schema::ClickHouseCatalog;
use zqlz_core::{
    AffectedRowCountFidelity, ColumnMeta, CommentStyles, Connection, ConnectionConfig,
    ConnectionField, ConnectionFieldSchema, ConnectionScope, DataTypeCategory, DataTypeInfo,
    DatabaseDriver, DialectBundle, DialectInfo, DriverCapabilities, DropTableOptions,
    DropTriggerOptions, DropViewOptions, ExplainConfig, ExplainParserKind, FunctionCategory,
    KeywordCategory, KeywordInfo, ObjectKindSupport, QueryResult, ResolvedConnectionScope, Result,
    Row, SqlFunctionInfo, SqlObjectName, StatementResult, TableOptionDef, TableOptionType,
    Transaction, Value, ZqlzError, dialect_bundle_from_legacy_info,
};

const CONFIG_TOML: &str = include_str!("../dialect/config.toml");

/// Object kinds ClickHouse actually lists: tables, views (materialized views
/// only surface inside `list_views` today), and data types. Trigger, function,
/// and procedure listings are stubs.
pub(crate) const OBJECT_KINDS: ObjectKindSupport = ObjectKindSupport {
    tables: true,
    views: true,
    materialized_views: false,
    functions: false,
    procedures: false,
    triggers: false,
    sequences: false,
    types: true,
    events: false,
    domains: false,
    extensions: false,
};

fn get_dialect_bundle() -> &'static DialectBundle {
    static BUNDLE: OnceLock<DialectBundle> = OnceLock::new();
    BUNDLE.get_or_init(|| {
        dialect_bundle_from_legacy_info(CONFIG_TOML, &clickhouse_dialect(), "ClickHouse")
    })
}

fn value_to_clickhouse_param(value: &Value) -> serde_json::Value {
    value.to_json_value()
}

/// Substitute `?` placeholders with escaped SQL literals (ClickHouse's HTTP
/// interface does not accept the crate's JSON-rendered bind parameters).
fn render_clickhouse_sql(sql: &str, params: &[Value]) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut params = params.iter();
    for ch in sql.chars() {
        if ch == '?'
            && let Some(param) = params.next()
        {
            out.push_str(&clickhouse_literal(param));
            continue;
        }
        out.push(ch);
    }
    out
}

fn clickhouse_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Int8(i) => i.to_string(),
        Value::Int16(i) => i.to_string(),
        Value::Int32(i) => i.to_string(),
        Value::Int64(i) => i.to_string(),
        Value::Float32(f) => f.to_string(),
        Value::Float64(f) => f.to_string(),
        Value::String(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'")),
        other => format!(
            "'{}'",
            other.to_string().replace('\\', "\\\\").replace('\'', "\\'")
        ),
    }
}

/// ClickHouse database driver
///
/// ClickHouse is a column-oriented OLAP database designed for real-time analytics.
/// It excels at aggregating large volumes of data quickly and supports
/// distributed query processing.
pub struct ClickHouseDriver;

impl ClickHouseDriver {
    /// Create a new ClickHouse driver instance
    pub fn new() -> Self {
        tracing::debug!("ClickHouse driver initialized");
        Self
    }
}

impl Default for ClickHouseDriver {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DatabaseDriver for ClickHouseDriver {
    fn id(&self) -> &'static str {
        "clickhouse"
    }

    fn name(&self) -> &'static str {
        "clickhouse"
    }

    fn display_name(&self) -> &'static str {
        "ClickHouse"
    }

    fn version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    fn default_port(&self) -> Option<u16> {
        Some(8123) // HTTP interface default port
    }

    fn icon_name(&self) -> &'static str {
        "clickhouse"
    }

    fn dialect_info(&self) -> DialectInfo {
        clickhouse_dialect()
    }

    fn dialect_bundle(&self) -> Option<&'static DialectBundle> {
        Some(get_dialect_bundle())
    }

    fn capabilities(&self) -> DriverCapabilities {
        DriverCapabilities {
            supports_transactions: false, // ClickHouse has limited transaction support
            supports_savepoints: false,
            supports_prepared_statements: true,
            supports_multiple_statements: true,
            supports_returning: false, // No RETURNING clause
            supports_upsert: true,     // Has INSERT...ON CONFLICT syntax with ReplacingMergeTree
            supports_window_functions: true,
            supports_cte: true,
            supports_json: true,
            supports_full_text_search: true, // Full-text search functions
            supports_stored_procedures: false, // No stored procedures
            // A database *is* the namespace, so there is no schema level inside
            // one (NamespaceModel::DatabasesOnly).
            supports_schemas: false,
            supports_multiple_databases: true,
            supports_streaming: true, // Streaming inserts
            supports_cancellation: true,
            supports_explain: true,
            supports_foreign_keys: false, // No foreign keys
            supports_views: true,         // Regular and materialized views
            supports_triggers: false,     // No triggers
            supports_ssl: true,           // TLS support
            max_identifier_length: Some(255),
            max_parameters: None,
        }
    }

    fn object_kinds(&self) -> ObjectKindSupport {
        OBJECT_KINDS
    }

    fn default_schema_name(&self) -> Option<&'static str> {
        None
    }

    #[tracing::instrument(skip(self, config), fields(host = config.get_string("host").as_deref()))]
    async fn connect(&self, config: &ConnectionConfig) -> Result<Arc<dyn Connection>> {
        tracing::debug!("connecting to ClickHouse");

        let host = config
            .get_string("host")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "localhost".to_string());
        let port = if config.port > 0 { config.port } else { 8123 };
        let database = config
            .database
            .clone()
            .unwrap_or_else(|| "default".to_string());
        let username = config
            .username
            .clone()
            .unwrap_or_else(|| "default".to_string());
        let password = config.password.clone().unwrap_or_default();
        let use_ssl = config
            .params
            .get("ssl")
            .map(|s| s == "true" || s == "1")
            .unwrap_or(false);

        let url = clickhouse_base_url(&host, port, use_ssl);

        let client = clickhouse::Client::default()
            .with_url(&url)
            .with_user(&username)
            .with_password(&password)
            .with_database(&database)
            // The crate's default LZ4 framing fails on connect against ClickHouse
            // 26.9 ("decompression error: incorrect magic number").
            .with_compression(clickhouse::Compression::None)
            // The server quotes UInt64 values in JSON output by default, which
            // turns row counts and byte sizes into strings.
            .with_option("output_format_json_quote_64bit_integers", "0");

        // Test the connection
        let test_client = client.clone();
        let test_result = run_on_clickhouse_runtime(async move {
            Ok(test_client.query("SELECT 1").fetch_one::<u8>().await)
        })
        .await?;

        if let Err(e) = test_result {
            return Err(ZqlzError::Driver(format!(
                "Failed to connect to ClickHouse: {}",
                e
            )));
        }

        tracing::debug!("ClickHouse connection established");
        Ok(Arc::new(ClickHouseConnection::new(client, database)))
    }

    #[tracing::instrument(skip(self, config))]
    async fn test_connection(&self, config: &ConnectionConfig) -> Result<()> {
        tracing::debug!("testing ClickHouse connection");
        let conn = self.connect(config).await?;
        conn.execute("SELECT 1", &[]).await?;
        Ok(())
    }

    fn build_connection_string(&self, config: &ConnectionConfig) -> String {
        let host = config
            .get_string("host")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "localhost".to_string());
        let port = if config.port > 0 { config.port } else { 8123 };
        let database = config
            .database
            .clone()
            .unwrap_or_else(|| "default".to_string());
        let username = config
            .username
            .clone()
            .unwrap_or_else(|| "default".to_string());
        let password = config.password.clone().unwrap_or_default();
        let use_ssl = config
            .params
            .get("ssl")
            .map(|s| s == "true" || s == "1")
            .unwrap_or(false);

        build_connection_url(&host, port, &database, &username, &password, use_ssl)
    }

    fn connection_string_help(&self) -> &'static str {
        "ClickHouse connection parameters: host, port (default: 8123), database, username, password, ssl (true/false)"
    }

    fn connection_field_schema(&self) -> ConnectionFieldSchema {
        ConnectionFieldSchema {
            title: Cow::Borrowed("ClickHouse Connection"),
            fields: vec![
                ConnectionField::text("host", "Host")
                    .placeholder("localhost")
                    .default_value("localhost")
                    .required()
                    .width(0.7)
                    .row_group(1),
                ConnectionField::number("port", "Port")
                    .placeholder("8123")
                    .default_value("8123")
                    .help_text("HTTP interface port")
                    .width(0.3)
                    .row_group(1),
                ConnectionField::text("database", "Database")
                    .placeholder("default")
                    .default_value("default"),
                ConnectionField::text("username", "Username")
                    .placeholder("default")
                    .default_value("default")
                    .width(0.5)
                    .row_group(2),
                ConnectionField::password("password", "Password")
                    .width(0.5)
                    .row_group(2),
                ConnectionField::boolean("ssl", "Use SSL/TLS").help_text("Enable HTTPS connection"),
            ],
        }
    }
}

/// Build a human-readable ClickHouse connection string (used for display/help).
///
/// NOTE: this is NOT what the `clickhouse` client receives — the client needs
/// only the `protocol://host:port` base (see [`clickhouse_base_url`]), because
/// it sets user/password/database through dedicated builder methods.
fn build_connection_url(
    host: &str,
    port: u16,
    database: &str,
    username: &str,
    password: &str,
    use_ssl: bool,
) -> String {
    let protocol = if use_ssl { "https" } else { "http" };

    if password.is_empty() && username == "default" {
        format!("{}://{}:{}/{}", protocol, host, port, database)
    } else if password.is_empty() {
        format!("{}://{}@{}:{}/{}", protocol, username, host, port, database)
    } else {
        format!(
            "{}://{}:{}@{}:{}/{}",
            protocol, username, password, host, port, database
        )
    }
}

/// Base URL the `clickhouse` client expects for `with_url`: just the endpoint,
/// with no credentials or database path.
fn clickhouse_base_url(host: &str, port: u16, use_ssl: bool) -> String {
    let protocol = if use_ssl { "https" } else { "http" };
    format!("{protocol}://{host}:{port}")
}

/// ClickHouse connection wrapper implementing the Connection trait
pub struct ClickHouseConnection {
    client: clickhouse::Client,
    database: String,
    closed: AtomicBool,
    pub(crate) schema_engine: SchemaEngine,
}

impl ClickHouseConnection {
    /// Create a new ClickHouse connection wrapper
    pub fn new(client: clickhouse::Client, database: String) -> Self {
        let schema_engine = SchemaEngine::new(
            Arc::new(ClickHouseCatalog::new(client.clone(), database.clone())),
            Arc::new(DefaultDialect),
        );
        Self {
            client,
            database,
            closed: AtomicBool::new(false),
            schema_engine,
        }
    }

    /// Get the database name
    pub fn database(&self) -> &str {
        &self.database
    }

    fn ensure_not_closed(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(ZqlzError::Driver("Connection is closed".to_string()));
        }
        Ok(())
    }
}

#[async_trait]
impl Connection for ClickHouseConnection {
    fn driver_name(&self) -> &str {
        "clickhouse"
    }

    fn dialect_id(&self) -> Option<&'static str> {
        Some("clickhouse")
    }

    fn object_replace_capabilities(&self) -> zqlz_core::ObjectReplaceCapabilities {
        use zqlz_core::{ObjectType, ReplaceForm};
        zqlz_core::ObjectReplaceCapabilities::new(false)
            .with(&[ObjectType::View], ReplaceForm::OrReplace)
    }

    fn connected_database(&self) -> Option<String> {
        Some(self.database.clone())
    }

    fn table_sql_name(&self, table: &zqlz_core::TableRef) -> zqlz_core::SqlObjectName {
        // The database is the namespace; a ref from a database node carries it
        // as `database` alone.
        zqlz_core::SqlObjectName {
            namespace: table.schema.clone().or_else(|| table.database.clone()),
            name: table.name.clone(),
        }
    }

    // `execute` reports a hardcoded zero because the HTTP interface returns no
    // row count, so the value must never be read as "no row matched".
    fn affected_row_count_fidelity(&self) -> AffectedRowCountFidelity {
        AffectedRowCountFidelity::Unavailable
    }

    async fn resolve_scope(&self, scope: ConnectionScope) -> Result<ResolvedConnectionScope> {
        let mut resolved = ResolvedConnectionScope::default_scope();
        resolved.requested_scope = scope.clone();

        match scope {
            ConnectionScope::Default => {
                resolved.normalized_scope = ConnectionScope::Default;
                resolved.effective_database = Some(self.database.clone());
                resolved.effective_namespace = Some(self.database.clone());
                resolved.introspection_scope = Some(self.database.clone());
            }
            ConnectionScope::Database(database_name)
            | ConnectionScope::Namespace(database_name) => {
                let database_name = database_name.trim().to_string();
                resolved.normalized_scope = ConnectionScope::Database(database_name.clone());
                resolved.effective_database = Some(database_name.clone());
                resolved.effective_namespace = Some(database_name.clone());
                resolved.introspection_scope = Some(database_name);
            }
            ConnectionScope::KeyValueDatabase(index) => {
                resolved.normalized_scope = ConnectionScope::KeyValueDatabase(index);
            }
        }

        Ok(resolved)
    }

    async fn current_database_name(&self) -> Result<Option<String>> {
        Ok(Some(self.database.clone()))
    }

    async fn current_namespace_name(&self) -> Result<Option<String>> {
        Ok(Some(self.database.clone()))
    }

    fn explain_config(&self) -> ExplainConfig {
        clickhouse_explain_config()
    }

    fn explain_parser_kind(&self) -> ExplainParserKind {
        ExplainParserKind::Raw
    }

    fn rename_table_sql(&self, table_name: &SqlObjectName, new_table_name: &str) -> Result<String> {
        Ok(format!(
            "RENAME TABLE {} TO {}",
            self.render_qualified_name(table_name),
            self.quote_identifier(new_table_name)
        ))
    }

    fn drop_table_sql(
        &self,
        table_name: &SqlObjectName,
        options: DropTableOptions,
    ) -> Result<String> {
        let mut sql = String::from("DROP TABLE");
        if options.if_exists {
            sql.push_str(" IF EXISTS");
        }
        sql.push(' ');
        sql.push_str(&self.render_qualified_name(table_name));
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "ClickHouse does not support DROP TABLE ... CASCADE".to_string(),
            ));
        }
        Ok(sql)
    }

    fn drop_view_sql(&self, view_name: &SqlObjectName, options: DropViewOptions) -> Result<String> {
        let mut sql = String::from("DROP VIEW");
        if options.if_exists {
            sql.push_str(" IF EXISTS");
        }
        sql.push(' ');
        sql.push_str(&self.render_qualified_name(view_name));
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "ClickHouse does not support DROP VIEW ... CASCADE".to_string(),
            ));
        }
        Ok(sql)
    }

    fn drop_trigger_sql(
        &self,
        _trigger_name: &SqlObjectName,
        _table_name: Option<&SqlObjectName>,
        _options: DropTriggerOptions,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "ClickHouse does not support triggers".to_string(),
        ))
    }

    fn truncate_table_sql(&self, table_name: &SqlObjectName) -> Result<String> {
        Ok(format!(
            "TRUNCATE TABLE {}",
            self.render_qualified_name(table_name)
        ))
    }

    fn duplicate_table_sql(
        &self,
        source_table_name: &SqlObjectName,
        new_table_name: &SqlObjectName,
    ) -> Result<String> {
        Ok(format!(
            "CREATE TABLE {} AS SELECT * FROM {}",
            self.render_qualified_name(new_table_name),
            self.render_qualified_name(source_table_name)
        ))
    }

    fn clear_table_sql(&self, table_name: &SqlObjectName) -> Result<String> {
        Ok(format!(
            "DELETE FROM {}",
            self.render_qualified_name(table_name)
        ))
    }

    fn table_has_rows_sql(&self, table_name: &SqlObjectName) -> Result<String> {
        Ok(format!(
            "SELECT 1 FROM {} LIMIT 1",
            self.render_qualified_name(table_name)
        ))
    }

    fn select_rows_sql(
        &self,
        table_name: &SqlObjectName,
        projected_columns: &[String],
        where_clause_sql: Option<&str>,
    ) -> Result<String> {
        let projection = if projected_columns.is_empty() {
            "*".to_string()
        } else {
            projected_columns
                .iter()
                .map(|column| self.quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", ")
        };

        let mut sql = format!(
            "SELECT {} FROM {}",
            projection,
            self.render_qualified_name(table_name)
        );

        if let Some(where_clause_sql) = where_clause_sql {
            sql.push_str(" WHERE ");
            sql.push_str(where_clause_sql);
        }

        Ok(sql)
    }

    fn select_distinct_rows_sql(
        &self,
        table_name: &SqlObjectName,
        projected_columns: &[String],
        where_clause_sql: Option<&str>,
        order_by_columns: &[String],
        limit: u64,
    ) -> Result<String> {
        let mut sql = format!(
            "SELECT DISTINCT {} FROM {}",
            projected_columns
                .iter()
                .map(|column| self.quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", "),
            self.render_qualified_name(table_name)
        );

        if let Some(where_clause_sql) = where_clause_sql {
            sql.push_str(" WHERE ");
            sql.push_str(where_clause_sql);
        }

        if !order_by_columns.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(
                &order_by_columns
                    .iter()
                    .map(|column| self.quote_identifier(column))
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }

        sql.push_str(&format!(" LIMIT {}", limit));
        Ok(sql)
    }

    fn insert_row_sql(
        &self,
        table_name: &SqlObjectName,
        column_names: &[String],
        value_count: usize,
    ) -> Result<String> {
        let placeholders = (0..value_count)
            .map(|index| self.format_bind_placeholder(index))
            .collect::<Vec<_>>()
            .join(", ");
        let columns = column_names
            .iter()
            .map(|column| self.quote_identifier(column))
            .collect::<Vec<_>>()
            .join(", ");

        Ok(format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.render_qualified_name(table_name),
            columns,
            placeholders
        ))
    }

    fn performance_metrics_query_sql(&self) -> Result<String> {
        Ok(r#"
        SELECT
            (SELECT sum(value) FROM system.events WHERE event = 'Query') as total_queries,
            (SELECT sum(value) FROM system.events WHERE event = 'SelectQuery') as select_queries,
            (SELECT sum(value) FROM system.events WHERE event = 'InsertQuery') as insert_queries
        "#
        .to_string())
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        self.ensure_not_closed()?;
        let start = std::time::Instant::now();

        let client = self.client.clone();
        let sql = sql.to_string();
        let params = params.to_vec();
        run_on_clickhouse_runtime(async move {
            let mut query = client.query(&sql);
            for param in &params {
                query = query.bind(value_to_clickhouse_param(param));
            }

            query
                .execute()
                .await
                .map_err(|e| ZqlzError::Driver(format!("Execute failed: {}", e)))
        })
        .await?;

        tracing::debug!(
            duration_ms = start.elapsed().as_millis() as u64,
            "execute completed"
        );

        Ok(StatementResult {
            is_query: false,
            result: None,
            affected_rows: 0,
            error: None,
        })
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        run_clickhouse_query(&self.client, sql, params).await
    }

    async fn begin_transaction(&self) -> Result<Box<dyn Transaction>> {
        self.ensure_not_closed()?;
        Err(ZqlzError::NotSupported(
            "ClickHouse has limited transaction support. Use MergeTree tables with ReplacingMergeTree for data consistency.".into(),
        ))
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        tracing::debug!("ClickHouse connection closed");
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn as_schema_introspection(&self) -> Option<&dyn zqlz_core::SchemaIntrospection> {
        Some(self)
    }
}

/// Execute a query against a shared ClickHouse client and collect the result.
/// Shared by `ClickHouseConnection` and the schema-introspection adapter.
pub(crate) async fn run_clickhouse_query(
    client: &clickhouse::Client,
    sql: &str,
    params: &[Value],
) -> Result<QueryResult> {
    let client = client.clone();
    let sql = sql.to_string();
    let params = params.to_vec();
    run_on_clickhouse_runtime(async move { fetch_clickhouse_query(&client, &sql, &params).await })
        .await
}

/// The clickhouse crate drives hyper on Tokio, but the app polls drivers on
/// its own executor, so every network call runs on this runtime instead.
fn get_clickhouse_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("zqlz-clickhouse-runtime")
            .build()
            .expect("Failed to create Tokio runtime for ClickHouse driver")
    })
}

async fn run_on_clickhouse_runtime<T, F>(future: F) -> Result<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    get_clickhouse_runtime()
        .spawn(future)
        .await
        .map_err(|error| {
            ZqlzError::Connection(format!("ClickHouse runtime task failed: {}", error))
        })?
}

async fn fetch_clickhouse_query(
    client: &clickhouse::Client,
    sql: &str,
    params: &[Value],
) -> Result<QueryResult> {
    let start = std::time::Instant::now();

    // The clickhouse crate's `?` bind renders our serde_json params as JSON
    // literals (e.g. a string becomes `"x"` instead of `'x'`), which the server
    // rejects. Inline the parameters as escaped SQL literals instead.
    let rendered = if params.is_empty() {
        std::borrow::Cow::Borrowed(sql)
    } else {
        std::borrow::Cow::Owned(render_clickhouse_sql(sql, params))
    };
    let query = client.query(&rendered);

    // `JSONCompactEachRowWithNames` returns the column names (in SELECT order) on
    // the first line and each row as an ordered value array, so positional
    // access in the introspection code is reliable. Plain `JSONEachRow` emits
    // objects whose key order is not preserved through serde_json.
    let mut cursor = query
        .fetch_bytes("JSONCompactEachRowWithNames")
        .map_err(|e| ZqlzError::Driver(format!("Query failed: {}", e)))?;

    let mut all_bytes = Vec::new();
    while let Some(chunk) = cursor
        .next()
        .await
        .map_err(|e| ZqlzError::Driver(format!("Failed to read query result: {}", e)))?
    {
        all_bytes.extend_from_slice(&chunk);
    }

    let content = String::from_utf8_lossy(&all_bytes);
    let mut lines = content.lines().filter(|line| !line.trim().is_empty());

    let column_names: Vec<String> = lines
        .next()
        .and_then(|line| serde_json::from_str::<Vec<String>>(line).ok())
        .unwrap_or_default();

    let columns: Vec<ColumnMeta> = column_names
        .iter()
        .enumerate()
        .map(|(idx, name)| ColumnMeta {
            name: name.clone(),
            data_type: "String".to_string(),
            nullable: true,
            ordinal: idx,
            max_length: None,
            precision: None,
            scale: None,
            auto_increment: false,
            default_value: None,
            comment: None,
            enum_values: None,
        })
        .collect();

    let rows: Vec<Row> = lines
        .filter_map(|line| serde_json::from_str::<Vec<serde_json::Value>>(line).ok())
        .map(|array| {
            let values: Vec<Value> = array.iter().map(json_to_value).collect();
            Row::new(column_names.clone(), values)
        })
        .collect();

    let execution_time_ms = start.elapsed().as_millis() as u64;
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

/// Convert a JSON value to a zqlz-core Value
#[doc(hidden)]
pub fn json_to_value(json: &serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int64(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float64(f)
            } else {
                Value::String(n.to_string())
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Array(arr) => {
            // Convert array to JSON string
            Value::String(serde_json::to_string(arr).unwrap_or_default())
        }
        serde_json::Value::Object(obj) => {
            // Convert object to JSON string
            Value::String(serde_json::to_string(obj).unwrap_or_default())
        }
    }
}

impl std::fmt::Debug for ClickHouseConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseConnection")
            .field("database", &self.database)
            .field("closed", &self.closed.load(Ordering::SeqCst))
            .finish()
    }
}

/// Create ClickHouse dialect information
pub fn clickhouse_dialect() -> DialectInfo {
    DialectInfo {
        id: Cow::Borrowed("clickhouse"),
        display_name: Cow::Borrowed("ClickHouse SQL"),
        keywords: clickhouse_keywords(),
        functions: clickhouse_functions(),
        data_types: clickhouse_data_types(),
        table_options: clickhouse_table_options(),
        auto_increment: None, // ClickHouse doesn't have auto-increment in the traditional sense
        identifier_quote: '`', // ClickHouse uses backticks
        string_quote: '\'',
        case_sensitive_identifiers: true,
        statement_terminator: ';',
        comment_styles: CommentStyles::sql_standard(),
        explain_config: clickhouse_explain_config(),
    }
}

fn clickhouse_explain_config() -> ExplainConfig {
    ExplainConfig {
        explain_format: Cow::Borrowed("EXPLAIN {sql}"),
        query_plan_format: Some(Cow::Borrowed("EXPLAIN json = 1, indexes = 1 {sql}")),
        analyze_format: Some(Cow::Borrowed("EXPLAIN ANALYZE {sql}")),
        explain_description: Cow::Borrowed("Shows query execution plan"),
        query_plan_description: Some(Cow::Borrowed("Shows detailed execution plan")),
        analyze_is_safe: false, // EXPLAIN ANALYZE actually executes the query
    }
}

fn clickhouse_table_options() -> Vec<TableOptionDef> {
    vec![
        TableOptionDef {
            key: Cow::Borrowed("engine"),
            label: Cow::Borrowed("ENGINE"),
            option_type: TableOptionType::Choice,
            default_value: Some(Cow::Borrowed("MergeTree")),
            description: Some(Cow::Borrowed(
                "Table engine determining storage and query semantics",
            )),
            choices: vec![
                Cow::Borrowed("MergeTree"),
                Cow::Borrowed("ReplacingMergeTree"),
                Cow::Borrowed("SummingMergeTree"),
                Cow::Borrowed("AggregatingMergeTree"),
                Cow::Borrowed("CollapsingMergeTree"),
                Cow::Borrowed("VersionedCollapsingMergeTree"),
                Cow::Borrowed("Log"),
                Cow::Borrowed("TinyLog"),
                Cow::Borrowed("StripeLog"),
                Cow::Borrowed("Memory"),
                Cow::Borrowed("Buffer"),
                Cow::Borrowed("Distributed"),
            ],
        },
        TableOptionDef {
            key: Cow::Borrowed("order_by"),
            label: Cow::Borrowed("ORDER BY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed("Primary key columns for MergeTree tables")),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("partition_by"),
            label: Cow::Borrowed("PARTITION BY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed(
                "Partitioning expression for data organization",
            )),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("primary_key"),
            label: Cow::Borrowed("PRIMARY KEY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed("Primary key (subset of ORDER BY)")),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("sample_by"),
            label: Cow::Borrowed("SAMPLE BY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed("Expression for sampling queries")),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("ttl"),
            label: Cow::Borrowed("TTL"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed(
                "Time-to-live rule for automatic data deletion",
            )),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("settings"),
            label: Cow::Borrowed("SETTINGS"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed("Additional table settings")),
            choices: vec![],
        },
    ]
}

fn clickhouse_keywords() -> Vec<KeywordInfo> {
    vec![
        // DQL
        KeywordInfo::new("SELECT", KeywordCategory::Dql),
        KeywordInfo::new("FROM", KeywordCategory::Dql),
        KeywordInfo::new("WHERE", KeywordCategory::Dql),
        KeywordInfo::new("DISTINCT", KeywordCategory::Dql),
        KeywordInfo::new("ALL", KeywordCategory::Dql),
        KeywordInfo::new("FINAL", KeywordCategory::Dql), // ClickHouse-specific
        KeywordInfo::new("SAMPLE", KeywordCategory::Dql), // ClickHouse-specific
        KeywordInfo::new("PREWHERE", KeywordCategory::Dql), // ClickHouse-specific
        // DML
        KeywordInfo::new("INSERT", KeywordCategory::Dml),
        KeywordInfo::new("UPDATE", KeywordCategory::Dml),
        KeywordInfo::new("DELETE", KeywordCategory::Dml),
        KeywordInfo::new("ALTER", KeywordCategory::Dml),
        // DDL
        KeywordInfo::new("CREATE", KeywordCategory::Ddl),
        KeywordInfo::new("DROP", KeywordCategory::Ddl),
        KeywordInfo::new("TRUNCATE", KeywordCategory::Ddl),
        KeywordInfo::new("RENAME", KeywordCategory::Ddl),
        KeywordInfo::new("ATTACH", KeywordCategory::Ddl),
        KeywordInfo::new("DETACH", KeywordCategory::Ddl),
        KeywordInfo::new("OPTIMIZE", KeywordCategory::Ddl), // ClickHouse-specific
        // Clauses
        KeywordInfo::new("JOIN", KeywordCategory::Clause),
        KeywordInfo::new("INNER", KeywordCategory::Clause),
        KeywordInfo::new("LEFT", KeywordCategory::Clause),
        KeywordInfo::new("RIGHT", KeywordCategory::Clause),
        KeywordInfo::new("OUTER", KeywordCategory::Clause),
        KeywordInfo::new("CROSS", KeywordCategory::Clause),
        KeywordInfo::new("FULL", KeywordCategory::Clause),
        KeywordInfo::new("GLOBAL", KeywordCategory::Clause), // ClickHouse-specific
        KeywordInfo::new("ANY", KeywordCategory::Clause),    // ClickHouse-specific
        KeywordInfo::new("ASOF", KeywordCategory::Clause),   // ClickHouse-specific
        KeywordInfo::new("ON", KeywordCategory::Clause),
        KeywordInfo::new("USING", KeywordCategory::Clause),
        KeywordInfo::new("GROUP", KeywordCategory::Clause),
        KeywordInfo::new("BY", KeywordCategory::Clause),
        KeywordInfo::new("HAVING", KeywordCategory::Clause),
        KeywordInfo::new("ORDER", KeywordCategory::Clause),
        KeywordInfo::new("LIMIT", KeywordCategory::Clause),
        KeywordInfo::new("OFFSET", KeywordCategory::Clause),
        KeywordInfo::new("WITH", KeywordCategory::Clause),
        KeywordInfo::new("AS", KeywordCategory::Clause),
        KeywordInfo::new("OVER", KeywordCategory::Clause),
        KeywordInfo::new("PARTITION", KeywordCategory::Clause),
        KeywordInfo::new("WINDOW", KeywordCategory::Clause),
        KeywordInfo::new("UNION", KeywordCategory::Clause),
        KeywordInfo::new("INTERSECT", KeywordCategory::Clause),
        KeywordInfo::new("EXCEPT", KeywordCategory::Clause),
        KeywordInfo::new("FORMAT", KeywordCategory::Clause), // ClickHouse-specific
        KeywordInfo::new("INTO", KeywordCategory::Clause),
        KeywordInfo::new("OUTFILE", KeywordCategory::Clause), // ClickHouse-specific
        // Operators
        KeywordInfo::new("AND", KeywordCategory::Operator),
        KeywordInfo::new("OR", KeywordCategory::Operator),
        KeywordInfo::new("NOT", KeywordCategory::Operator),
        KeywordInfo::new("IN", KeywordCategory::Operator),
        KeywordInfo::new("LIKE", KeywordCategory::Operator),
        KeywordInfo::new("ILIKE", KeywordCategory::Operator),
        KeywordInfo::new("BETWEEN", KeywordCategory::Operator),
        KeywordInfo::new("EXISTS", KeywordCategory::Operator),
        KeywordInfo::new("IS", KeywordCategory::Operator),
        KeywordInfo::new("NULL", KeywordCategory::Operator),
        KeywordInfo::new("GLOBAL", KeywordCategory::Operator), // ClickHouse GLOBAL IN
        // ClickHouse-specific
        KeywordInfo::with_desc(
            "ENGINE",
            KeywordCategory::DatabaseSpecific,
            "Table engine specification",
        ),
        KeywordInfo::with_desc(
            "MergeTree",
            KeywordCategory::DatabaseSpecific,
            "MergeTree family table engine",
        ),
        KeywordInfo::with_desc(
            "ReplacingMergeTree",
            KeywordCategory::DatabaseSpecific,
            "MergeTree with row deduplication",
        ),
        KeywordInfo::with_desc(
            "SummingMergeTree",
            KeywordCategory::DatabaseSpecific,
            "MergeTree with automatic sum on merge",
        ),
        KeywordInfo::with_desc(
            "AggregatingMergeTree",
            KeywordCategory::DatabaseSpecific,
            "MergeTree with custom aggregation",
        ),
        KeywordInfo::with_desc(
            "CollapsingMergeTree",
            KeywordCategory::DatabaseSpecific,
            "MergeTree with row collapsing",
        ),
        KeywordInfo::with_desc(
            "VersionedCollapsingMergeTree",
            KeywordCategory::DatabaseSpecific,
            "CollapsingMergeTree with versioning",
        ),
        KeywordInfo::with_desc(
            "Distributed",
            KeywordCategory::DatabaseSpecific,
            "Distributed table engine",
        ),
        KeywordInfo::with_desc(
            "MaterializedView",
            KeywordCategory::DatabaseSpecific,
            "Materialized view engine",
        ),
        KeywordInfo::with_desc(
            "Kafka",
            KeywordCategory::DatabaseSpecific,
            "Kafka table engine",
        ),
        KeywordInfo::with_desc(
            "Buffer",
            KeywordCategory::DatabaseSpecific,
            "Buffer table engine",
        ),
        KeywordInfo::with_desc(
            "Memory",
            KeywordCategory::DatabaseSpecific,
            "In-memory table engine",
        ),
        KeywordInfo::with_desc(
            "Log",
            KeywordCategory::DatabaseSpecific,
            "Log family table engine",
        ),
        KeywordInfo::with_desc(
            "SYSTEM",
            KeywordCategory::DatabaseSpecific,
            "System commands",
        ),
        KeywordInfo::with_desc(
            "SETTINGS",
            KeywordCategory::DatabaseSpecific,
            "Query settings",
        ),
        KeywordInfo::with_desc(
            "TTL",
            KeywordCategory::DatabaseSpecific,
            "Time-to-live specification",
        ),
        // DCL
        KeywordInfo::new("GRANT", KeywordCategory::Dcl),
        KeywordInfo::new("REVOKE", KeywordCategory::Dcl),
        KeywordInfo::new("SHOW", KeywordCategory::Dcl),
    ]
}

fn clickhouse_functions() -> Vec<SqlFunctionInfo> {
    vec![
        // Aggregate functions
        SqlFunctionInfo::new("count", FunctionCategory::Aggregate)
            .with_signature("count(expression)"),
        SqlFunctionInfo::new("sum", FunctionCategory::Aggregate).with_signature("sum(expression)"),
        SqlFunctionInfo::new("avg", FunctionCategory::Aggregate).with_signature("avg(expression)"),
        SqlFunctionInfo::new("min", FunctionCategory::Aggregate).with_signature("min(expression)"),
        SqlFunctionInfo::new("max", FunctionCategory::Aggregate).with_signature("max(expression)"),
        SqlFunctionInfo::new("any", FunctionCategory::Aggregate).with_signature("any(expression)"),
        SqlFunctionInfo::new("anyLast", FunctionCategory::Aggregate)
            .with_signature("anyLast(expression)"),
        SqlFunctionInfo::new("argMin", FunctionCategory::Aggregate)
            .with_signature("argMin(arg, val)"),
        SqlFunctionInfo::new("argMax", FunctionCategory::Aggregate)
            .with_signature("argMax(arg, val)"),
        SqlFunctionInfo::new("groupArray", FunctionCategory::Aggregate)
            .with_signature("groupArray(expression)"),
        SqlFunctionInfo::new("groupUniqArray", FunctionCategory::Aggregate)
            .with_signature("groupUniqArray(expression)"),
        SqlFunctionInfo::new("uniq", FunctionCategory::Aggregate)
            .with_signature("uniq(expression)"),
        SqlFunctionInfo::new("uniqExact", FunctionCategory::Aggregate)
            .with_signature("uniqExact(expression)"),
        SqlFunctionInfo::new("uniqCombined", FunctionCategory::Aggregate)
            .with_signature("uniqCombined(expression)"),
        SqlFunctionInfo::new("uniqHLL12", FunctionCategory::Aggregate)
            .with_signature("uniqHLL12(expression)"),
        SqlFunctionInfo::new("quantile", FunctionCategory::Aggregate)
            .with_signature("quantile(level)(expression)"),
        SqlFunctionInfo::new("quantiles", FunctionCategory::Aggregate)
            .with_signature("quantiles(level1, level2, ...)(expression)"),
        SqlFunctionInfo::new("median", FunctionCategory::Aggregate)
            .with_signature("median(expression)"),
        SqlFunctionInfo::new("stddevPop", FunctionCategory::Aggregate)
            .with_signature("stddevPop(expression)"),
        SqlFunctionInfo::new("stddevSamp", FunctionCategory::Aggregate)
            .with_signature("stddevSamp(expression)"),
        SqlFunctionInfo::new("varPop", FunctionCategory::Aggregate)
            .with_signature("varPop(expression)"),
        SqlFunctionInfo::new("varSamp", FunctionCategory::Aggregate)
            .with_signature("varSamp(expression)"),
        SqlFunctionInfo::new("covarPop", FunctionCategory::Aggregate)
            .with_signature("covarPop(x, y)"),
        SqlFunctionInfo::new("covarSamp", FunctionCategory::Aggregate)
            .with_signature("covarSamp(x, y)"),
        SqlFunctionInfo::new("topK", FunctionCategory::Aggregate)
            .with_signature("topK(N)(expression)"),
        SqlFunctionInfo::new("histogram", FunctionCategory::Aggregate)
            .with_signature("histogram(number_of_bins)(expression)"),
        // Window functions
        SqlFunctionInfo::new("row_number", FunctionCategory::Window)
            .with_signature("row_number() OVER (ORDER BY column)"),
        SqlFunctionInfo::new("rank", FunctionCategory::Window)
            .with_signature("rank() OVER (ORDER BY column)"),
        SqlFunctionInfo::new("dense_rank", FunctionCategory::Window)
            .with_signature("dense_rank() OVER (ORDER BY column)"),
        SqlFunctionInfo::new("ntile", FunctionCategory::Window)
            .with_signature("ntile(n) OVER (ORDER BY column)"),
        SqlFunctionInfo::new("lag", FunctionCategory::Window)
            .with_signature("lag(expression, offset, default) OVER (...)"),
        SqlFunctionInfo::new("lead", FunctionCategory::Window)
            .with_signature("lead(expression, offset, default) OVER (...)"),
        SqlFunctionInfo::new("first_value", FunctionCategory::Window)
            .with_signature("first_value(expression) OVER (...)"),
        SqlFunctionInfo::new("last_value", FunctionCategory::Window)
            .with_signature("last_value(expression) OVER (...)"),
        // String functions
        SqlFunctionInfo::new("length", FunctionCategory::String).with_signature("length(string)"),
        SqlFunctionInfo::new("lengthUTF8", FunctionCategory::String)
            .with_signature("lengthUTF8(string)"),
        SqlFunctionInfo::new("lower", FunctionCategory::String).with_signature("lower(string)"),
        SqlFunctionInfo::new("upper", FunctionCategory::String).with_signature("upper(string)"),
        SqlFunctionInfo::new("concat", FunctionCategory::String)
            .with_signature("concat(s1, s2, ...)"),
        SqlFunctionInfo::new("substring", FunctionCategory::String)
            .with_signature("substring(s, offset, length)"),
        SqlFunctionInfo::new("substringUTF8", FunctionCategory::String)
            .with_signature("substringUTF8(s, offset, length)"),
        SqlFunctionInfo::new("trim", FunctionCategory::String).with_signature("trim(string)"),
        SqlFunctionInfo::new("trimLeft", FunctionCategory::String)
            .with_signature("trimLeft(string)"),
        SqlFunctionInfo::new("trimRight", FunctionCategory::String)
            .with_signature("trimRight(string)"),
        SqlFunctionInfo::new("replace", FunctionCategory::String)
            .with_signature("replace(haystack, pattern, replacement)"),
        SqlFunctionInfo::new("replaceAll", FunctionCategory::String)
            .with_signature("replaceAll(haystack, pattern, replacement)"),
        SqlFunctionInfo::new("replaceRegexpAll", FunctionCategory::String)
            .with_signature("replaceRegexpAll(haystack, pattern, replacement)"),
        SqlFunctionInfo::new("splitByChar", FunctionCategory::String)
            .with_signature("splitByChar(separator, s)"),
        SqlFunctionInfo::new("splitByString", FunctionCategory::String)
            .with_signature("splitByString(separator, s)"),
        SqlFunctionInfo::new("format", FunctionCategory::String)
            .with_signature("format(pattern, arg1, arg2, ...)"),
        SqlFunctionInfo::new("reverse", FunctionCategory::String).with_signature("reverse(string)"),
        SqlFunctionInfo::new("position", FunctionCategory::String)
            .with_signature("position(haystack, needle)"),
        SqlFunctionInfo::new("positionUTF8", FunctionCategory::String)
            .with_signature("positionUTF8(haystack, needle)"),
        SqlFunctionInfo::new("match", FunctionCategory::String)
            .with_signature("match(haystack, pattern)"),
        SqlFunctionInfo::new("extract", FunctionCategory::String)
            .with_signature("extract(haystack, pattern)"),
        SqlFunctionInfo::new("extractAll", FunctionCategory::String)
            .with_signature("extractAll(haystack, pattern)"),
        // Numeric functions
        SqlFunctionInfo::new("abs", FunctionCategory::Numeric).with_signature("abs(x)"),
        SqlFunctionInfo::new("ceil", FunctionCategory::Numeric).with_signature("ceil(x)"),
        SqlFunctionInfo::new("floor", FunctionCategory::Numeric).with_signature("floor(x)"),
        SqlFunctionInfo::new("round", FunctionCategory::Numeric).with_signature("round(x, N)"),
        SqlFunctionInfo::new("trunc", FunctionCategory::Numeric).with_signature("trunc(x, N)"),
        SqlFunctionInfo::new("exp", FunctionCategory::Numeric).with_signature("exp(x)"),
        SqlFunctionInfo::new("log", FunctionCategory::Numeric).with_signature("log(x)"),
        SqlFunctionInfo::new("log2", FunctionCategory::Numeric).with_signature("log2(x)"),
        SqlFunctionInfo::new("log10", FunctionCategory::Numeric).with_signature("log10(x)"),
        SqlFunctionInfo::new("sqrt", FunctionCategory::Numeric).with_signature("sqrt(x)"),
        SqlFunctionInfo::new("cbrt", FunctionCategory::Numeric).with_signature("cbrt(x)"),
        SqlFunctionInfo::new("pow", FunctionCategory::Numeric).with_signature("pow(x, y)"),
        SqlFunctionInfo::new("intDiv", FunctionCategory::Numeric).with_signature("intDiv(a, b)"),
        SqlFunctionInfo::new("intDivOrZero", FunctionCategory::Numeric)
            .with_signature("intDivOrZero(a, b)"),
        SqlFunctionInfo::new("modulo", FunctionCategory::Numeric).with_signature("modulo(a, b)"),
        SqlFunctionInfo::new("rand", FunctionCategory::Numeric).with_signature("rand()"),
        SqlFunctionInfo::new("rand64", FunctionCategory::Numeric).with_signature("rand64()"),
        // Date/time functions
        SqlFunctionInfo::new("now", FunctionCategory::DateTime).with_signature("now()"),
        SqlFunctionInfo::new("today", FunctionCategory::DateTime).with_signature("today()"),
        SqlFunctionInfo::new("yesterday", FunctionCategory::DateTime).with_signature("yesterday()"),
        SqlFunctionInfo::new("toYear", FunctionCategory::DateTime).with_signature("toYear(date)"),
        SqlFunctionInfo::new("toMonth", FunctionCategory::DateTime).with_signature("toMonth(date)"),
        SqlFunctionInfo::new("toDayOfMonth", FunctionCategory::DateTime)
            .with_signature("toDayOfMonth(date)"),
        SqlFunctionInfo::new("toDayOfWeek", FunctionCategory::DateTime)
            .with_signature("toDayOfWeek(date)"),
        SqlFunctionInfo::new("toHour", FunctionCategory::DateTime)
            .with_signature("toHour(datetime)"),
        SqlFunctionInfo::new("toMinute", FunctionCategory::DateTime)
            .with_signature("toMinute(datetime)"),
        SqlFunctionInfo::new("toSecond", FunctionCategory::DateTime)
            .with_signature("toSecond(datetime)"),
        SqlFunctionInfo::new("toStartOfYear", FunctionCategory::DateTime)
            .with_signature("toStartOfYear(date)"),
        SqlFunctionInfo::new("toStartOfMonth", FunctionCategory::DateTime)
            .with_signature("toStartOfMonth(date)"),
        SqlFunctionInfo::new("toStartOfWeek", FunctionCategory::DateTime)
            .with_signature("toStartOfWeek(date)"),
        SqlFunctionInfo::new("toStartOfDay", FunctionCategory::DateTime)
            .with_signature("toStartOfDay(datetime)"),
        SqlFunctionInfo::new("toStartOfHour", FunctionCategory::DateTime)
            .with_signature("toStartOfHour(datetime)"),
        SqlFunctionInfo::new("toStartOfMinute", FunctionCategory::DateTime)
            .with_signature("toStartOfMinute(datetime)"),
        SqlFunctionInfo::new("toStartOfInterval", FunctionCategory::DateTime)
            .with_signature("toStartOfInterval(date, INTERVAL x unit)"),
        SqlFunctionInfo::new("dateDiff", FunctionCategory::DateTime)
            .with_signature("dateDiff('unit', start, end)"),
        SqlFunctionInfo::new("dateAdd", FunctionCategory::DateTime)
            .with_signature("dateAdd(unit, value, date)"),
        SqlFunctionInfo::new("dateSub", FunctionCategory::DateTime)
            .with_signature("dateSub(unit, value, date)"),
        SqlFunctionInfo::new("formatDateTime", FunctionCategory::DateTime)
            .with_signature("formatDateTime(datetime, format)"),
        SqlFunctionInfo::new("parseDateTime", FunctionCategory::DateTime)
            .with_signature("parseDateTime(string, format)"),
        SqlFunctionInfo::new("toUnixTimestamp", FunctionCategory::DateTime)
            .with_signature("toUnixTimestamp(datetime)"),
        SqlFunctionInfo::new("fromUnixTimestamp", FunctionCategory::DateTime)
            .with_signature("fromUnixTimestamp(timestamp)"),
        // Type conversion functions
        SqlFunctionInfo::new("toInt8", FunctionCategory::Conversion).with_signature("toInt8(x)"),
        SqlFunctionInfo::new("toInt16", FunctionCategory::Conversion).with_signature("toInt16(x)"),
        SqlFunctionInfo::new("toInt32", FunctionCategory::Conversion).with_signature("toInt32(x)"),
        SqlFunctionInfo::new("toInt64", FunctionCategory::Conversion).with_signature("toInt64(x)"),
        SqlFunctionInfo::new("toUInt8", FunctionCategory::Conversion).with_signature("toUInt8(x)"),
        SqlFunctionInfo::new("toUInt16", FunctionCategory::Conversion)
            .with_signature("toUInt16(x)"),
        SqlFunctionInfo::new("toUInt32", FunctionCategory::Conversion)
            .with_signature("toUInt32(x)"),
        SqlFunctionInfo::new("toUInt64", FunctionCategory::Conversion)
            .with_signature("toUInt64(x)"),
        SqlFunctionInfo::new("toFloat32", FunctionCategory::Conversion)
            .with_signature("toFloat32(x)"),
        SqlFunctionInfo::new("toFloat64", FunctionCategory::Conversion)
            .with_signature("toFloat64(x)"),
        SqlFunctionInfo::new("toDecimal32", FunctionCategory::Conversion)
            .with_signature("toDecimal32(x, scale)"),
        SqlFunctionInfo::new("toDecimal64", FunctionCategory::Conversion)
            .with_signature("toDecimal64(x, scale)"),
        SqlFunctionInfo::new("toDecimal128", FunctionCategory::Conversion)
            .with_signature("toDecimal128(x, scale)"),
        SqlFunctionInfo::new("toString", FunctionCategory::Conversion)
            .with_signature("toString(x)"),
        SqlFunctionInfo::new("toDate", FunctionCategory::Conversion).with_signature("toDate(x)"),
        SqlFunctionInfo::new("toDateTime", FunctionCategory::Conversion)
            .with_signature("toDateTime(x)"),
        SqlFunctionInfo::new("toDateTime64", FunctionCategory::Conversion)
            .with_signature("toDateTime64(x, precision)"),
        SqlFunctionInfo::new("cast", FunctionCategory::Conversion)
            .with_signature("CAST(x AS type)"),
        SqlFunctionInfo::new("accurateCast", FunctionCategory::Conversion)
            .with_signature("accurateCast(x, type)"),
        // Conditional functions
        SqlFunctionInfo::new("if", FunctionCategory::Conditional)
            .with_signature("if(cond, then, else)"),
        SqlFunctionInfo::new("multiIf", FunctionCategory::Conditional)
            .with_signature("multiIf(cond1, then1, cond2, then2, ..., else)"),
        SqlFunctionInfo::new("ifNull", FunctionCategory::Conditional)
            .with_signature("ifNull(x, alt)"),
        SqlFunctionInfo::new("nullIf", FunctionCategory::Conditional)
            .with_signature("nullIf(x, y)"),
        SqlFunctionInfo::new("coalesce", FunctionCategory::Conditional)
            .with_signature("coalesce(x1, x2, ...)"),
        SqlFunctionInfo::new("greatest", FunctionCategory::Conditional)
            .with_signature("greatest(a, b, ...)"),
        SqlFunctionInfo::new("least", FunctionCategory::Conditional)
            .with_signature("least(a, b, ...)"),
        // JSON functions
        SqlFunctionInfo::new("JSONExtract", FunctionCategory::Json)
            .with_signature("JSONExtract(json, path, type)"),
        SqlFunctionInfo::new("JSONExtractString", FunctionCategory::Json)
            .with_signature("JSONExtractString(json, path)"),
        SqlFunctionInfo::new("JSONExtractInt", FunctionCategory::Json)
            .with_signature("JSONExtractInt(json, path)"),
        SqlFunctionInfo::new("JSONExtractFloat", FunctionCategory::Json)
            .with_signature("JSONExtractFloat(json, path)"),
        SqlFunctionInfo::new("JSONExtractBool", FunctionCategory::Json)
            .with_signature("JSONExtractBool(json, path)"),
        SqlFunctionInfo::new("JSONExtractRaw", FunctionCategory::Json)
            .with_signature("JSONExtractRaw(json, path)"),
        SqlFunctionInfo::new("JSONExtractArrayRaw", FunctionCategory::Json)
            .with_signature("JSONExtractArrayRaw(json, path)"),
        SqlFunctionInfo::new("JSONExtractKeysAndValues", FunctionCategory::Json)
            .with_signature("JSONExtractKeysAndValues(json, path, type)"),
        SqlFunctionInfo::new("JSONHas", FunctionCategory::Json)
            .with_signature("JSONHas(json, path)"),
        SqlFunctionInfo::new("JSONLength", FunctionCategory::Json)
            .with_signature("JSONLength(json, path)"),
        SqlFunctionInfo::new("JSONType", FunctionCategory::Json)
            .with_signature("JSONType(json, path)"),
        // Array functions
        SqlFunctionInfo::new("array", FunctionCategory::Other).with_signature("array(x1, x2, ...)"),
        SqlFunctionInfo::new("arrayConcat", FunctionCategory::Other)
            .with_signature("arrayConcat(arr1, arr2, ...)"),
        SqlFunctionInfo::new("arrayElement", FunctionCategory::Other)
            .with_signature("arrayElement(arr, n)"),
        SqlFunctionInfo::new("has", FunctionCategory::Other).with_signature("has(arr, elem)"),
        SqlFunctionInfo::new("hasAll", FunctionCategory::Other).with_signature("hasAll(arr, sub)"),
        SqlFunctionInfo::new("hasAny", FunctionCategory::Other).with_signature("hasAny(arr, sub)"),
        SqlFunctionInfo::new("indexOf", FunctionCategory::Other).with_signature("indexOf(arr, x)"),
        SqlFunctionInfo::new("arrayCount", FunctionCategory::Other)
            .with_signature("arrayCount(func, arr)"),
        SqlFunctionInfo::new("countEqual", FunctionCategory::Other)
            .with_signature("countEqual(arr, x)"),
        SqlFunctionInfo::new("arrayEnumerate", FunctionCategory::Other)
            .with_signature("arrayEnumerate(arr)"),
        SqlFunctionInfo::new("arrayJoin", FunctionCategory::Other).with_signature("arrayJoin(arr)"),
        SqlFunctionInfo::new("arrayMap", FunctionCategory::Other)
            .with_signature("arrayMap(func, arr)"),
        SqlFunctionInfo::new("arrayFilter", FunctionCategory::Other)
            .with_signature("arrayFilter(func, arr)"),
        SqlFunctionInfo::new("arraySort", FunctionCategory::Other).with_signature("arraySort(arr)"),
        SqlFunctionInfo::new("arrayReverse", FunctionCategory::Other)
            .with_signature("arrayReverse(arr)"),
        SqlFunctionInfo::new("arrayUniq", FunctionCategory::Other).with_signature("arrayUniq(arr)"),
        SqlFunctionInfo::new("arrayDistinct", FunctionCategory::Other)
            .with_signature("arrayDistinct(arr)"),
        SqlFunctionInfo::new("arrayReduce", FunctionCategory::Other)
            .with_signature("arrayReduce('agg', arr)"),
        // Hash functions
        SqlFunctionInfo::new("cityHash64", FunctionCategory::Other).with_signature("cityHash64(x)"),
        SqlFunctionInfo::new("sipHash64", FunctionCategory::Other).with_signature("sipHash64(x)"),
        SqlFunctionInfo::new("MD5", FunctionCategory::Other).with_signature("MD5(s)"),
        SqlFunctionInfo::new("SHA1", FunctionCategory::Other).with_signature("SHA1(s)"),
        SqlFunctionInfo::new("SHA256", FunctionCategory::Other).with_signature("SHA256(s)"),
        SqlFunctionInfo::new("xxHash32", FunctionCategory::Other).with_signature("xxHash32(x)"),
        SqlFunctionInfo::new("xxHash64", FunctionCategory::Other).with_signature("xxHash64(x)"),
        // URL functions
        SqlFunctionInfo::new("domain", FunctionCategory::Other).with_signature("domain(url)"),
        SqlFunctionInfo::new("domainWithoutWWW", FunctionCategory::Other)
            .with_signature("domainWithoutWWW(url)"),
        SqlFunctionInfo::new("topLevelDomain", FunctionCategory::Other)
            .with_signature("topLevelDomain(url)"),
        SqlFunctionInfo::new("protocol", FunctionCategory::Other).with_signature("protocol(url)"),
        SqlFunctionInfo::new("path", FunctionCategory::Other).with_signature("path(url)"),
        SqlFunctionInfo::new("queryString", FunctionCategory::Other)
            .with_signature("queryString(url)"),
        SqlFunctionInfo::new("extractURLParameter", FunctionCategory::Other)
            .with_signature("extractURLParameter(url, name)"),
        // Tuple functions
        SqlFunctionInfo::new("tuple", FunctionCategory::Other).with_signature("tuple(x1, x2, ...)"),
        SqlFunctionInfo::new("tupleElement", FunctionCategory::Other)
            .with_signature("tupleElement(tuple, n)"),
        // UUID functions
        SqlFunctionInfo::new("generateUUIDv4", FunctionCategory::Other)
            .with_signature("generateUUIDv4()"),
        SqlFunctionInfo::new("toUUID", FunctionCategory::Other).with_signature("toUUID(string)"),
        // Other useful functions
        SqlFunctionInfo::new("runningDifference", FunctionCategory::Other)
            .with_signature("runningDifference(x)"),
        SqlFunctionInfo::new("neighbor", FunctionCategory::Other)
            .with_signature("neighbor(column, offset, default)"),
        SqlFunctionInfo::new("version", FunctionCategory::Other).with_signature("version()"),
        SqlFunctionInfo::new("hostName", FunctionCategory::Other).with_signature("hostName()"),
        SqlFunctionInfo::new("getMacro", FunctionCategory::Other).with_signature("getMacro(name)"),
    ]
}

fn clickhouse_data_types() -> Vec<DataTypeInfo> {
    vec![
        // Integer types
        DataTypeInfo::new("Int8", DataTypeCategory::Integer),
        DataTypeInfo::new("Int16", DataTypeCategory::Integer),
        DataTypeInfo::new("Int32", DataTypeCategory::Integer),
        DataTypeInfo::new("Int64", DataTypeCategory::Integer),
        DataTypeInfo::new("Int128", DataTypeCategory::Integer),
        DataTypeInfo::new("Int256", DataTypeCategory::Integer),
        DataTypeInfo::new("UInt8", DataTypeCategory::Integer),
        DataTypeInfo::new("UInt16", DataTypeCategory::Integer),
        DataTypeInfo::new("UInt32", DataTypeCategory::Integer),
        DataTypeInfo::new("UInt64", DataTypeCategory::Integer),
        DataTypeInfo::new("UInt128", DataTypeCategory::Integer),
        DataTypeInfo::new("UInt256", DataTypeCategory::Integer),
        // Float types
        DataTypeInfo::new("Float32", DataTypeCategory::Float),
        DataTypeInfo::new("Float64", DataTypeCategory::Float),
        // Decimal types
        DataTypeInfo::new("Decimal", DataTypeCategory::Decimal).with_length(Some(9), Some(76)),
        DataTypeInfo::new("Decimal32", DataTypeCategory::Decimal),
        DataTypeInfo::new("Decimal64", DataTypeCategory::Decimal),
        DataTypeInfo::new("Decimal128", DataTypeCategory::Decimal),
        DataTypeInfo::new("Decimal256", DataTypeCategory::Decimal),
        // Boolean
        DataTypeInfo::new("Bool", DataTypeCategory::Boolean),
        // String types
        DataTypeInfo::new("String", DataTypeCategory::String),
        DataTypeInfo::new("FixedString", DataTypeCategory::String),
        // Date/time types
        DataTypeInfo::new("Date", DataTypeCategory::Date),
        DataTypeInfo::new("Date32", DataTypeCategory::Date),
        DataTypeInfo::new("DateTime", DataTypeCategory::DateTime),
        DataTypeInfo::new("DateTime64", DataTypeCategory::DateTime),
        // UUID
        DataTypeInfo::new("UUID", DataTypeCategory::Uuid),
        // Enum types
        DataTypeInfo::new("Enum8", DataTypeCategory::Other),
        DataTypeInfo::new("Enum16", DataTypeCategory::Other),
        // IP addresses
        DataTypeInfo::new("IPv4", DataTypeCategory::Other),
        DataTypeInfo::new("IPv6", DataTypeCategory::Other),
        // Complex types
        DataTypeInfo::new("Array", DataTypeCategory::Array),
        DataTypeInfo::new("Tuple", DataTypeCategory::Other),
        DataTypeInfo::new("Map", DataTypeCategory::Other),
        DataTypeInfo::new("Nested", DataTypeCategory::Other),
        // JSON type
        DataTypeInfo::new("JSON", DataTypeCategory::Json),
        // Nullable wrapper
        DataTypeInfo::new("Nullable", DataTypeCategory::Other),
        // Low cardinality wrapper
        DataTypeInfo::new("LowCardinality", DataTypeCategory::Other),
        // Geo types
        DataTypeInfo::new("Point", DataTypeCategory::Other),
        DataTypeInfo::new("Ring", DataTypeCategory::Other),
        DataTypeInfo::new("Polygon", DataTypeCategory::Other),
        DataTypeInfo::new("MultiPolygon", DataTypeCategory::Other),
        // Special types
        DataTypeInfo::new("Nothing", DataTypeCategory::Other),
        DataTypeInfo::new("Interval", DataTypeCategory::Other),
        DataTypeInfo::new("SimpleAggregateFunction", DataTypeCategory::Other),
        DataTypeInfo::new("AggregateFunction", DataTypeCategory::Other),
    ]
}
