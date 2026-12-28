//! SQLite connection implementation

use async_trait::async_trait;
use parking_lot::Mutex;
use rusqlite::{Connection as RusqliteConnection, InterruptHandle, OpenFlags, params_from_iter};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use zqlz_core::{
    BindPlaceholderPolicy, CellUpdateRequest, CheckConstraintEnforcement, ColumnMeta, Connection,
    ConnectionScope, DropTableOptions, DropTriggerOptions, DropViewOptions, ExplainConfig,
    ExplainParserKind, ForeignKeyChecksSql, ImportIndexCapabilities, QueryCancelHandle,
    QueryResult, ResolvedConnectionScope, Result, Row, RowIdentifier, SchemaIntrospection,
    SingleRowDmlScope, SqlObjectName, StatementResult, TableType, Transaction, Value, ZqlzError,
};
use zqlz_schema_engine::{DefaultDialect, SchemaEngine};

use crate::schema::SqliteCatalog;
use crate::session::Session;
use crate::worker::Worker;

/// Removes PostgreSQL `::type` casts from an imported expression. Quoted text
/// is copied verbatim, and only the type name itself is consumed: a known
/// multi-word type (`character varying`, `timestamp with time zone`, ...), an
/// optional `(...)` modifier and `[]` suffixes.
fn strip_pg_casts(expr: &str) -> String {
    let mut result = String::with_capacity(expr.len());
    let mut rest = expr;
    while let Some(ch) = rest.chars().next() {
        if ch == '\'' || ch == '"' {
            let end = quoted_len(rest, ch);
            result.push_str(&rest[..end]);
            rest = &rest[end..];
        } else if let Some(after_type) = rest.strip_prefix("::").and_then(skip_cast_type) {
            rest = after_type;
        } else {
            result.push(ch);
            rest = &rest[ch.len_utf8()..];
        }
    }
    result
}

/// Byte length of the quoted run at the start of `text`, closing quote
/// included; a doubled quote is an escaped quote.
fn quoted_len(text: &str, quote: char) -> usize {
    let mut chars = text.char_indices().skip(1).peekable();
    while let Some((index, ch)) = chars.next() {
        if ch == quote {
            if chars.peek().is_some_and(|(_, next)| *next == quote) {
                chars.next();
            } else {
                return index + ch.len_utf8();
            }
        }
    }
    text.len()
}

/// Returns the text after the cast's type name, or `None` when no type follows.
fn skip_cast_type(text: &str) -> Option<&str> {
    const MULTI_WORD_SUFFIXES: &[(&str, &[&[&str]])] = &[
        ("character", &[&["varying"]]),
        ("bit", &[&["varying"]]),
        ("double", &[&["precision"]]),
        (
            "timestamp",
            &[&["with", "time", "zone"], &["without", "time", "zone"]],
        ),
        (
            "time",
            &[&["with", "time", "zone"], &["without", "time", "zone"]],
        ),
    ];

    let trimmed = text.trim_start();
    let type_len = if trimmed.starts_with('"') {
        quoted_len(trimmed, '"')
    } else {
        trimmed
            .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.'))
            .unwrap_or(trimmed.len())
    };
    if type_len == 0 {
        return None;
    }
    let type_name = &trimmed[..type_len];
    let mut rest = skip_type_modifier(&trimmed[type_len..]);

    if let Some((_, suffixes)) = MULTI_WORD_SUFFIXES
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(type_name))
        && let Some(after_suffix) = suffixes.iter().find_map(|words| skip_words(rest, words))
    {
        rest = skip_type_modifier(after_suffix);
    }

    while let Some(after_brackets) = rest.strip_prefix("[]") {
        rest = after_brackets;
    }
    Some(rest)
}

fn skip_type_modifier(text: &str) -> &str {
    let trimmed = text.trim_start();
    if !trimmed.starts_with('(') {
        return text;
    }
    let mut depth = 0usize;
    for (index, ch) in trimmed.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return &trimmed[index + 1..];
                }
            }
            _ => {}
        }
    }
    text
}

fn skip_words<'a>(text: &'a str, words: &[&str]) -> Option<&'a str> {
    let mut rest = text;
    for word in words {
        let trimmed = rest.trim_start();
        if trimmed.len() == rest.len() {
            return None;
        }
        let candidate = trimmed.get(..word.len())?;
        let boundary = trimmed[word.len()..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
        if !candidate.eq_ignore_ascii_case(word) || !boundary {
            return None;
        }
        rest = &trimmed[word.len()..];
    }
    Some(rest)
}

/// Cancel handle for SQLite queries.
///
/// This wraps the rusqlite `InterruptHandle` and can be called from any thread
/// to interrupt a running query. The interrupted query will return SQLITE_INTERRUPT.
pub struct SqliteCancelHandle {
    interrupt_handle: Arc<InterruptHandle>,
    presses: Arc<AtomicU64>,
}

impl QueryCancelHandle for SqliteCancelHandle {
    fn cancel(&self) {
        tracing::debug!("Interrupting SQLite query");
        self.presses.fetch_add(1, Ordering::SeqCst);
        self.interrupt_handle.interrupt();
    }

    fn presses(&self) -> u64 {
        self.presses.load(Ordering::SeqCst)
    }
}

/// Runs statements on the connection's thread, for the connection and its transactions.
#[derive(Clone)]
struct Statements {
    conn: Arc<Mutex<RusqliteConnection>>,
    session: Arc<Session>,
    worker: Worker,
    cancel_presses: Arc<AtomicU64>,
}

impl Statements {
    async fn with_conn<T: Send + 'static>(
        &self,
        work: impl FnOnce(&RusqliteConnection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let conn = self.conn.clone();
        self.worker.run(move || work(&conn.lock())).await
    }

    async fn run<T: Send + 'static>(
        &self,
        statement: impl FnOnce(&RusqliteConnection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let session = self.session.clone();
        let cancel_presses = self.cancel_presses.clone();
        let presses_when_sent = cancel_presses.load(Ordering::SeqCst);
        self.with_conn(move |conn| {
            // SQLite interrupts only what is running, so a stop pressed while this
            // statement waited its turn has to be noticed here.
            if cancel_presses.load(Ordering::SeqCst) != presses_when_sent {
                return Err(ZqlzError::Other("interrupted".into()));
            }
            session.run(conn, || statement(conn))
        })
        .await
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let (sql, params) = (sql.to_string(), params.to_vec());
        self.run(move |conn| run_sqlite_query(conn, &sql, &params))
            .await
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        let (sql, params) = (sql.to_string(), params.to_vec());
        self.run(move |conn| execute_sqlite_statement(conn, &sql, &params))
            .await
    }
}

/// SQLite connection wrapper
pub struct SqliteConnection {
    pub(crate) conn: Arc<Mutex<RusqliteConnection>>,
    pub(crate) session: Arc<Session>,
    statements: Statements,
    /// Held by the open [`SqliteTransaction`]: SQLite has one transaction per connection.
    transaction_turn: Arc<tokio::sync::Mutex<()>>,
    interrupt_handle: Arc<InterruptHandle>,
    pub(crate) schema_engine: SchemaEngine,
    closed: AtomicBool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteOpenMode {
    Create,
    ReadWrite,
    ReadOnly,
}

impl SqliteOpenMode {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "read_write_create" => Ok(Self::Create),
            "read_write" => Ok(Self::ReadWrite),
            "read_only" => Ok(Self::ReadOnly),
            _ => Err(ZqlzError::Configuration(format!(
                "Invalid SQLite open mode: {}",
                value
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SqliteOpenOptions {
    pub path: String,
    pub open_mode: SqliteOpenMode,
    pub foreign_keys: bool,
    pub journal_mode: String,
    pub synchronous: String,
    pub busy_timeout_ms: u64,
    pub load_extensions: bool,
    pub extension_paths: Vec<PathBuf>,
}

impl SqliteOpenOptions {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            open_mode: SqliteOpenMode::Create,
            foreign_keys: true,
            journal_mode: "WAL".to_string(),
            synchronous: "NORMAL".to_string(),
            busy_timeout_ms: 5000,
            load_extensions: false,
            extension_paths: Vec::new(),
        }
    }
}

impl SqliteConnection {
    /// The SQLite connection behind a trait object, for what only SQLite can do.
    pub fn of(connection: &dyn Connection) -> Result<&Self> {
        connection
            .as_any()
            .and_then(|connection| connection.downcast_ref())
            .ok_or_else(|| ZqlzError::NotSupported("This is not a SQLite connection".into()))
    }

    fn sqlite_identifier_literal(identifier: &str) -> String {
        identifier.replace('"', "\"\"")
    }

    /// `schema.table` as the service names an attached database's table; a dot that does not
    /// follow an attached database belongs to the table's own name.
    async fn update_target_sql(&self, table_name: &str) -> String {
        if let Some((schema, name)) = table_name.split_once('.') {
            let attached = self
                .statements
                .with_conn({
                    let schema = schema.to_string();
                    move |conn| {
                        conn.prepare("SELECT 1 FROM pragma_database_list WHERE name = ?1")
                            .and_then(|mut statement| statement.exists([schema]))
                            .map_err(|error| sqlite_error(&error))
                    }
                })
                .await
                .unwrap_or(false);
            if attached {
                return format!(
                    "{}.{}",
                    self.quote_identifier(schema),
                    self.quote_identifier(name)
                );
            }
        }
        self.quote_identifier(table_name)
    }

    /// The name that addresses a physical row of `qualified_table` (`"schema"."name"` or
    /// `"name"`): `rowid` unless a column of that name hides it, `None` for a view.
    fn row_identity_alias(
        conn: &RusqliteConnection,
        qualified_table: &str,
    ) -> Option<&'static str> {
        let parts = Self::split_quoted_identifiers(qualified_table);
        let (schema, name) = match parts.as_slice() {
            [name] => ("main", name.as_str()),
            [schema, name] => (schema.as_str(), name.as_str()),
            _ => return Some("rowid"),
        };
        let master = format!("\"{}\".sqlite_master", Self::sqlite_identifier_literal(schema));
        let kind: Option<String> = conn
            .query_row(
                &format!("SELECT type FROM {master} WHERE name = ?1"),
                [name],
                |row| row.get(0),
            )
            .ok();
        if kind.as_deref() == Some("view") {
            return None;
        }
        let columns: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_xinfo(?1, ?2)")
            .and_then(|mut statement| {
                statement
                    .query_map([name, schema], |row| row.get::<_, String>(0))?
                    .collect()
            })
            .unwrap_or_default();
        ["rowid", "oid", "_rowid_"]
            .into_iter()
            .find(|alias| !columns.iter().any(|column| column.eq_ignore_ascii_case(alias)))
            .or(Some("rowid"))
    }

    fn split_quoted_identifiers(qualified: &str) -> Vec<String> {
        let mut parts = Vec::new();
        let mut current = String::new();
        let mut in_quotes = false;
        let mut characters = qualified.chars().peekable();
        while let Some(character) = characters.next() {
            match (character, in_quotes) {
                ('"', false) => in_quotes = true,
                ('"', true) if characters.peek() == Some(&'"') => {
                    current.push('"');
                    characters.next();
                }
                ('"', true) => in_quotes = false,
                ('.', false) => parts.push(std::mem::take(&mut current)),
                (other, _) => current.push(other),
            }
        }
        parts.push(current);
        parts
    }

    fn sqlite_string_literal(value: &str) -> String {
        value.replace('\'', "''")
    }

    /// Open a SQLite database
    pub fn open(path: &str) -> Result<Self> {
        Self::open_with_options(SqliteOpenOptions::new(path))
    }

    pub fn open_with_options(options: SqliteOpenOptions) -> Result<Self> {
        Ok(Self::new(Self::open_database(&options)?, Worker::start()?))
    }

    /// [`Self::open_with_options`] on the connection's own thread: opening a database can wait
    /// for another program's lock or replay a large journal.
    pub(crate) async fn connect(options: SqliteOpenOptions) -> Result<Self> {
        let worker = Worker::start()?;
        let conn = worker.run(move || Self::open_database(&options)).await?;
        Ok(Self::new(conn, worker))
    }

    fn open_database(options: &SqliteOpenOptions) -> Result<RusqliteConnection> {
        tracing::info!(path = %options.path, open_mode = ?options.open_mode, "opening SQLite database");
        // Expand path to handle ~ and relative paths
        let expanded_path = Self::expand_path(&options.path)?;

        let flags = match options.open_mode {
            SqliteOpenMode::Create => {
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
            }
            SqliteOpenMode::ReadWrite => OpenFlags::SQLITE_OPEN_READ_WRITE,
            SqliteOpenMode::ReadOnly => OpenFlags::SQLITE_OPEN_READ_ONLY,
        } | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;

        let conn = if options.path == ":memory:" {
            RusqliteConnection::open_in_memory().map_err(|e| {
                ZqlzError::Connection(format!("Failed to open in-memory database: {}", e))
            })?
        } else {
            // Validate that parent directory exists for non-URI paths
            if options.open_mode == SqliteOpenMode::Create && !expanded_path.starts_with("file:") {
                let file_path = std::path::Path::new(&expanded_path);
                if let Some(parent) = file_path.parent()
                    && !parent.exists()
                {
                    return Err(ZqlzError::Connection(format!(
                        "Parent directory does not exist: {}",
                        parent.display()
                    )));
                }
            }

            RusqliteConnection::open_with_flags(&expanded_path, flags).map_err(|e| {
                ZqlzError::Connection(format!(
                    "Failed to open SQLite database at '{}': {}",
                    expanded_path, e
                ))
            })?
        };

        conn.pragma_update(
            None,
            "foreign_keys",
            if options.foreign_keys { "ON" } else { "OFF" },
        )
        .map_err(|e| ZqlzError::Connection(format!("Failed to set foreign keys: {}", e)))?;

        // Changing the journal mode writes to the database file, which a
        // read-only connection cannot do; it keeps whatever mode the file has.
        if options.open_mode != SqliteOpenMode::ReadOnly {
            conn.pragma_update(None, "journal_mode", options.journal_mode.as_str())
                .map_err(|e| ZqlzError::Connection(format!("Failed to set journal mode: {}", e)))?;
        }

        conn.pragma_update(None, "synchronous", options.synchronous.as_str())
            .map_err(|e| ZqlzError::Connection(format!("Failed to set synchronous mode: {}", e)))?;

        conn.busy_timeout(Duration::from_millis(options.busy_timeout_ms))
            .map_err(|e| ZqlzError::Connection(format!("Failed to set busy timeout: {}", e)))?;

        if options.load_extensions {
            unsafe {
                conn.load_extension_enable().map_err(|e| {
                    ZqlzError::Connection(format!("Failed to enable extension loading: {}", e))
                })?;
                for path in &options.extension_paths {
                    conn.load_extension(path, None::<&str>).map_err(|e| {
                        ZqlzError::Connection(format!(
                            "Failed to load SQLite extension '{}': {}",
                            path.display(),
                            e
                        ))
                    })?;
                }
                conn.load_extension_disable().map_err(|e| {
                    ZqlzError::Connection(format!("Failed to disable extension loading: {}", e))
                })?;
            }
        }

        tracing::info!(path = %expanded_path, "SQLite database connection established");
        Ok(conn)
    }

    fn new(conn: RusqliteConnection, worker: Worker) -> Self {
        // Get interrupt handle before wrapping connection in Mutex
        // This handle can be used from any thread to cancel running queries
        let interrupt_handle = Arc::new(conn.get_interrupt_handle());
        let conn = Arc::new(Mutex::new(conn));
        let session = Arc::<Session>::default();
        let schema_engine = SchemaEngine::new(
            Arc::new(SqliteCatalog::new(conn.clone(), worker.clone())),
            Arc::new(DefaultDialect),
        );
        Self {
            statements: Statements {
                conn: conn.clone(),
                session: session.clone(),
                worker,
                cancel_presses: Arc::default(),
            },
            conn,
            session,
            transaction_turn: Arc::default(),
            interrupt_handle,
            schema_engine,
            closed: AtomicBool::new(false),
        }
    }

    /// Expand path to handle ~ (home directory) and relative paths
    fn expand_path(path: &str) -> Result<String> {
        // Handle special cases
        if path == ":memory:" || path.starts_with("file:") {
            return Ok(path.to_string());
        }

        // Expand ~ to home directory
        let expanded = if let Some(rest) = path.strip_prefix("~/") {
            if let Some(home_path) = dirs::home_dir() {
                home_path.join(rest).to_string_lossy().to_string()
            } else {
                return Err(ZqlzError::Configuration(
                    "Unable to determine home directory".into(),
                ));
            }
        } else if path.starts_with('~') {
            return Err(ZqlzError::Configuration(
                "User-specific home directories (~user) are not supported".into(),
            ));
        } else {
            path.to_string()
        };

        // Convert to absolute path if relative
        let path_buf = std::path::PathBuf::from(&expanded);
        let result = if path_buf.is_relative() {
            std::env::current_dir()
                .map_err(ZqlzError::Io)?
                .join(path_buf)
                .to_string_lossy()
                .to_string()
        } else {
            expanded
        };

        Ok(result)
    }

    /// Get database file information
    pub fn get_info(&self) -> Result<DatabaseFileInfo> {
        let conn = self.conn.lock();

        // Get page count and page size
        let page_count: i64 = conn
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .map_err(|e| ZqlzError::Query(e.to_string()))?;
        let page_size: i64 = conn
            .query_row("PRAGMA page_size", [], |row| row.get(0))
            .map_err(|e| ZqlzError::Query(e.to_string()))?;
        let file_size = page_count * page_size;

        // Get encoding
        let encoding: String = conn
            .query_row("PRAGMA encoding", [], |row| row.get(0))
            .map_err(|e| ZqlzError::Query(e.to_string()))?;

        // Get journal mode
        let journal_mode: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .map_err(|e| ZqlzError::Query(e.to_string()))?;

        // Get foreign keys status
        let foreign_keys: bool = conn
            .query_row("PRAGMA foreign_keys", [], |row| row.get::<_, i64>(0))
            .map_err(|e| ZqlzError::Query(e.to_string()))?
            != 0;

        Ok(DatabaseFileInfo {
            file_size_bytes: file_size,
            page_count: page_count as usize,
            page_size: page_size as usize,
            encoding,
            journal_mode,
            foreign_keys_enabled: foreign_keys,
        })
    }

    /// Execute multiple SQL statements in a batch
    /// This is useful for executing schema changes or running SQL scripts
    pub async fn execute_batch(&self, sql: &str) -> Result<Vec<StatementResult>> {
        tracing::debug!("executing SQL batch");

        // Use rusqlite's execute_batch for multiple statements
        let sql = sql.to_string();
        self.statements
            .with_conn(move |conn| conn.execute_batch(&sql).map_err(|e| sqlite_error(&e)))
            .await?;

        // Return a single success result (rusqlite doesn't provide per-statement results for batch)
        Ok(vec![StatementResult {
            is_query: false,
            result: None,
            affected_rows: 0, // Unknown for batch operations
            error: None,
        }])
    }

    /// Execute SQL that may contain multiple statements, automatically detecting if it's a single query or batch
    pub async fn execute_multi(&self, sql: &str, params: &[Value]) -> Result<ExecuteMultiResult> {
        let trimmed = sql.trim();

        // Check if it looks like a single statement
        let statement_count = trimmed.matches(';').count();
        let has_params = !params.is_empty();

        // If it's a single statement or has parameters, use regular execute/query
        if statement_count == 0 || (statement_count == 1 && trimmed.ends_with(';')) || has_params {
            // Try to detect if it's a SELECT query
            let is_select = trimmed.to_uppercase().starts_with("SELECT")
                || trimmed.to_uppercase().starts_with("WITH")
                || trimmed.to_uppercase().starts_with("EXPLAIN");

            if is_select {
                let result = self.query(trimmed, params).await?;
                Ok(ExecuteMultiResult::Query(result))
            } else {
                let result = self.execute(trimmed, params).await?;
                Ok(ExecuteMultiResult::Statement(vec![result]))
            }
        } else {
            // Multiple statements without parameters - use batch execution
            if !params.is_empty() {
                return Err(ZqlzError::Query(
                    "Parameters are not supported with multiple statements".into(),
                ));
            }

            let results = self.execute_batch(sql).await?;
            Ok(ExecuteMultiResult::Statement(results))
        }
    }
}

/// Result of executing multiple statements
#[derive(Debug)]
pub enum ExecuteMultiResult {
    /// A single query result
    Query(QueryResult),
    /// One or more statement results
    Statement(Vec<StatementResult>),
}

/// Information about the SQLite database file
#[derive(Debug, Clone)]
pub struct DatabaseFileInfo {
    pub file_size_bytes: i64,
    pub page_count: usize,
    pub page_size: usize,
    pub encoding: String,
    pub journal_mode: String,
    pub foreign_keys_enabled: bool,
}

#[async_trait]
impl Connection for SqliteConnection {
    fn driver_name(&self) -> &str {
        "sqlite"
    }

    fn dialect_id(&self) -> Option<&'static str> {
        Some("sqlite")
    }

    fn object_replace_capabilities(&self) -> zqlz_core::ObjectReplaceCapabilities {
        use zqlz_core::{ObjectType, ReplaceForm};
        zqlz_core::ObjectReplaceCapabilities::new(true).with(
            &[ObjectType::View, ObjectType::Trigger, ObjectType::Index],
            ReplaceForm::DropFirst,
        )
    }

    fn table_sql_name(&self, table: &zqlz_core::TableRef) -> zqlz_core::SqlObjectName {
        // `main` is the default; only attached databases are qualified.
        zqlz_core::SqlObjectName {
            namespace: table.schema.clone().filter(|schema| schema != "main"),
            name: table.name.clone(),
        }
    }

    async fn resolve_scope(&self, scope: ConnectionScope) -> Result<ResolvedConnectionScope> {
        let mut resolved = ResolvedConnectionScope::default_scope();
        resolved.requested_scope = scope.clone();

        match scope {
            ConnectionScope::Default => {
                resolved.normalized_scope = ConnectionScope::Default;
                resolved.effective_database = Some("main".to_string());
                resolved.effective_namespace = Some("main".to_string());
                resolved.introspection_scope = Some("main".to_string());
            }
            ConnectionScope::Database(database_name)
            | ConnectionScope::Namespace(database_name) => {
                let namespace = database_name.trim().to_string();
                resolved.normalized_scope = ConnectionScope::Namespace(namespace.clone());
                resolved.effective_database = Some(namespace.clone());
                resolved.effective_namespace = Some(namespace.clone());
                resolved.introspection_scope = Some(namespace);
            }
            ConnectionScope::KeyValueDatabase(index) => {
                resolved.normalized_scope = ConnectionScope::KeyValueDatabase(index);
            }
        }

        Ok(resolved)
    }

    fn explain_config(&self) -> ExplainConfig {
        ExplainConfig::sqlite()
    }

    fn explain_parser_kind(&self) -> ExplainParserKind {
        ExplainParserKind::Sqlite
    }

    fn quote_identifier(&self, identifier: &str) -> String {
        format!("\"{}\"", Self::sqlite_identifier_literal(identifier))
    }

    fn bind_placeholder_policy(&self) -> BindPlaceholderPolicy {
        BindPlaceholderPolicy::QuestionMark
    }

    fn value_match_sql(&self, column_sql: &str, placeholder: &str, value: &Value) -> String {
        match value {
            Value::Bytes(_) => format!("CAST({column_sql} AS BLOB) = {placeholder}"),
            Value::String(_) => format!("{column_sql} = {placeholder} COLLATE BINARY"),
            _ => format!("{column_sql} = {placeholder}"),
        }
    }

    fn max_bind_parameters(&self) -> usize {
        32_766
    }

    fn search_text_cast_expression(&self, expression_sql: &str) -> String {
        format!("CAST({} AS TEXT)", expression_sql)
    }

    fn normalize_import_check_expression(&self, expression_sql: &str) -> String {
        strip_pg_casts(expression_sql)
    }

    fn supports_partial_indexes(&self) -> bool {
        true
    }

    fn supports_include_indexes(&self) -> bool {
        false
    }

    fn supports_nulls_ordering_in_indexes(&self) -> bool {
        true
    }

    fn import_index_capabilities(&self) -> ImportIndexCapabilities {
        ImportIndexCapabilities {
            supports_hash: false,
            supports_gin: false,
            supports_gist: false,
            supports_spgist: false,
            supports_brin: false,
            supports_fulltext: false,
            supports_spatial: false,
            supports_partial: true,
            supports_include: false,
            supports_nulls_ordering: true,
        }
    }

    fn rename_table_sql(&self, table_name: &SqlObjectName, new_table_name: &str) -> Result<String> {
        Ok(format!(
            "ALTER TABLE {} RENAME TO {}",
            self.render_qualified_name(table_name),
            self.quote_identifier(new_table_name)
        ))
    }

    fn drop_table_sql(
        &self,
        table_name: &SqlObjectName,
        options: DropTableOptions,
    ) -> Result<String> {
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "SQLite does not support DROP TABLE ... CASCADE".to_string(),
            ));
        }

        let mut sql = String::from("DROP TABLE");
        if options.if_exists {
            sql.push_str(" IF EXISTS");
        }
        sql.push(' ');
        sql.push_str(&self.render_qualified_name(table_name));
        Ok(sql)
    }

    fn drop_view_sql(&self, view_name: &SqlObjectName, options: DropViewOptions) -> Result<String> {
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "SQLite does not support DROP VIEW ... CASCADE".to_string(),
            ));
        }

        let mut sql = String::from("DROP VIEW");
        if options.if_exists {
            sql.push_str(" IF EXISTS");
        }
        sql.push(' ');
        sql.push_str(&self.render_qualified_name(view_name));
        Ok(sql)
    }

    fn truncate_table_sql(&self, table_name: &SqlObjectName) -> Result<String> {
        Ok(format!(
            "DELETE FROM {}",
            self.render_qualified_name(table_name)
        ))
    }

    fn drop_trigger_sql(
        &self,
        trigger_name: &SqlObjectName,
        _table_name: Option<&SqlObjectName>,
        options: DropTriggerOptions,
    ) -> Result<String> {
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "SQLite does not support DROP TRIGGER ... CASCADE".to_string(),
            ));
        }

        let mut sql = String::from("DROP TRIGGER");
        if options.if_exists {
            sql.push_str(" IF EXISTS");
        }
        sql.push(' ');
        sql.push_str(&self.render_qualified_name(trigger_name));
        Ok(sql)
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
        Ok("SELECT 0 as total_queries".to_string())
    }

    fn reset_table_identity_sql(&self, table_name: &SqlObjectName) -> Option<String> {
        Some(format!(
            "DELETE FROM sqlite_sequence WHERE name = '{}'",
            table_name.name.replace('\'', "''")
        ))
    }

    fn restore_sequence_sql(
        &self,
        table_name: &SqlObjectName,
        _column_name: &str,
        current_value: i64,
    ) -> Option<String> {
        Some(format!(
            "INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES ('{}', {})",
            table_name.name.replace('\'', "''"),
            current_value
        ))
    }

    async fn export_sequence_current_value(
        &self,
        table_name: &SqlObjectName,
        _column_name: &str,
    ) -> Result<Option<i64>> {
        // SQLite only creates sqlite_sequence along with the first
        // AUTOINCREMENT table, and plain INTEGER PRIMARY KEY tables never use it.
        let sequence_table = self
            .query(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'",
                &[],
            )
            .await?;
        if sequence_table.rows.is_empty() {
            return Ok(None);
        }

        let result = self
            .query(
                "SELECT seq FROM sqlite_sequence WHERE name = ?",
                &[Value::String(table_name.name.clone())],
            )
            .await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.values.first())
            .and_then(|value| value.as_i64())
            .filter(|value| *value > 0))
    }

    async fn resolve_session_namespace(&self) -> Result<Option<String>> {
        Ok(Some("main".to_string()))
    }

    async fn current_database_name(&self) -> Result<Option<String>> {
        Ok(Some("main".to_string()))
    }

    fn has_session_namespace(&self) -> bool {
        false
    }

    fn supports_fast_exact_count(&self) -> bool {
        true
    }

    fn should_use_schema_only_table_browse_fallback(
        &self,
        table_type: TableType,
        error_message: &str,
    ) -> bool {
        table_type == TableType::VirtualTable
            && error_message
                .to_ascii_lowercase()
                .contains("vtable constructor failed")
    }

    fn should_use_ddl_column_fallback(&self, table_type: TableType, _error_message: &str) -> bool {
        table_type == TableType::VirtualTable
    }

    fn check_constraint_enforcement(&self) -> CheckConstraintEnforcement {
        CheckConstraintEnforcement::Enforced
    }

    fn foreign_key_checks_sql(&self) -> Option<ForeignKeyChecksSql> {
        Some(ForeignKeyChecksSql {
            disable_sql: "PRAGMA foreign_keys = OFF".to_string(),
            enable_sql: "PRAGMA foreign_keys = ON".to_string(),
        })
    }

    async fn update_cell(&self, request: CellUpdateRequest) -> Result<u64> {
        let (where_clause, mut params) = match &request.row_identifier {
            RowIdentifier::RowIndex(_) => {
                return Err(ZqlzError::NotSupported(
                    "Row index-based updates not supported by SQLite. Use primary key or full row identifier."
                        .to_string(),
                ));
            }
            RowIdentifier::PrimaryKey(values) | RowIdentifier::FullRow(values) => {
                zqlz_core::row_match_where_clause(self, values, 1)
            }
        };

        let table_name = self.update_target_sql(&request.table_name).await;
        let column_name = self.quote_identifier(&request.column_name);
        let scope = match &request.row_identifier {
            RowIdentifier::FullRow(_) => {
                self.single_row_dml_scope(&table_name, &where_clause).await
            }
            _ => SingleRowDmlScope::Unsupported,
        };
        let (where_clause, statement_suffix) = scope.apply(&where_clause);
        let sql = if let Some(new_value) = &request.new_value {
            params.insert(0, new_value.clone());
            format!(
                "UPDATE {} SET {} = {} WHERE {}{}",
                table_name,
                column_name,
                self.format_bind_placeholder(0),
                where_clause,
                statement_suffix
            )
        } else {
            format!(
                "UPDATE {} SET {} = NULL WHERE {}{}",
                table_name, column_name, where_clause, statement_suffix
            )
        };

        let result = self.execute(&sql, &params).await?;
        Ok(result.affected_rows)
    }

    /// SQLite tables without a key still have a `rowid`, and the only tables
    /// that lack one (`WITHOUT ROWID`) are required to declare a primary key,
    /// so they never reach a keyless statement.
    async fn single_row_dml_scope(
        &self,
        qualified_table: &str,
        where_clause: &str,
    ) -> SingleRowDmlScope {
        let alias = self
            .statements
            .with_conn({
                let qualified_table = qualified_table.to_string();
                move |conn| Ok(Self::row_identity_alias(conn, &qualified_table))
            })
            .await;
        match alias {
            Ok(Some(alias)) => {
                SingleRowDmlScope::by_row_identity(alias, qualified_table, where_clause)
            }
            _ => SingleRowDmlScope::Unsupported,
        }
    }

    async fn estimated_row_count(&self, table_name: &SqlObjectName) -> Result<Option<u64>> {
        if table_name
            .namespace
            .as_deref()
            .is_some_and(|namespace| namespace != "main")
        {
            return Ok(None);
        }

        let sql = format!(
            "SELECT COALESCE(CAST(stat AS INTEGER), 0) FROM sqlite_stat1 WHERE tbl = '{}' LIMIT 1",
            Self::sqlite_string_literal(&table_name.name)
        );
        let result = self.query(&sql, &[]).await?;

        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0))
            .and_then(|value| value.as_i64())
            .and_then(|value| u64::try_from(value).ok()))
    }

    #[tracing::instrument(skip(self, sql, params), fields(sql_preview = %sql.chars().take(100).collect::<String>()))]
    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        self.statements.execute(sql, params).await
    }

    #[tracing::instrument(skip(self, sql, params), fields(sql_preview = %sql.chars().take(100).collect::<String>()))]
    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.statements.query(sql, params).await
    }

    async fn begin_transaction(&self) -> Result<Box<dyn Transaction>> {
        tracing::debug!("beginning SQLite transaction");
        let transaction = SqliteTransaction {
            turn: Some(self.transaction_turn.clone().lock_owned().await),
            statements: self.statements.clone(),
            open: Arc::default(),
            ended: false,
        };
        let open = transaction.open.clone();
        self.statements
            .with_conn(move |conn| {
                // DEFERRED means the write lock is only acquired when the first write occurs,
                // which matches the typical behaviour expected from a default transaction.
                conn.execute_batch("BEGIN DEFERRED")
                    .map_err(|e| ZqlzError::Query(format!("Failed to begin transaction: {}", e)))?;
                open.store(true, Ordering::SeqCst);
                Ok(())
            })
            .await?;
        tracing::debug!("SQLite transaction started");
        Ok(Box::new(transaction))
    }

    async fn close(&self) -> Result<()> {
        tracing::info!("closing SQLite connection");
        self.closed.store(true, Ordering::SeqCst);
        // Nobody is left to stop a statement that would keep the file open.
        if let Some(statements) = self.cancel_handle() {
            statements.cancel();
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn requires_heartbeat(&self) -> bool {
        false
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn as_schema_introspection(&self) -> Option<&dyn SchemaIntrospection> {
        Some(self)
    }

    fn cancel_handle(&self) -> Option<Arc<dyn QueryCancelHandle>> {
        Some(Arc::new(SqliteCancelHandle {
            interrupt_handle: self.interrupt_handle.clone(),
            presses: self.statements.cancel_presses.clone(),
        }))
    }
}

/// SQLite transaction wrapper.
///
/// Issues raw `BEGIN DEFERRED` / `COMMIT` / `ROLLBACK` SQL so that it can share
/// the connection `Arc<Mutex<…>>` without running into rusqlite's borrow-based
/// transaction lifetime requirements.
pub struct SqliteTransaction {
    statements: Statements,
    /// Whether the transaction still has to be ended. Set by the job that begins or ends it,
    /// so it stays right when the caller stops waiting for that job.
    open: Arc<AtomicBool>,
    ended: bool,
    turn: Option<tokio::sync::OwnedMutexGuard<()>>,
}

fn roll_back(conn: &RusqliteConnection, open: &AtomicBool) -> Result<()> {
    // SQLite itself rolls back the transaction of a write that was interrupted.
    if open.load(Ordering::SeqCst) && !conn.is_autocommit() {
        conn.execute_batch("ROLLBACK")
            .map_err(|e| ZqlzError::Query(format!("Failed to rollback transaction: {}", e)))?;
    }
    open.store(false, Ordering::SeqCst);
    Ok(())
}

impl Drop for SqliteTransaction {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        // The caller may have stopped waiting for a job that begins, uses or ends the
        // transaction, so whether to roll back is decided behind that job.
        let conn = self.statements.conn.clone();
        let open = self.open.clone();
        let turn = self.turn.take();
        let sent = self.statements.worker.send(move || {
            if open.load(Ordering::SeqCst) {
                tracing::warn!(
                    "SQLite transaction dropped without commit or rollback, issuing automatic rollback"
                );
            }
            if let Err(error) = roll_back(&conn.lock(), &open) {
                tracing::error!(%error, "automatic rollback on drop failed");
            }
            drop(turn);
        });
        if let Err(error) = sent {
            tracing::error!(%error, "automatic rollback on drop failed");
        }
    }
}

#[async_trait]
impl Transaction for SqliteTransaction {
    async fn commit(mut self: Box<Self>) -> Result<()> {
        tracing::debug!("committing SQLite transaction");
        let open = self.open.clone();
        self.statements
            .with_conn(move |conn| {
                conn.execute_batch("COMMIT").map_err(|e| {
                    ZqlzError::Query(format!("Failed to commit transaction: {}", e))
                })?;
                open.store(false, Ordering::SeqCst);
                Ok(())
            })
            .await?;
        self.ended = true;
        tracing::debug!("SQLite transaction committed successfully");
        Ok(())
    }

    async fn rollback(mut self: Box<Self>) -> Result<()> {
        tracing::debug!("rolling back SQLite transaction");
        let open = self.open.clone();
        self.statements
            .with_conn(move |conn| roll_back(conn, &open))
            .await?;
        self.ended = true;
        tracing::debug!("SQLite transaction rolled back successfully");
        Ok(())
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        tracing::debug!(sql_preview = %sql.chars().take(100).collect::<String>(), "executing query in SQLite transaction");

        self.statements.query(sql, params).await
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        tracing::debug!(sql_preview = %sql.chars().take(100).collect::<String>(), "executing statement in SQLite transaction");

        self.statements.execute(sql, params).await
    }
}

/// Execute a read query against a SQLite connection and collect the result. Shared by
/// [`SqliteConnection`] and the schema-introspection adapter so the rusqlite glue lives in one place.
pub(crate) fn run_sqlite_query(
    conn: &RusqliteConnection,
    sql: &str,
    params: &[Value],
) -> Result<QueryResult> {
    let start_time = std::time::Instant::now();
    let mut stmt = conn.prepare(sql).map_err(|e| sqlite_error(&e))?;
    collect_query_result(&mut stmt, params, start_time)
}

/// The SQLite message on its own (`UNIQUE constraint failed: customers.email`), so a narrow
/// results panel shows the cause instead of a "Query error: Failed to execute statement:" prefix.
/// `Other` is used because its display adds no prefix.
fn sqlite_error(error: &rusqlite::Error) -> ZqlzError {
    ZqlzError::Other(error.to_string())
}

/// Run a statement for its side effects. Row-returning statements
/// (`INSERT ... RETURNING`, most PRAGMAs) are stepped to completion and their
/// rows returned: rusqlite's `execute` would run the write and then report an
/// error, which invites the user to run it a second time.
fn execute_sqlite_statement(
    conn: &RusqliteConnection,
    sql: &str,
    params: &[Value],
) -> Result<StatementResult> {
    let start_time = std::time::Instant::now();
    // `prepare` quietly drops everything after the first statement, so a second statement
    // is refused instead of skipped.
    let mut statements = rusqlite::Batch::new(conn, sql);
    let first = statements.next().map_err(|e| sqlite_error(&e))?;
    if !matches!(statements.next(), Ok(None)) {
        return Err(ZqlzError::Query(
            "This text holds more than one statement; nothing was run. Run them one at a time or as a script."
                .into(),
        ));
    }
    let mut stmt = match first {
        Some(stmt) => stmt,
        None => conn.prepare(sql).map_err(|e| sqlite_error(&e))?,
    };

    if stmt.column_count() == 0 {
        let total_changes_before = conn.total_changes();
        let mut rows_affected = stmt
            .execute(params_from_iter(values_to_rusqlite(params).iter()))
            .map_err(|e| sqlite_error(&e))?;
        // A write to a view is done by its INSTEAD OF trigger, which the view's own count
        // leaves out; a table's count does not include its triggers' writes, so this only
        // ever raises a count of 0 that a trigger made untrue.
        if rows_affected == 0 {
            rows_affected = (conn.total_changes() - total_changes_before) as usize;
        }
        tracing::debug!(affected_rows = rows_affected, "statement executed");
        return Ok(StatementResult {
            is_query: false,
            result: None,
            affected_rows: rows_affected as u64,
            error: None,
        });
    }

    // `changes()` keeps the count of the last completed write, so it only
    // describes this statement when this statement changed something.
    let total_changes_before = conn.total_changes();
    let mut result = collect_query_result(&mut stmt, params, start_time)?;
    let affected_rows = if conn.total_changes() == total_changes_before {
        0
    } else {
        conn.changes()
    };
    result.affected_rows = affected_rows;
    tracing::debug!(
        affected_rows,
        rows = result.rows.len(),
        "row-returning statement executed"
    );
    Ok(StatementResult {
        is_query: true,
        result: Some(result),
        affected_rows,
        error: None,
    })
}

fn collect_query_result(
    stmt: &mut rusqlite::Statement<'_>,
    params: &[Value],
    start_time: std::time::Instant,
) -> Result<QueryResult> {
    let column_count = stmt.column_count();
    let mut column_names: Vec<String> = Vec::with_capacity(column_count);
    let mut columns: Vec<ColumnMeta> = Vec::with_capacity(column_count);

    for (idx, col) in stmt.columns().iter().enumerate() {
        let name = col.name().to_string();
        let data_type = col.decl_type().unwrap_or("DYNAMIC").to_string();

        column_names.push(name.clone());
        columns.push(ColumnMeta {
            name,
            data_type,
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

    let rusqlite_params = values_to_rusqlite(params);
    let mut rows = Vec::new();
    let mut query_rows = stmt
        .query(params_from_iter(rusqlite_params.iter()))
        .map_err(|e| sqlite_error(&e))?;

    while let Some(row) = query_rows.next().map_err(|e| sqlite_error(&e))? {
        let mut values = Vec::with_capacity(columns.len());
        for i in 0..columns.len() {
            values.push(rusqlite_to_value(row, i)?);
        }
        rows.push(Row::new(column_names.clone(), values));
    }

    let execution_time_ms = start_time.elapsed().as_millis() as u64;
    let total_rows = rows.len();

    Ok(QueryResult {
        id: uuid::Uuid::new_v4(),
        columns,
        rows,
        total_rows: Some(total_rows as u64),
        is_estimated_total: false,
        affected_rows: 0,
        execution_time_ms,
        warnings: Vec::new(),
    })
}

pub(crate) fn object_type_to_sqlite(obj_type: &zqlz_core::ObjectType) -> Result<&'static str> {
    match obj_type {
        zqlz_core::ObjectType::Table => Ok("table"),
        zqlz_core::ObjectType::View => Ok("view"),
        zqlz_core::ObjectType::Index => Ok("index"),
        zqlz_core::ObjectType::Trigger => Ok("trigger"),
        unsupported => Err(ZqlzError::NotImplemented(format!(
            "SQLite DDL generation is not supported for {:?}",
            unsupported
        ))),
    }
}

/// Convert our Value types to rusqlite-compatible types
fn values_to_rusqlite(values: &[Value]) -> Vec<rusqlite::types::Value> {
    values.iter().map(value_to_rusqlite).collect()
}

fn value_to_rusqlite(value: &Value) -> rusqlite::types::Value {
    match value {
        Value::Null => rusqlite::types::Value::Null,
        Value::Bool(b) => rusqlite::types::Value::Integer(if *b { 1 } else { 0 }),
        Value::Int8(i) => rusqlite::types::Value::Integer(*i as i64),
        Value::Int16(i) => rusqlite::types::Value::Integer(*i as i64),
        Value::Int32(i) => rusqlite::types::Value::Integer(*i as i64),
        Value::Int64(i) => rusqlite::types::Value::Integer(*i),
        Value::Float32(f) => rusqlite::types::Value::Real(*f as f64),
        Value::Float64(f) => rusqlite::types::Value::Real(*f),
        Value::Decimal(d) => rusqlite::types::Value::Text(d.clone()),
        Value::String(s) => rusqlite::types::Value::Text(s.clone()),
        Value::Bytes(b) => rusqlite::types::Value::Blob(b.clone()),
        Value::Date(d) => rusqlite::types::Value::Text(d.to_string()),
        Value::Time(t) => rusqlite::types::Value::Text(t.to_string()),
        Value::DateTime(dt) => rusqlite::types::Value::Text(dt.to_string()),
        Value::DateTimeUtc(dt) => rusqlite::types::Value::Text(dt.to_rfc3339()),
        Value::Json(j) => rusqlite::types::Value::Text(j.to_string()),
        Value::Uuid(u) => rusqlite::types::Value::Text(u.to_string()),
        Value::Array(values) => rusqlite::types::Value::Text(
            serde_json::Value::Array(values.iter().map(Value::to_json_value).collect()).to_string(),
        ),
    }
}

/// Convert rusqlite row value to our Value type
fn rusqlite_to_value(row: &rusqlite::Row, idx: usize) -> Result<Value> {
    use rusqlite::types::ValueRef;

    let value_ref = row
        .get_ref(idx)
        .map_err(|e| ZqlzError::Query(e.to_string()))?;

    let value = match value_ref {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Int64(i),
        ValueRef::Real(f) => Value::Float64(f),
        ValueRef::Text(s) => match std::str::from_utf8(s) {
            Ok(text) => Value::String(text.to_string()),
            // Decoding it lossily would show and write back different bytes than are stored.
            Err(_) => Value::Bytes(s.to_vec()),
        },
        // A BLOB never compares equal to TEXT in SQLite, so decoding one as a
        // string would break row matching and change its storage class on
        // round-trips.
        ValueRef::Blob(b) => Value::Bytes(b.to_vec()),
    };

    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::{
        SqliteConnection, SqliteOpenMode, SqliteOpenOptions, object_type_to_sqlite, strip_pg_casts,
        value_to_rusqlite,
    };
    use zqlz_core::{Connection, ObjectType, Value, ZqlzError};

    #[test]
    fn strip_pg_casts_removes_only_the_type() {
        assert_eq!(
            strip_pg_casts("((email)::text IS NOT NULL)"),
            "((email) IS NOT NULL)"
        );
        assert_eq!(
            strip_pg_casts("((amount)::numeric(10,2) > 0)"),
            "((amount) > 0)"
        );
        assert_eq!(strip_pg_casts("(url <> 'a::b'::text)"), "(url <> 'a::b')");
        assert_eq!(
            strip_pg_casts("(name)::character varying(20) <> ''"),
            "(name) <> ''"
        );
        assert_eq!(
            strip_pg_casts("at::timestamp with time zone > now()"),
            "at > now()"
        );
        assert_eq!(
            strip_pg_casts("tags::text[] IS NOT NULL"),
            "tags IS NOT NULL"
        );
        assert_eq!(strip_pg_casts("x::int::text = '1'"), "x = '1'");
    }

    #[tokio::test]
    async fn update_cell_matches_null_identifying_values_with_is_null() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        for statement in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT)",
            "INSERT INTO t VALUES (1, NULL)",
        ] {
            connection.execute(statement, &[]).await.expect("seed");
        }
        let affected = connection
            .update_cell(zqlz_core::CellUpdateRequest {
                table_name: "t".to_string(),
                column_name: "note".to_string(),
                column_type: Some("TEXT".to_string()),
                row_column_types: Vec::new(),
                new_value: Some(Value::String("set".to_string())),
                row_identifier: zqlz_core::RowIdentifier::PrimaryKey(vec![
                    ("id".to_string(), Value::Int64(1)),
                    ("note".to_string(), Value::Null),
                ]),
            })
            .await
            .expect("update");
        assert_eq!(affected, 1);
    }

    #[tokio::test]
    async fn execute_refuses_a_second_statement_instead_of_skipping_it() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        connection
            .execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY);  -- trailing note",
                &[],
            )
            .await
            .expect("one statement with a trailing comment");
        let error = connection
            .execute("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)", &[])
            .await
            .expect_err("two statements");
        assert!(
            error.to_string().contains("more than one statement"),
            "{error}"
        );
        let count = connection
            .query("SELECT count(*) FROM t", &[])
            .await
            .expect("count");
        assert_eq!(count.rows[0].values[0].as_i64(), Some(0));
    }

    #[tokio::test]
    async fn execute_returns_rows_of_row_returning_statements_once() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        connection
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &[])
            .await
            .expect("create table");

        let inserted = connection
            .execute("INSERT INTO t (v) VALUES ('a'), ('b') RETURNING id", &[])
            .await
            .expect("insert returning");
        assert!(inserted.is_query);
        assert_eq!(inserted.affected_rows, 2);
        assert_eq!(inserted.result.map(|result| result.rows.len()), Some(2));

        let count = connection
            .query("SELECT count(*) FROM t", &[])
            .await
            .expect("count rows");
        assert_eq!(count.rows[0].get(0).and_then(Value::as_i64), Some(2));

        let pragma = connection
            .execute("PRAGMA table_info(t)", &[])
            .await
            .expect("pragma through execute");
        assert_eq!(pragma.affected_rows, 0);
        assert_eq!(pragma.result.map(|result| result.rows.len()), Some(2));
    }

    #[tokio::test]
    async fn constraint_errors_lead_with_the_sqlite_message() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        connection
            .execute("CREATE TABLE t (email TEXT UNIQUE)", &[])
            .await
            .expect("create table");
        connection
            .execute("INSERT INTO t VALUES ('a')", &[])
            .await
            .expect("first insert");
        let error = connection
            .execute("INSERT INTO t VALUES ('a')", &[])
            .await
            .expect_err("duplicate insert");
        assert_eq!(error.to_string(), "UNIQUE constraint failed: t.email");
    }

    #[tokio::test]
    async fn sequence_value_is_absent_without_sqlite_sequence() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        connection
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])
            .await
            .expect("create table");
        assert_eq!(
            connection
                .export_sequence_current_value(&zqlz_core::SqlObjectName::new("t"), "id")
                .await
                .expect("no sqlite_sequence is not an error"),
            None
        );

        connection
            .execute("CREATE TABLE a (id INTEGER PRIMARY KEY AUTOINCREMENT)", &[])
            .await
            .expect("create autoincrement table");
        connection
            .execute("INSERT INTO a DEFAULT VALUES", &[])
            .await
            .expect("insert");
        assert_eq!(
            connection
                .export_sequence_current_value(&zqlz_core::SqlObjectName::new("a"), "id")
                .await
                .expect("read sequence"),
            Some(1)
        );
    }

    #[test]
    fn read_only_open_keeps_the_existing_journal_mode() {
        let directory = tempfile::tempdir().expect("temp dir");
        let path = directory.path().join("plain.db");
        rusqlite::Connection::open(&path)
            .and_then(|connection| connection.execute_batch("CREATE TABLE t (id INTEGER)"))
            .expect("create rollback-journal database");

        let mut options = SqliteOpenOptions::new(path.to_string_lossy());
        options.open_mode = SqliteOpenMode::ReadOnly;
        let connection = SqliteConnection::open_with_options(options).expect("open read only");
        assert_eq!(
            connection.get_info().expect("database info").journal_mode,
            "delete"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_query_stops_and_the_connection_keeps_working() {
        let connection = std::sync::Arc::new(SqliteConnection::open(":memory:").expect("open"));
        let handle = connection.cancel_handle().expect("a cancel handle");
        let running = connection.clone();
        let slow = tokio::spawn(async move {
            running
                .query(
                    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 4000000000) SELECT count(*) FROM c",
                    &[],
                )
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        handle.cancel();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), slow)
            .await
            .expect("the query stopped")
            .expect("task");
        let error = outcome.expect_err("the cancelled query fails").to_string();
        assert!(error.contains("interrupt"), "{error}");
        let after = connection.query("SELECT 1", &[]).await.expect("still usable");
        assert_eq!(after.rows.len(), 1);
    }

    #[tokio::test]
    async fn text_that_is_not_utf8_is_returned_as_its_bytes_and_matches_back() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        connection.execute("CREATE TABLE t (v TEXT)", &[]).await.expect("create");
        connection
            .execute("INSERT INTO t VALUES (CAST(x'ff00fe' AS TEXT))", &[])
            .await
            .expect("insert");
        let result = connection.query("SELECT v FROM t", &[]).await.expect("select");
        assert_eq!(result.rows[0].values[0], Value::Bytes(vec![0xff, 0x00, 0xfe]));
        let (clause, params) = zqlz_core::row_match_where_clause(
            &connection,
            &[("v".to_string(), result.rows[0].values[0].clone())],
            1,
        );
        let found = connection
            .query(&format!("SELECT count(*) FROM t WHERE {clause}"), &params)
            .await
            .expect("match");
        assert_eq!(found.rows[0].values[0], Value::Int64(1));
    }

    #[tokio::test]
    async fn blobs_stay_bytes_even_when_valid_utf8() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        let result = connection
            .query("SELECT x'68656c6c6f', x''", &[])
            .await
            .expect("select blobs");
        assert_eq!(
            result.rows[0].get(0),
            Some(&Value::Bytes(b"hello".to_vec()))
        );
        assert_eq!(result.rows[0].get(1), Some(&Value::Bytes(Vec::new())));
    }

    #[test]
    fn table_sql_name_leaves_main_unqualified() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        let name = |schema: Option<&str>| {
            connection.table_sql_name(&zqlz_core::TableRef::new(
                None,
                schema.map(Into::into),
                "odd.name",
            ))
        };

        assert_eq!(name(Some("main")).namespace, None);
        assert_eq!(name(None).namespace, None);
        assert_eq!(name(Some("aux")).namespace.as_deref(), Some("aux"));
        assert_eq!(name(Some("aux")).name, "odd.name");
    }

    #[test]
    fn object_type_to_sqlite_maps_supported_types() {
        assert_eq!(object_type_to_sqlite(&ObjectType::Table).unwrap(), "table");
        assert_eq!(object_type_to_sqlite(&ObjectType::View).unwrap(), "view");
        assert_eq!(object_type_to_sqlite(&ObjectType::Index).unwrap(), "index");
        assert_eq!(
            object_type_to_sqlite(&ObjectType::Trigger).unwrap(),
            "trigger"
        );
    }

    #[test]
    fn object_type_to_sqlite_rejects_unsupported_types() {
        let error = object_type_to_sqlite(&ObjectType::Function).unwrap_err();
        match error {
            ZqlzError::NotImplemented(message) => {
                assert!(message.contains("Function"));
                assert!(message.contains("not supported"));
            }
            other => panic!("Expected NotImplemented, got {:?}", other),
        }
    }

    #[test]
    fn sqlite_array_values_serialize_as_json_text() {
        let value = value_to_rusqlite(&Value::Array(vec![
            Value::String("one".to_string()),
            Value::Int32(2),
            Value::Null,
        ]));

        assert_eq!(
            value,
            rusqlite::types::Value::Text("[\"one\",2,null]".to_string())
        );
    }

    #[tokio::test]
    async fn sqlite_objects_panel_loads_table_counts_without_per_table_fanout() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        connection
            .execute(
                "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)",
                &[],
            )
            .await
            .expect("create users table");
        connection
            .execute("CREATE INDEX users_email_idx ON users(email)", &[])
            .await
            .expect("create users index");
        connection
            .execute(
                "CREATE TRIGGER users_ai AFTER INSERT ON users BEGIN SELECT 1; END",
                &[],
            )
            .await
            .expect("create users trigger");
        connection
            .execute(
                "INSERT INTO users (email) VALUES ('a@example.com'), ('b@example.com')",
                &[],
            )
            .await
            .expect("insert users");

        let data = connection
            .as_schema_introspection()
            .expect("sqlite exposes schema introspection")
            .list_tables_extended(None)
            .await
            .expect("list sqlite objects panel data");
        let users = data
            .rows
            .iter()
            .find(|row| row.name == "users")
            .expect("users table row exists");

        assert!(users.values.contains_key("row_count"));
        assert_eq!(
            users.values.get("index_count").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            users.values.get("trigger_count").map(String::as_str),
            Some("1")
        );
        // `dbstat` reports real bytes per table; an empty database still has
        // pages allocated for `users`, so the size must be present and non-zero.
        assert_ne!(
            users.values.get("size").map(String::as_str),
            Some("-"),
            "sqlite should report a table size: {:?}",
            users.values.get("size")
        );
    }

    #[tokio::test]
    async fn table_sizes_report_the_largest_table_first() {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        connection
            .execute(
                "CREATE TABLE huge (id INTEGER PRIMARY KEY, payload BLOB)",
                &[],
            )
            .await
            .expect("create huge table");
        connection
            .execute("CREATE TABLE tiny (id INTEGER PRIMARY KEY)", &[])
            .await
            .expect("create tiny table");
        connection
            .execute(
                "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 2000)
                 INSERT INTO huge (payload) SELECT randomblob(400) FROM seq",
                &[],
            )
            .await
            .expect("fill huge table");

        let introspection = connection
            .as_schema_introspection()
            .expect("sqlite exposes schema introspection");

        // The panel carries the sizes; `list_tables` stays cheap and does not
        // scan the file for them.
        let data = introspection
            .list_tables_extended(None)
            .await
            .expect("list sqlite objects panel data");
        let size_text = |name: &str| {
            data.rows
                .iter()
                .find(|row| row.name == name)
                .and_then(|row| row.values.get("size").cloned())
                .unwrap_or_else(|| "-".to_string())
        };
        let huge_text = size_text("huge");
        let tiny_text = size_text("tiny");
        assert_ne!(huge_text, "-", "huge should render a size");
        assert_ne!(tiny_text, "-", "tiny should render a size");

        // Sorting the Size column puts the filled table below the empty one,
        // which is the user-visible effect of the feature.
        assert_eq!(
            zqlz_core::compare_panel_values(&huge_text, &tiny_text),
            std::cmp::Ordering::Greater,
            "huge={huge_text} should sort above tiny={tiny_text}"
        );
    }
}
