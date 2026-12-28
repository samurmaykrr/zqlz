//! A DuckDB session: running statements, cancelling them, and the SQL the app builds on it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use duckdb::InterruptHandle;
use parking_lot::Mutex;
use uuid::Uuid;
use zqlz_core::{
    CellUpdateRequest, ColumnMeta, Connection, ConnectionScope, DropTableOptions,
    DropTriggerOptions, DropViewOptions, ExplainConfig, ExplainParserKind, QueryCancelHandle,
    QueryResult, ResolvedConnectionScope, Result, Row, RowIdentifier, SingleRowDmlScope,
    SqlLexDialect, SqlObjectName, StatementResult, Transaction, Value, ZqlzError,
    full_row_match_where_clause, leading_sql_words, split_sql_statements_for_dialect,
    typed_full_row_match_where_clause,
};
use zqlz_schema_engine::{DefaultDialect, SchemaEngine};

use crate::instances::Instance;
use crate::names::{self, Namespace, quote};
use crate::schema::DuckDbCatalog;
use crate::values::{ColumnShape, Param, Transfer, is_nested_type, is_variant, typed_literal};

/// The one DuckDB connection behind a session, and what the driver remembers about it.
pub(crate) struct Session {
    connection: Mutex<duckdb::Connection>,
    /// The database the connection was opened on. Names are relative to it even after a `USE`.
    home: String,
    /// The database unqualified names resolve in now.
    current: Mutex<String>,
    /// Refuse writes, even though other sessions of the instance may write.
    read_only: bool,
    /// Keeps the file's instance open for as long as the session is.
    _instance: Option<Arc<Instance>>,
}

impl Session {
    fn new(
        connection: duckdb::Connection,
        instance: Option<Arc<Instance>>,
        read_only: bool,
    ) -> Self {
        let home = current_database(&connection).unwrap_or_else(|| "memory".to_string());
        Self {
            connection: Mutex::new(connection),
            current: Mutex::new(home.clone()),
            home,
            read_only,
            _instance: instance,
        }
    }

    pub fn home(&self) -> &str {
        &self.home
    }

    pub fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.run(sql, params).map(|outcome| outcome.result)
    }

    fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        let outcome = self.run(sql, params)?;
        Ok(StatementResult {
            is_query: outcome.returns_rows,
            affected_rows: outcome.result.affected_rows,
            result: outcome.returns_rows.then_some(outcome.result),
            error: None,
        })
    }

    fn run(&self, sql: &str, params: &[Value]) -> Result<Outcome> {
        let connection = self.connection.lock();
        let outcome = if self.read_only {
            run_read_only(&connection, sql, params)
        } else {
            run(&connection, sql, params)
        };
        self.note_current_database(&connection, sql);
        outcome
    }

    fn begin(&self) -> Result<()> {
        let mode = if self.read_only { " READ ONLY" } else { "" };
        self.control_transaction(&format!("BEGIN TRANSACTION{mode}"))
    }

    fn control_transaction(&self, statement: &str) -> Result<()> {
        self.connection
            .lock()
            .execute_batch(statement)
            .map_err(duckdb_error)
    }

    pub fn namespaces(&self) -> Result<Vec<Namespace>> {
        names::namespaces(&self.connection.lock(), &self.home)
    }

    /// A `USE` in the editor changes what `main` means, so the names the app renders have to
    /// spell the database out until it changes back.
    fn note_current_database(&self, connection: &duckdb::Connection, sql: &str) {
        let sql = sql.to_ascii_lowercase();
        if ["use", "search_path", "schema"]
            .iter()
            .any(|word| sql.contains(word))
            && let Some(current) = current_database(connection)
        {
            *self.current.lock() = current;
        }
    }
}

fn current_database(connection: &duckdb::Connection) -> Option<String> {
    connection
        .query_row("SELECT current_database()", [], |row| row.get(0))
        .ok()
}

pub struct DuckDbCancelHandle {
    interrupt: Arc<InterruptHandle>,
    presses: Arc<AtomicU64>,
}

impl QueryCancelHandle for DuckDbCancelHandle {
    fn cancel(&self) {
        self.presses.fetch_add(1, Ordering::SeqCst);
        self.interrupt.interrupt();
    }

    fn presses(&self) -> u64 {
        self.presses.load(Ordering::SeqCst)
    }
}

/// DuckDB connection wrapper implementing the Connection trait
pub struct DuckDbConnection {
    pub(crate) session: Arc<Session>,
    interrupt: Arc<InterruptHandle>,
    cancel_presses: Arc<AtomicU64>,
    path: String,
    closed: AtomicBool,
    pub(crate) schema_engine: SchemaEngine,
}

impl DuckDbConnection {
    /// Create a new DuckDB connection wrapper
    pub fn new(connection: duckdb::Connection, path: String) -> Self {
        Self::open(connection, path, None, false)
    }

    pub(crate) fn open(
        connection: duckdb::Connection,
        path: String,
        instance: Option<Arc<Instance>>,
        read_only: bool,
    ) -> Self {
        let interrupt = connection.interrupt_handle();
        let session = Arc::new(Session::new(connection, instance, read_only));
        let schema_engine = SchemaEngine::new(
            Arc::new(DuckDbCatalog::new(session.clone())),
            Arc::new(DefaultDialect),
        );
        Self {
            session,
            interrupt,
            cancel_presses: Arc::default(),
            path,
            closed: AtomicBool::new(false),
            schema_engine,
        }
    }

    /// Get the database path
    pub fn path(&self) -> &str {
        &self.path
    }

    #[cfg(test)]
    /// Check if this is an in-memory database
    pub fn is_memory(&self) -> bool {
        self.path == ":memory:"
    }

    fn ensure_not_closed(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(ZqlzError::Driver("Connection is closed".to_string()));
        }
        Ok(())
    }

    /// The table or view that `name` means, as its namespace and own name. Callers pass a bare
    /// name, or `schema.name` joined without quotes, where only the catalog can tell a schema
    /// from a dot in the name.
    pub(crate) fn locate_relation(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> Result<Option<(Namespace, String)>> {
        let namespaces = self.session.namespaces()?;
        let home = self.session.home();
        let mut candidates: Vec<(Option<String>, String)> = Vec::new();
        match schema {
            Some(schema) => {
                candidates.push((Some(schema.to_string()), name.to_string()));
                if let Some(bare) = name
                    .strip_prefix(schema)
                    .and_then(|rest| rest.strip_prefix('.'))
                {
                    candidates.push((Some(schema.to_string()), bare.to_string()));
                }
            }
            None => {
                candidates.push((None, name.to_string()));
                candidates.push((Some("temp.main".to_string()), name.to_string()));
                let mut parts = names::split_path(name);
                if parts.len() > 1
                    && let Some(last) = parts.pop()
                {
                    let path = names::join_path(parts.iter().map(String::as_str));
                    candidates.push((Some(path), last));
                }
            }
        }
        for (schema, name) in candidates {
            let Some(namespace) = names::find_namespace(&namespaces, schema.as_deref(), home)
            else {
                continue;
            };
            let found = self.session.query(
                "SELECT name FROM (
                    SELECT database_name, schema_oid, table_name AS name FROM duckdb_tables()
                    UNION ALL
                    SELECT database_name, schema_oid, view_name FROM duckdb_views()
                 )
                 WHERE database_name = ? AND schema_oid = ? AND lower(name) = lower(?)
                 ORDER BY name <> ? LIMIT 1",
                &[
                    Value::String(namespace.database.clone()),
                    Value::Int64(namespace.schema_oid),
                    Value::String(name.clone()),
                    Value::String(name),
                ],
            )?;
            if let Some(Value::String(name)) = found.rows.first().and_then(|row| row.get(0)) {
                return Ok(Some((namespace.clone(), name.clone())));
            }
        }
        Ok(None)
    }
}

impl std::fmt::Debug for DuckDbConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbConnection")
            .field("path", &self.path)
            .field("closed", &self.closed.load(Ordering::SeqCst))
            .finish()
    }
}

#[async_trait]
impl Connection for DuckDbConnection {
    fn driver_name(&self) -> &str {
        "duckdb"
    }

    fn dialect_id(&self) -> Option<&'static str> {
        Some("duckdb")
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn connected_database(&self) -> Option<String> {
        Some(self.session.home().to_string())
    }

    fn is_busy(&self) -> bool {
        self.session.connection.is_locked()
    }

    fn object_replace_capabilities(&self) -> zqlz_core::ObjectReplaceCapabilities {
        use zqlz_core::{ObjectType, ReplaceForm};
        zqlz_core::ObjectReplaceCapabilities::new(false).with(
            &[ObjectType::View, ObjectType::Function, ObjectType::Trigger],
            ReplaceForm::OrReplace,
        )
    }

    /// DuckDB exposes a `rowid` pseudocolumn on base tables, which identifies a
    /// row that no key covers.
    async fn single_row_dml_scope(
        &self,
        qualified_table: &str,
        where_clause: &str,
    ) -> SingleRowDmlScope {
        SingleRowDmlScope::by_row_identity("rowid", qualified_table, where_clause)
    }

    async fn resolve_scope(&self, scope: ConnectionScope) -> Result<ResolvedConnectionScope> {
        let mut resolved = ResolvedConnectionScope::default_scope();
        resolved.requested_scope = scope.clone();

        let namespace = match scope {
            ConnectionScope::KeyValueDatabase(index) => {
                resolved.normalized_scope = ConnectionScope::KeyValueDatabase(index);
                return Ok(resolved);
            }
            ConnectionScope::Default => {
                resolved.normalized_scope = ConnectionScope::Default;
                "main".to_string()
            }
            ConnectionScope::Database(name) | ConnectionScope::Namespace(name) => {
                let name = name.trim().to_string();
                // A database's own name stands for its main schema.
                let namespace = names::find_namespace(
                    &self.session.namespaces()?,
                    Some(&name),
                    self.session.home(),
                )
                .map_or(name, |namespace| namespace.id.clone());
                resolved.normalized_scope = ConnectionScope::Namespace(namespace.clone());
                namespace
            }
        };
        resolved.effective_database = Some(namespace.clone());
        resolved.effective_namespace = Some(namespace.clone());
        resolved.introspection_scope = Some(namespace);
        Ok(resolved)
    }

    async fn current_database_name(&self) -> Result<Option<String>> {
        Ok(Some(self.session.home().to_string()))
    }

    async fn current_namespace_name(&self) -> Result<Option<String>> {
        self.resolve_session_namespace().await
    }

    async fn resolve_session_namespace(&self) -> Result<Option<String>> {
        let result = self
            .session
            .query("SELECT current_database(), current_schema()", &[])?;
        let text = |index: usize| {
            result
                .rows
                .first()
                .and_then(|row| row.get(index))
                .and_then(Value::as_str)
        };
        let (Some(database), Some(schema)) = (text(0), text(1)) else {
            return Ok(None);
        };
        // `current_schema()` already writes a nested schema as a dotted path.
        Ok(Some(if database == self.session.home() {
            schema.to_string()
        } else {
            format!("{}.{schema}", names::join_path([database]))
        }))
    }

    fn set_session_namespace_sql(&self, namespace: &str) -> Option<String> {
        let namespace = namespace.trim();
        if namespace.is_empty() {
            return None;
        }
        let known = self.session.namespaces().ok()?;
        let found = names::find_namespace(&known, Some(namespace), self.session.home())?;
        let path = names::quote_path(&found.id);
        Some(if found.home {
            format!("USE {}.{path}", quote(self.session.home()))
        } else {
            format!("USE {path}")
        })
    }

    fn has_session_namespace(&self) -> bool {
        true
    }

    fn explain_config(&self) -> ExplainConfig {
        crate::dialect::explain_config()
    }

    /// DuckDB's JSON plan is parsed by `zqlz_drivers::explain`, which picks the parser by
    /// dialect.
    fn explain_parser_kind(&self) -> ExplainParserKind {
        ExplainParserKind::Raw
    }

    fn render_table_reference(&self, table_name: &str) -> String {
        match self.locate_relation(None, table_name) {
            Ok(Some((namespace, name))) => {
                self.render_qualified_name(&SqlObjectName::with_namespace(namespace.id, name))
            }
            _ => table_name.to_string(),
        }
    }

    fn render_qualified_name(&self, object_name: &SqlObjectName) -> String {
        let rendered = names::render(object_name);
        let Some(namespace) = &object_name.namespace else {
            return rendered;
        };
        let home = self.session.home();
        if *self.session.current.lock() == home {
            return rendered;
        }
        let in_home = self.session.namespaces().is_ok_and(|namespaces| {
            names::find_namespace(&namespaces, Some(namespace), home)
                .is_some_and(|namespace| namespace.home)
        });
        if in_home {
            format!("{}.{rendered}", quote(home))
        } else {
            rendered
        }
    }

    /// Nested values and `VARIANT` are read as JSON, floats and times as their own types. Only a
    /// comparison in the column's own type finds them again.
    fn typed_value_match_sql(
        &self,
        column: &str,
        value: &Value,
        column_type: &str,
        _exact: bool,
    ) -> Option<Option<String>> {
        let column = quote(column);
        if value.is_null() || column_type.trim().is_empty() || column_type == "UNKNOWN" {
            return None;
        }
        if is_variant(column_type) {
            return Some(Some(format!(
                "to_json({column})::VARCHAR = ({}::JSON)::VARCHAR",
                names::literal(&crate::values::plain_text(value))
            )));
        }
        // A union reads as its active member, which does not say which member it was.
        if column_type.trim().to_ascii_uppercase().starts_with("UNION") {
            return Some(None);
        }
        is_nested_type(column_type)
            .then(|| Some(format!("{column} = {}", typed_literal(value, column_type))))
    }

    fn supports_import_named_enum_types(&self) -> bool {
        true
    }

    async fn export_named_enum_definitions(
        &self,
    ) -> Result<Vec<(String, SqlObjectName, Vec<String>)>> {
        let namespaces = self.session.namespaces()?;
        let result = self.session.query(
            "SELECT schema_oid, type_name, to_json(labels)::VARCHAR FROM duckdb_types()
             WHERE NOT internal AND logical_type = 'ENUM' AND database_name = ?
             ORDER BY type_name",
            &[Value::String(self.session.home().to_string())],
        )?;
        Ok(result
            .rows
            .iter()
            .filter_map(|row| {
                let schema_oid = row.get(0)?.as_i64()?;
                let name = row.get(1)?.as_str()?.to_string();
                let labels: Vec<String> = serde_json::from_str(row.get(2)?.as_str()?).ok()?;
                let namespace = namespaces
                    .iter()
                    .find(|namespace| namespace.home && namespace.schema_oid == schema_oid)?;
                // A column of an enum type is described by its labels, not the type's name.
                let spelled = format!(
                    "ENUM({})",
                    labels
                        .iter()
                        .map(|label| names::literal(label))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                Some((
                    spelled,
                    SqlObjectName::with_namespace(namespace.id.clone(), name),
                    labels,
                ))
            })
            .collect())
    }

    async fn estimated_row_count(&self, table_name: &SqlObjectName) -> Result<Option<u64>> {
        let Some((namespace, name)) =
            self.locate_relation(table_name.namespace.as_deref(), &table_name.name)?
        else {
            return Ok(None);
        };
        let result = self.session.query(
            "SELECT estimated_size FROM duckdb_tables()
             WHERE database_name = ? AND schema_oid = ? AND table_name = ?",
            &[
                Value::String(namespace.database),
                Value::Int64(namespace.schema_oid),
                Value::String(name),
            ],
        )?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0))
            .and_then(Value::as_i64)
            .and_then(|rows| u64::try_from(rows).ok()))
    }

    fn dump_sql_literal(&self, value: &Value, data_type: &str) -> Option<String> {
        match value {
            Value::Null => None,
            Value::Bytes(_) => Some(format!(
                "{}::BLOB",
                names::literal(&crate::values::plain_text(value))
            )),
            _ if is_nested_type(data_type) => Some(typed_literal(value, data_type)),
            Value::Float32(v) if !v.is_finite() => Some(format!("'{v}'::FLOAT")),
            Value::Float64(v) if !v.is_finite() => Some(format!("'{v}'::DOUBLE")),
            _ => None,
        }
    }

    fn rename_table_sql(&self, table_name: &SqlObjectName, new_table_name: &str) -> Result<String> {
        Ok(format!(
            "ALTER TABLE {} RENAME TO {}",
            self.render_qualified_name(table_name),
            quote(new_table_name)
        ))
    }

    fn drop_table_sql(
        &self,
        table_name: &SqlObjectName,
        options: DropTableOptions,
    ) -> Result<String> {
        Ok(self.drop_sql("TABLE", table_name, options.if_exists, options.cascade))
    }

    fn drop_view_sql(&self, view_name: &SqlObjectName, options: DropViewOptions) -> Result<String> {
        Ok(self.drop_sql("VIEW", view_name, options.if_exists, options.cascade))
    }

    fn drop_trigger_sql(
        &self,
        trigger_name: &SqlObjectName,
        table_name: Option<&SqlObjectName>,
        options: DropTriggerOptions,
    ) -> Result<String> {
        let table_name = table_name.ok_or_else(|| {
            ZqlzError::NotSupported("Dropping a DuckDB trigger needs its table".to_string())
        })?;
        Ok(format!(
            "DROP TRIGGER {}{} ON {}",
            if options.if_exists { "IF EXISTS " } else { "" },
            quote(&trigger_name.name),
            self.render_qualified_name(table_name)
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
            quoted_list(projected_columns)
        };
        let mut sql = format!(
            "SELECT {projection} FROM {}",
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
            quoted_list(projected_columns),
            self.render_qualified_name(table_name)
        );
        if let Some(where_clause_sql) = where_clause_sql {
            sql.push_str(" WHERE ");
            sql.push_str(where_clause_sql);
        }
        if !order_by_columns.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&quoted_list(order_by_columns));
        }
        sql.push_str(&format!(" LIMIT {limit}"));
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
        Ok(format!(
            "INSERT INTO {} ({}) VALUES ({placeholders})",
            self.render_qualified_name(table_name),
            quoted_list(column_names),
        ))
    }

    fn performance_metrics_query_sql(&self) -> Result<String> {
        Ok("SELECT
                (SELECT sum(memory_usage_bytes) FROM duckdb_memory())::BIGINT AS memory_bytes,
                (SELECT sum(temporary_storage_bytes) FROM duckdb_memory())::BIGINT AS temporary_bytes,
                current_setting('memory_limit') AS memory_limit,
                current_setting('threads')::BIGINT AS threads,
                size.database_size,
                size.wal_size,
                size.used_blocks,
                size.free_blocks
            FROM pragma_database_size() size
            WHERE size.database_name = current_database()"
            .to_string())
    }

    /// Like the shared version, but a value for a nested or `VARIANT` column is written through
    /// JSON: bound as plain text, a `MAP` refuses it and a `VARIANT` stores the text itself.
    async fn update_cell(&self, request: CellUpdateRequest) -> Result<u64> {
        let binds_value = request.new_value.is_some();
        let (where_clause, mut params) = match &request.row_identifier {
            RowIdentifier::RowIndex(_) => {
                return Err(ZqlzError::NotSupported(
                    "Updating a DuckDB row by its position is not supported".to_string(),
                ));
            }
            RowIdentifier::PrimaryKey(values) => {
                full_row_match_where_clause(self, values, usize::from(binds_value))
            }
            RowIdentifier::FullRow(values) => typed_full_row_match_where_clause(
                self,
                values,
                &request.row_column_types,
                usize::from(binds_value),
            ),
        };
        let table = self.render_table_reference(&request.table_name);
        let scope = match &request.row_identifier {
            RowIdentifier::FullRow(_) => self.single_row_dml_scope(&table, &where_clause).await,
            _ => SingleRowDmlScope::Unsupported,
        };
        let (where_clause, suffix) = scope.apply(&where_clause);

        let column = quote(&request.column_name);
        let assigned = match &request.new_value {
            None => "NULL".to_string(),
            Some(value) => {
                params.insert(0, value.clone());
                let placeholder = self.format_bind_placeholder(0);
                match request.column_type.as_deref().map(str::trim) {
                    Some(declared)
                        if is_nested_type(declared)
                            && crate::values::is_json_text(value)
                            && !declared.to_ascii_uppercase().starts_with("UNION") =>
                    {
                        format!("({placeholder}::VARCHAR::JSON)::{declared}")
                    }
                    _ => placeholder,
                }
            }
        };
        let sql = format!("UPDATE {table} SET {column} = {assigned} WHERE {where_clause}{suffix}");
        Ok(self.execute(&sql, &params).await?.affected_rows)
    }

    #[tracing::instrument(skip_all)]
    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        self.ensure_not_closed()?;
        self.session.execute(sql, params)
    }

    #[tracing::instrument(skip_all)]
    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        self.session.query(sql, params)
    }

    /// The connection is one session behind a lock, so every later call runs inside the
    /// transaction until it ends.
    async fn begin_transaction(&self) -> Result<Box<dyn Transaction>> {
        self.ensure_not_closed()?;
        self.session.begin()?;
        Ok(Box::new(DuckDbTransaction {
            session: self.session.clone(),
            finished: false,
        }))
    }

    async fn transaction_open(&self) -> Option<bool> {
        Some(!self.session.connection.lock().is_autocommit())
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        tracing::debug!("DuckDB connection closed");
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn requires_heartbeat(&self) -> bool {
        false
    }

    fn as_schema_introspection(&self) -> Option<&dyn zqlz_core::SchemaIntrospection> {
        Some(self)
    }

    fn cancel_handle(&self) -> Option<Arc<dyn QueryCancelHandle>> {
        Some(Arc::new(DuckDbCancelHandle {
            interrupt: self.interrupt.clone(),
            presses: self.cancel_presses.clone(),
        }))
    }
}

impl DuckDbConnection {
    fn drop_sql(&self, kind: &str, name: &SqlObjectName, if_exists: bool, cascade: bool) -> String {
        format!(
            "DROP {kind} {}{}{}",
            if if_exists { "IF EXISTS " } else { "" },
            self.render_qualified_name(name),
            if cascade { " CASCADE" } else { "" }
        )
    }
}

fn quoted_list(columns: &[String]) -> String {
    columns
        .iter()
        .map(|column| quote(column))
        .collect::<Vec<_>>()
        .join(", ")
}

struct DuckDbTransaction {
    session: Arc<Session>,
    finished: bool,
}

impl DuckDbTransaction {
    fn finish(&mut self, statement: &str) -> Result<()> {
        self.finished = true;
        self.session.control_transaction(statement)
    }
}

impl Drop for DuckDbTransaction {
    fn drop(&mut self) {
        if !self.finished
            && let Err(error) = self.finish("ROLLBACK")
        {
            tracing::error!(%error, "rolling back an abandoned DuckDB transaction failed");
        }
    }
}

#[async_trait]
impl Transaction for DuckDbTransaction {
    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.finish("COMMIT")
    }

    async fn rollback(mut self: Box<Self>) -> Result<()> {
        self.finish("ROLLBACK")
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.session.query(sql, params)
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        self.session.execute(sql, params)
    }
}

struct Outcome {
    result: QueryResult,
    returns_rows: bool,
}

/// DuckDB's own message, which already names its kind (`Binder Error: …`).
pub(crate) fn duckdb_error(error: duckdb::Error) -> ZqlzError {
    let message = error.to_string();
    if message.starts_with("INTERRUPT Error") {
        ZqlzError::Cancelled
    } else {
        ZqlzError::Other(message)
    }
}

/// Runs `sql` in a transaction that refuses writes to every database, unless one is open.
fn run_read_only(connection: &duckdb::Connection, sql: &str, params: &[Value]) -> Result<Outcome> {
    // Ending the transaction would end the protection.
    let ends_transaction = split_sql_statements_for_dialect(sql, SqlLexDialect::Standard)
        .iter()
        .any(|statement| {
            leading_sql_words(statement, 1).iter().any(|word| {
                matches!(
                    word.as_str(),
                    "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT"
                )
            })
        });
    if ends_transaction {
        return Err(ZqlzError::NotSupported(
            "This connection is read-only and manages its own transactions".to_string(),
        ));
    }
    if !connection.is_autocommit() {
        return run(connection, sql, params);
    }
    connection
        .execute_batch("BEGIN TRANSACTION READ ONLY")
        .map_err(duckdb_error)?;
    let outcome = run(connection, sql, params);
    let finish = if outcome.is_ok() {
        "COMMIT"
    } else {
        "ROLLBACK"
    };
    connection.execute_batch(finish).map_err(duckdb_error)?;
    outcome
}

fn run(connection: &duckdb::Connection, sql: &str, params: &[Value]) -> Result<Outcome> {
    let start = std::time::Instant::now();
    // Preparing runs every statement of a script but the last.
    let mut statement = connection.prepare(sql).map_err(duckdb_error)?;
    let shapes: Vec<ColumnShape> = (0..statement.column_count())
        .map(|index| ColumnShape::of(&statement.column_logical_type(index)))
        .collect();

    let mut described = None;
    if shapes
        .iter()
        .any(|shape| shape.transfer != Transfer::Native)
    {
        (statement, described) = prepare_converting(connection, sql, params, &shapes)?;
    } else if shapes.iter().any(|shape| shape.type_name.contains("[?]")) {
        // The client library does not say how long an array is.
        described = describe(
            connection,
            last_statement(sql).as_deref().unwrap_or(sql),
            params,
        )
        .ok();
    }

    for (index, value) in params.iter().enumerate() {
        statement
            .raw_bind_parameter(index + 1, Param(value))
            .map_err(duckdb_error)?;
    }
    statement.raw_execute().map_err(duckdb_error)?;

    let column_count = statement.column_count();
    // A bare `?` has no column, or no type, until it is bound.
    let mut shapes = shapes;
    if shapes.len() != column_count {
        shapes = (0..column_count)
            .map(|index| ColumnShape::of(&statement.column_logical_type(index)))
            .collect();
    }
    let names: Vec<String> = match described {
        Some(columns) => columns
            .into_iter()
            .zip(&mut shapes)
            .map(|((name, type_name), shape)| {
                shape.type_name = type_name;
                name
            })
            .collect(),
        None => (0..column_count)
            .map(|index| statement.column_name(index).cloned().unwrap_or_default())
            .collect(),
    };

    let mut rows = Vec::new();
    let mut cursor = statement.raw_query();
    while let Some(row) = cursor.next().map_err(duckdb_error)? {
        let mut values = Vec::with_capacity(column_count);
        for (index, shape) in shapes.iter().enumerate() {
            let value = row.get(index).map_err(duckdb_error)?;
            values.push(shape.read(value));
        }
        rows.push(values);
    }

    let affected_rows = affected_rows(sql, &names, &rows);
    let returns_rows = affected_rows.is_none();
    let (names, shapes, rows) = if returns_rows {
        (names, shapes, rows)
    } else {
        Default::default()
    };
    let columns = names
        .iter()
        .zip(&shapes)
        .enumerate()
        .map(|(ordinal, (name, shape))| ColumnMeta {
            name: name.clone(),
            data_type: shape.type_name.clone(),
            nullable: true,
            ordinal,
            max_length: None,
            precision: None,
            scale: None,
            auto_increment: false,
            default_value: None,
            comment: None,
            enum_values: None,
        })
        .collect();
    let execution_time_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
    tracing::debug!(rows = rows.len(), execution_time_ms, "DuckDB statement ran");

    Ok(Outcome {
        returns_rows,
        result: QueryResult {
            id: Uuid::new_v4(),
            columns,
            rows: rows
                .into_iter()
                .map(|values| Row::new(names.clone(), values))
                .collect(),
            total_rows: None,
            is_estimated_total: false,
            affected_rows: affected_rows.unwrap_or(0),
            execution_time_ms,
            warnings: Vec::new(),
        },
    })
}

/// The name and the full type of a column.
type DescribedColumn = (String, String);

/// The last statement again, with the columns the client library cannot carry converted to text
/// or JSON, and the columns as DuckDB describes them.
///
/// What a write returns cannot be described, so all of it is converted to text, which keeps the
/// names of the columns.
fn prepare_converting<'connection>(
    connection: &'connection duckdb::Connection,
    sql: &str,
    params: &[Value],
    shapes: &[ColumnShape],
) -> Result<(duckdb::Statement<'connection>, Option<Vec<DescribedColumn>>)> {
    let last = last_statement(sql).unwrap_or_else(|| sql.to_string());
    if leading_sql_words(&last, 1)
        .iter()
        .any(|word| matches!(word.as_str(), "INSERT" | "UPDATE" | "DELETE" | "MERGE"))
    {
        let returning = connection
            .prepare(&format!(
                "WITH returned AS (\n{last}\n) SELECT COLUMNS(*)::VARCHAR FROM returned"
            ))
            .map_err(duckdb_error)?;
        return Ok((returning, None));
    }
    let columns = describe(connection, &last, params);
    let aliases: Vec<String> = (0..shapes.len()).map(|index| format!("c{index}")).collect();
    let projection = shapes
        .iter()
        .zip(&aliases)
        .map(|(shape, alias)| match shape.transfer {
            Transfer::Native => alias.clone(),
            Transfer::Text => format!("{alias}::VARCHAR AS {alias}"),
            Transfer::Json => format!("to_json({alias})::VARCHAR AS {alias}"),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let converting = format!(
        "SELECT {projection} FROM (\n{last}\n) AS converted({})",
        aliases.join(", ")
    );
    columns
        .and_then(|columns| Ok((connection.prepare(&converting)?, Some(columns))))
        .map_err(|error| {
            let types = shapes
                .iter()
                .filter(|shape| shape.transfer != Transfer::Native)
                .map(|shape| shape.type_name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            ZqlzError::Other(format!(
                "This statement returns {types}, which can only be read from a query. \
                 Convert the column in the statement, for example with to_json(column) or \
                 column::VARCHAR. ({error})"
            ))
        })
}

/// Preparing a script leaves its last statement as the one whose result is read.
fn last_statement(sql: &str) -> Option<String> {
    split_sql_statements_for_dialect(sql, SqlLexDialect::Standard)
        .into_iter()
        .rfind(|statement| !statement.trim().is_empty())
        .map(|statement| statement.trim().trim_end_matches(';').to_string())
}

fn describe(
    connection: &duckdb::Connection,
    statement: &str,
    params: &[Value],
) -> duckdb::Result<Vec<DescribedColumn>> {
    let mut describe = connection.prepare(&format!(
        "SELECT column_name, column_type FROM (DESCRIBE {statement}\n)"
    ))?;
    describe
        .query_map(duckdb::params_from_iter(params.iter().map(Param)), |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect()
}

/// The rows a statement changed, or `None` when what it returned is a result to show.
///
/// DuckDB answers a write with one row holding the number of rows and any other command with an
/// empty result, under a column named `Count` or `Success`. Only the statement itself tells
/// those from a query that happens to name its column so.
fn affected_rows(sql: &str, names: &[String], rows: &[Vec<Value>]) -> Option<u64> {
    let [name] = names else {
        return names.is_empty().then_some(0);
    };
    if !matches!(name.as_str(), "Count" | "Success") || is_query(sql) {
        return None;
    }
    let count = rows.first().and_then(|row| row.first());
    Some(
        count
            .and_then(Value::as_i64)
            .and_then(|count| u64::try_from(count).ok())
            .unwrap_or(0),
    )
}

fn is_query(sql: &str) -> bool {
    let words = last_statement(sql)
        .map(|statement| leading_sql_words(&statement, usize::MAX))
        .unwrap_or_default();
    match words.first().map(String::as_str) {
        Some("WITH") => !words
            .iter()
            .any(|word| matches!(word.as_str(), "INSERT" | "UPDATE" | "DELETE" | "MERGE")),
        Some(first) => matches!(
            first,
            "SELECT" | "FROM" | "VALUES" | "TABLE" | "PIVOT" | "UNPIVOT" | "SUMMARIZE" | "DESCRIBE"
        ),
        None => false,
    }
}
