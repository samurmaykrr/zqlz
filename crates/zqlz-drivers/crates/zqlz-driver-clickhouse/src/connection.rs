//! A connection to one ClickHouse server.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use async_trait::async_trait;
use uuid::Uuid;
use zqlz_core::{
    AffectedRowCountFidelity, CellUpdateRequest, Connection, ConnectionScope, DropTableOptions,
    DropTriggerOptions, DropViewOptions, ExplainConfig, ExplainParserKind, ImportSemanticDefault,
    ObjectReplaceCapabilities, ObjectType, QueryCancelHandle, QueryResult, ReplaceForm,
    ResolvedConnectionScope, Result, RowIdentifier, SingleRowDmlScope, SqlObjectName,
    StatementResult, TableRef, Transaction, Value, ZqlzError, full_row_match_where_clause,
    row_match_where_clause,
};
use zqlz_schema_engine::{DefaultDialect, SchemaEngine};
use zqlz_ssh_tunnel::SshTunnel;

use crate::catalog::ClickHouseCatalog;
use crate::client::{self, Client, MAPS_AS_PAIRS, Request, Running, SessionId};
use crate::panel::SystemTables;
use crate::{dialect, sql, types};

const SUBQUERIES_FIRST: &str = "mutations_execute_subqueries_on_initiator = 1";

/// What the server said about itself when the connection opened.
#[derive(Debug, Clone, Default)]
pub(crate) struct ServerInfo {
    pub(crate) version: String,
}

impl ServerInfo {
    /// Whether the server is at least version `major.minor`. A version that cannot be read
    /// counts as new, so that a custom build is not denied anything.
    pub(crate) fn is_at_least(&self, major: u32, minor: u32) -> bool {
        let mut parts = self.version.split('.').map(str::parse::<u32>);
        match (parts.next(), parts.next()) {
            (Some(Ok(server_major)), Some(Ok(server_minor))) => {
                (server_major, server_minor) >= (major, minor)
            }
            _ => true,
        }
    }
}

/// A `ClickHouse` connection.
pub struct ClickHouseConnection {
    client: Client,
    database: String,
    /// The database that `USE` last chose.
    current_database: Mutex<String>,
    /// Keeps `SET`, `USE` and temporary tables between queries. The server runs one query of a
    /// session at a time, so reads of the catalog go without it.
    session: Option<SessionId>,
    session_queue: tokio::sync::Mutex<()>,
    running: Arc<Running>,
    closed: AtomicBool,
    /// Engine of each table last listed, by database and name.
    engines: Mutex<HashMap<(String, String), String>>,
    system_tables: Mutex<Option<Arc<SystemTables>>>,
    pub(crate) cluster: Option<String>,
    pub(crate) server: ServerInfo,
    pub(crate) schema_engine: SchemaEngine,
    _tunnel: Option<SshTunnel>,
}

pub(crate) struct ConnectionParts {
    pub(crate) client: Client,
    pub(crate) database: String,
    pub(crate) session: Option<SessionId>,
    pub(crate) cluster: Option<String>,
    pub(crate) server: ServerInfo,
    pub(crate) tunnel: Option<SshTunnel>,
}

impl ClickHouseConnection {
    pub(crate) fn new(parts: ConnectionParts) -> Self {
        let running = Arc::new(Running::default());
        let catalog = ClickHouseCatalog::new(
            CatalogReader {
                client: parts.client.clone(),
                database: parts.database.clone(),
                running: running.clone(),
            },
            parts.server.version.clone(),
        );
        Self {
            client: parts.client,
            current_database: Mutex::new(parts.database.clone()),
            database: parts.database,
            session: parts.session,
            session_queue: tokio::sync::Mutex::new(()),
            running,
            closed: AtomicBool::new(false),
            engines: Mutex::default(),
            system_tables: Mutex::default(),
            cluster: parts.cluster,
            server: parts.server,
            schema_engine: SchemaEngine::new(Arc::new(catalog), Arc::new(DefaultDialect)),
            _tunnel: parts.tunnel,
        }
    }

    /// The database the connection was opened with.
    pub fn database(&self) -> &str {
        &self.database
    }

    fn current_database(&self) -> String {
        self.current_database
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn ensure_not_closed(&self) -> Result<()> {
        if self.is_closed() {
            return Err(ZqlzError::Connection("Connection is closed".to_string()));
        }
        Ok(())
    }

    async fn run(&self, sql: &str, params: &[Value], wait_for_end: bool) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        let sql = sql::bind(sql, params)?;
        let _turn = match self.session {
            Some(_) => Some(self.session_queue.lock().await),
            None => None,
        };
        let query_id = Uuid::new_v4().to_string();
        let chosen_database = used_database(&sql);
        let request = Request {
            sql,
            database: Some(self.current_database()),
            session: self.session.clone(),
            query_id: Some(query_id.clone()),
            wait_for_end,
        };
        let client = self.client.clone();
        let started = Instant::now();
        let response = self
            .running
            .run(&self.client, query_id, async move {
                client.send(&request).await
            })
            .await?;
        if let Some(database) = chosen_database {
            *self
                .current_database
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = database;
        }
        Ok(response.into_query_result(started.elapsed()))
    }

    /// Reads from the system tables, beside any query the user runs.
    pub(crate) async fn read_catalog(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        CatalogReader {
            client: self.client.clone(),
            database: self.database.clone(),
            running: self.running.clone(),
        }
        .read(sql, params)
        .await
    }

    pub(crate) fn remember_engines(
        &self,
        database: &str,
        tables: impl IntoIterator<Item = (String, String)>,
    ) {
        self.engines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(
                tables
                    .into_iter()
                    .map(|(table, engine)| ((database.to_string(), table), engine)),
            );
    }

    pub(crate) fn known_system_tables(&self) -> Option<Arc<SystemTables>> {
        self.system_tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn remember_system_tables(&self, tables: Arc<SystemTables>) {
        *self
            .system_tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(tables);
    }

    async fn count(&self, sql: &str) -> Result<i64> {
        let result = self.run(sql, &[], false).await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0)?.as_i64())
            .unwrap_or(0))
    }

    fn known_engine(&self, table: &SqlObjectName) -> Option<String> {
        let database = table
            .namespace
            .clone()
            .unwrap_or_else(|| self.current_database());
        self.engines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(database, table.name.clone()))
            .cloned()
    }

    /// `condition` for one of the rows it holds for.
    ///
    /// The subquery has to run once, before the change, which is what [`SUBQUERIES_FIRST`] is
    /// for. Otherwise each part runs it for itself, and any number of rows can change.
    fn one_row(&self, table: &str, condition: &str) -> String {
        if self.server.is_at_least(25, 8) {
            return format!(
                "(_part, _part_offset) = (SELECT _part, _part_offset FROM {table} WHERE {condition} LIMIT 1)"
            );
        }
        // Older servers cannot find a row by its place in a change, and a change that fails
        // half way blocks every later one. This refuses before it starts.
        format!(
            "{condition} AND (SELECT throwIf(count() > 1, 'Several rows are exactly the same, and this version of ClickHouse cannot change only one of them') FROM {table} WHERE {}) = 0",
            sql::again(condition)
        )
    }

    fn column_list(&self, columns: &[String]) -> String {
        columns
            .iter()
            .map(|column| self.quote_identifier(column))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Runs queries outside of the user's session.
#[derive(Clone)]
pub(crate) struct CatalogReader {
    client: Client,
    pub(crate) database: String,
    running: Arc<Running>,
}

impl CatalogReader {
    pub(crate) async fn read(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let query_id = Uuid::new_v4().to_string();
        let request = Request {
            sql: sql::bind(sql, params)?,
            database: Some(self.database.clone()),
            query_id: Some(query_id.clone()),
            ..Default::default()
        };
        let client = self.client.clone();
        let started = Instant::now();
        let response = self
            .running
            .run(&self.client, query_id, async move {
                client.send(&request).await
            })
            .await?;
        Ok(response.into_query_result(started.elapsed()))
    }
}

/// The first word of a statement and what follows it, past any comments.
fn first_word(sql: &str) -> Option<(&str, &str)> {
    let mut rest = sql.trim_start();
    loop {
        let after = if rest.starts_with("--") {
            rest.split_once('\n')?.1
        } else if rest.starts_with("/*") {
            rest.split_once("*/")?.1
        } else {
            return rest.split_once(char::is_whitespace);
        };
        rest = after.trim_start();
    }
}

/// The database that the statement `USE name` or `USE DATABASE name` changes to.
fn used_database(sql: &str) -> Option<String> {
    let (keyword, mut name) = first_word(sql)?;
    if !keyword.eq_ignore_ascii_case("USE") {
        return None;
    }
    if let Some((word, after)) = name.trim_start().split_once(char::is_whitespace)
        && word.eq_ignore_ascii_case("DATABASE")
        && !after.trim_matches([';', ' ', '\n']).is_empty()
    {
        name = after;
    }
    let name = name.trim().trim_end_matches(';').trim_end();
    let quoted = ['`', '"'].into_iter().find_map(|quote| {
        let inner = name.strip_prefix(quote)?.strip_suffix(quote)?;
        Some(
            inner
                .replace(&format!("{quote}{quote}"), &quote.to_string())
                .replace("\\\\", "\\"),
        )
    });
    Some(quoted.unwrap_or_else(|| name.to_string())).filter(|name| !name.is_empty())
}

#[async_trait]
impl Connection for ClickHouseConnection {
    fn driver_name(&self) -> &str {
        "clickhouse"
    }

    fn dialect_id(&self) -> Option<&'static str> {
        Some("clickhouse")
    }

    fn quote_identifier(&self, identifier: &str) -> String {
        sql::quote_identifier(identifier)
    }

    fn render_table_reference(&self, table_name: &str) -> String {
        match TableRef::parse(table_name, Some("clickhouse"), None) {
            Ok(table) => self.render_qualified_name(&self.table_sql_name(&table)),
            Err(_) => self.quote_identifier(table_name),
        }
    }

    fn object_replace_capabilities(&self) -> ObjectReplaceCapabilities {
        ObjectReplaceCapabilities::new(false).with(
            &[ObjectType::View, ObjectType::Function],
            ReplaceForm::OrReplace,
        )
    }

    fn connected_database(&self) -> Option<String> {
        Some(self.database.clone())
    }

    fn table_sql_name(&self, table: &TableRef) -> SqlObjectName {
        // The database is the namespace; a ref from a database node carries it
        // as `database` alone.
        SqlObjectName {
            namespace: table.schema.clone().or_else(|| table.database.clone()),
            name: table.name.clone(),
        }
    }

    // Mutations and lightweight deletes run in the background of the server, which does not
    // say how many rows they changed, so a zero must never be read as "no row matched".
    fn affected_row_count_fidelity(&self) -> AffectedRowCountFidelity {
        AffectedRowCountFidelity::Unavailable
    }

    async fn resolve_scope(&self, scope: ConnectionScope) -> Result<ResolvedConnectionScope> {
        let mut resolved = ResolvedConnectionScope::default_scope();
        resolved.requested_scope = scope.clone();
        let (normalized, database) = match scope {
            ConnectionScope::Default => (ConnectionScope::Default, self.database.clone()),
            ConnectionScope::Database(name) | ConnectionScope::Namespace(name) => {
                let name = name.trim().to_string();
                (ConnectionScope::Database(name.clone()), name)
            }
            ConnectionScope::KeyValueDatabase(_) => {
                resolved.normalized_scope = scope;
                return Ok(resolved);
            }
        };
        resolved.normalized_scope = normalized;
        resolved.effective_database = Some(database.clone());
        resolved.effective_namespace = Some(database.clone());
        resolved.introspection_scope = Some(database);
        Ok(resolved)
    }

    async fn current_database_name(&self) -> Result<Option<String>> {
        Ok(Some(self.current_database()))
    }

    async fn current_namespace_name(&self) -> Result<Option<String>> {
        Ok(Some(self.current_database()))
    }

    async fn resolve_session_namespace(&self) -> Result<Option<String>> {
        Ok(Some(self.current_database()))
    }

    fn set_session_namespace_sql(&self, namespace: &str) -> Option<String> {
        Some(format!("USE {}", self.quote_identifier(namespace)))
    }

    fn supports_materialized_views(&self) -> bool {
        true
    }

    fn supports_top_level_triggers(&self) -> bool {
        false
    }

    /// `count()` without a condition is answered from the metadata.
    fn supports_fast_exact_count(&self) -> bool {
        true
    }

    fn semantic_default_sql(&self, kind: ImportSemanticDefault) -> Option<String> {
        Some(
            match kind {
                ImportSemanticDefault::CurrentUser => "currentUser()",
                ImportSemanticDefault::GeneratedUuid => "generateUUIDv4()",
            }
            .to_string(),
        )
    }

    fn generated_column_storage_keyword(&self, requested_stored: bool) -> &'static str {
        if requested_stored {
            "MATERIALIZED"
        } else {
            "ALIAS"
        }
    }

    fn dump_sql_literal(&self, value: &Value, _data_type: &str) -> Option<String> {
        sql::literal(value).ok()
    }

    fn search_text_cast_expression(&self, expression_sql: &str) -> String {
        format!("toString({expression_sql})")
    }

    fn explain_config(&self) -> ExplainConfig {
        dialect::explain_config()
    }

    fn explain_parser_kind(&self) -> ExplainParserKind {
        ExplainParserKind::Raw
    }

    /// `=` between two values of a type without its own text form, or with one that the server
    /// does not convert to, never matches, so those are compared as text or as the column's
    /// type.
    fn value_match_sql(&self, column_sql: &str, placeholder: &str, value: &Value) -> String {
        match value {
            Value::Float32(float) if float.is_nan() => {
                format!("(isNaN({column_sql}) AND isNaN({placeholder}))")
            }
            Value::Float64(float) if float.is_nan() => {
                format!("(isNaN({column_sql}) AND isNaN({placeholder}))")
            }
            // The state of an aggregate function has no `=`.
            Value::Bytes(_) => format!("hex({column_sql}) = hex({placeholder})"),
            // Tuples, maps and lists of them.
            Value::String(text) if text.starts_with(['(', '{', '[']) => {
                format!("toString({column_sql}) = {placeholder}")
            }
            Value::Array(_) => format!(
                "toString({column_sql}) = toString(CAST({placeholder}, toTypeName({column_sql})))"
            ),
            Value::Json(_) => format!(
                "toJSONString({column_sql}) = toJSONString(CAST({placeholder}, toTypeName({column_sql})))"
            ),
            _ => format!("{column_sql} = {placeholder}"),
        }
    }

    fn rename_table_sql(&self, table_name: &SqlObjectName, new_table_name: &str) -> Result<String> {
        let new_name = SqlObjectName {
            // Without its database the new name would move the table to the current one.
            namespace: table_name.namespace.clone(),
            name: new_table_name.to_string(),
        };
        Ok(format!(
            "RENAME TABLE {} TO {}",
            self.render_qualified_name(table_name),
            self.render_qualified_name(&new_name)
        ))
    }

    fn drop_table_sql(
        &self,
        table_name: &SqlObjectName,
        options: DropTableOptions,
    ) -> Result<String> {
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "ClickHouse does not support DROP TABLE ... CASCADE".to_string(),
            ));
        }
        let if_exists = if options.if_exists { "IF EXISTS " } else { "" };
        Ok(format!(
            "DROP TABLE {if_exists}{}",
            self.render_qualified_name(table_name)
        ))
    }

    fn drop_view_sql(&self, view_name: &SqlObjectName, options: DropViewOptions) -> Result<String> {
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "ClickHouse does not support DROP VIEW ... CASCADE".to_string(),
            ));
        }
        let if_exists = if options.if_exists { "IF EXISTS " } else { "" };
        Ok(format!(
            "DROP VIEW {if_exists}{}",
            self.render_qualified_name(view_name)
        ))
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
        let source = self.render_qualified_name(source_table_name);
        let target = self.render_qualified_name(new_table_name);
        // Only a clone keeps the engine, keys, indexes and TTL, and only MergeTree tables have
        // parts to clone.
        let can_clone = self
            .known_engine(source_table_name)
            .is_none_or(|engine| engine.contains("MergeTree"));
        Ok(if can_clone && self.server.is_at_least(24, 10) {
            format!("CREATE TABLE {target} CLONE AS {source}")
        } else {
            format!("CREATE TABLE {target} AS SELECT * FROM {source}")
        })
    }

    /// `DELETE` needs a condition and only works on MergeTree tables.
    fn clear_table_sql(&self, table_name: &SqlObjectName) -> Result<String> {
        self.truncate_table_sql(table_name)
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
            self.column_list(projected_columns)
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
            self.column_list(projected_columns),
            self.render_qualified_name(table_name)
        );
        if let Some(where_clause_sql) = where_clause_sql {
            sql.push_str(" WHERE ");
            sql.push_str(where_clause_sql);
        }
        if !order_by_columns.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&self.column_list(order_by_columns));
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
        Ok(format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.render_qualified_name(table_name),
            self.column_list(column_names),
            vec!["?"; value_count].join(", ")
        ))
    }

    async fn estimated_row_count(&self, table_name: &SqlObjectName) -> Result<Option<u64>> {
        let database = table_name
            .namespace
            .clone()
            .unwrap_or_else(|| self.current_database());
        let result = self
            .read_catalog(
                "SELECT total_rows FROM system.tables WHERE database = ? AND name = ?",
                &[
                    Value::String(database),
                    Value::String(table_name.name.clone()),
                ],
            )
            .await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0)?.as_i64())
            .and_then(|rows| u64::try_from(rows).ok()))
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

    /// A key does not have to be unique in ClickHouse, so rows that are equal in every column
    /// can only be told apart by where they are stored.
    async fn single_row_dml_scope(
        &self,
        qualified_table: &str,
        where_clause: &str,
    ) -> SingleRowDmlScope {
        SingleRowDmlScope::WhereClause(format!(
            "{} SETTINGS {SUBQUERIES_FIRST}",
            self.one_row(qualified_table, where_clause)
        ))
    }

    async fn update_cell(&self, request: CellUpdateRequest) -> Result<u64> {
        let (values, is_full_row) = match &request.row_identifier {
            RowIdentifier::RowIndex(_) => {
                return Err(ZqlzError::NotSupported(
                    "ClickHouse rows have no fixed position to update them by".to_string(),
                ));
            }
            RowIdentifier::PrimaryKey(values) => (values, false),
            RowIdentifier::FullRow(values) => (values, true),
        };
        let (condition, params) = if is_full_row {
            full_row_match_where_clause(self, values, 0)
        } else {
            row_match_where_clause(self, values, 0)
        };
        let condition = sql::bind(&condition, &params)?;
        let table = self.render_table_reference(&request.table_name);
        let count_matches = format!("SELECT count() FROM {table} WHERE {condition}");
        let matches = self.count(&count_matches).await?;
        if matches == 0 {
            return Err(ZqlzError::Query(
                "The row was not changed, because no row in the table has these values any more"
                    .to_string(),
            ));
        }
        if matches > 1 && !is_full_row {
            return Err(ZqlzError::Query(format!(
                "Nothing was changed, because {matches} rows have this key"
            )));
        }
        let has_copies = matches > 1;
        let condition = if has_copies {
            self.one_row(&table, &condition)
        } else {
            condition
        };
        let new_value = match (&request.new_value, &request.column_type) {
            (None, _) => "NULL".to_string(),
            (Some(value), Some(column_type)) => types::typed_literal(value, column_type)?,
            (Some(value), None) => sql::literal(value)?,
        };
        let statement = format!(
            "ALTER TABLE {table} UPDATE {} = {new_value} WHERE {condition} \
             SETTINGS mutations_sync = 1, {SUBQUERIES_FIRST}",
            self.quote_identifier(&request.column_name)
        );
        // A merge can move the chosen copy before it is changed, and then nothing is.
        for _ in 0..3 {
            self.run(&statement, &[], true).await?;
            if !has_copies || self.count(&count_matches).await? < matches {
                return Ok(1);
            }
        }
        Err(ZqlzError::Query(
            "Nothing was changed, because the table is being merged. Try again".to_string(),
        ))
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        let result = self.run(sql, params, true).await?;
        Ok(StatementResult {
            is_query: false,
            result: None,
            affected_rows: result.affected_rows,
            error: None,
        })
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.run(sql, params, false).await
    }

    async fn begin_transaction(&self) -> Result<Box<dyn Transaction>> {
        self.ensure_not_closed()?;
        Err(ZqlzError::NotSupported(
            "ClickHouse applies every statement on its own. On a server with experimental \
             transactions, run BEGIN TRANSACTION and COMMIT as statements."
                .into(),
        ))
    }

    fn is_busy(&self) -> bool {
        self.session.is_some() && self.session_queue.try_lock().is_err()
    }

    fn cancel_handle(&self) -> Option<Arc<dyn QueryCancelHandle>> {
        Some(self.running.clone())
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn as_schema_introspection(&self) -> Option<&dyn zqlz_core::SchemaIntrospection> {
        Some(self)
    }
}

impl std::fmt::Debug for ClickHouseConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseConnection")
            .field("database", &self.database)
            .field("server", &self.server)
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

/// Opens the connection: asks the server who it is, and finds out what it allows.
pub(crate) async fn open(
    mut client: Client,
    database: String,
    keep_session: bool,
    cluster: Option<String>,
    tunnel: Option<SshTunnel>,
) -> Result<ClickHouseConnection> {
    let connection_database = database.clone();
    let (client, server, session) = client::runtime()?
        .spawn(async move {
            let mut request = Request {
                sql: format!(
                    "SELECT version(), toString(getSetting('readonly')), \
                     toString((SELECT count() FROM system.settings WHERE name = '{MAPS_AS_PAIRS}'))"
                ),
                database: Some(database),
                ..Default::default()
            };
            client.sends_settings = false;
            let answer = client.send(&request).await?;
            let text = |index: usize| {
                let value = answer.rows.first()?.get(index)?;
                value.as_str().map(ToString::to_string)
            };
            let server = ServerInfo {
                version: text(0).unwrap_or_default(),
            };
            client.maps_as_pairs = text(2).as_deref() == Some("1");
            client.sends_settings = text(1).as_deref() != Some("1");
            if client.sends_settings {
                // Names a misspelled setting now rather than with the first query.
                client.send(&request).await?;
            } else if !client.settings.is_empty() {
                tracing::warn!(
                    "the ClickHouse user may not change settings, so the connection's own are left out"
                );
            }

            let mut session = None;
            if keep_session {
                // A server may allow less than its default of an hour.
                for timeout_seconds in [3600, 60] {
                    let candidate = SessionId {
                        id: format!("zqlz-{}", Uuid::new_v4()),
                        timeout_seconds,
                    };
                    request.session = Some(candidate.clone());
                    match client.send(&request).await {
                        Ok(_) => {
                            session = Some(candidate);
                            break;
                        }
                        Err(error) => {
                            tracing::warn!(%error, timeout_seconds, "ClickHouse refused a session");
                        }
                    }
                }
            }
            Ok::<_, ZqlzError>((client, server, session))
        })
        .await
        .map_err(|error| ZqlzError::Connection(format!("Connecting stopped: {error}")))??;
    Ok(ClickHouseConnection::new(ConnectionParts {
        client,
        database: connection_database,
        session,
        cluster,
        server,
        tunnel,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn use_statements_name_the_new_database() {
        for (sql, database) in [
            ("USE system", Some("system")),
            ("/* a */ use `a``b`;", Some("a`b")),
            ("-- x\nUSE DATABASE shop ;", Some("shop")),
            ("USE database", Some("database")),
            ("SELECT 1", None),
            ("USER x", None),
        ] {
            assert_eq!(used_database(sql).as_deref(), database, "{sql}");
        }
    }

    #[test]
    fn versions_are_compared_by_number() {
        let server = |version: &str| ServerInfo {
            version: version.to_string(),
        };
        assert!(server("24.10.1.1").is_at_least(24, 10));
        assert!(!server("24.8.14.39").is_at_least(24, 10));
        assert!(server("head").is_at_least(24, 10));
    }
}
