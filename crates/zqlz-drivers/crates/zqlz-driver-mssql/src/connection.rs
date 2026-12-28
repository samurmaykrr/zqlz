//! MS SQL Server connection implementation using tiberius

use async_trait::async_trait;
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tiberius::{AuthMethod, Client, ColumnData, Config, EncryptionLevel, Row as TiberiusRow};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use uuid::Uuid;
use zqlz_schema_engine::{DefaultDialect, SchemaEngine};

use crate::schema::MssqlCatalog;
use zqlz_core::{
    BindPlaceholderPolicy, CheckConstraintEnforcement, ColumnMeta, Connection, ConnectionScope,
    DropTableOptions, DropTriggerOptions, DropViewOptions, ExplainConfig, ExplainParserKind,
    ForeignKeyChecksSql, ImportIndexCapabilities, ImportSemanticDefault, QueryResult,
    ResolvedConnectionScope, Result, Row, SchemaIntrospection, SingleRowDmlScope, SqlObjectName,
    StatementResult, Transaction, Value, ZqlzError,
};

/// MS SQL Server connection errors
#[derive(Debug, thiserror::Error)]
pub enum MssqlConnectionError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Authentication failed: {0}")]
    AuthenticationFailed(String),

    #[error("Query execution failed: {0}")]
    QueryFailed(String),

    #[error("Type conversion error: {0}")]
    TypeConversion(String),

    #[error("Connection is closed")]
    ConnectionClosed,

    #[error("Tiberius error: {0}")]
    Tiberius(#[from] tiberius::error::Error),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

impl From<MssqlConnectionError> for ZqlzError {
    fn from(err: MssqlConnectionError) -> Self {
        ZqlzError::Driver(err.to_string())
    }
}

/// MS SQL Server connection using tiberius
pub struct MssqlConnection {
    client: Arc<Mutex<Client<Compat<TcpStream>>>>,
    closed: AtomicBool,
    database: Option<String>,
    pub(crate) schema_engine: SchemaEngine,
}

pub(crate) type MssqlClient = Arc<Mutex<Client<Compat<TcpStream>>>>;

impl MssqlConnection {
    /// Create a new MS SQL Server connection
    ///
    /// # Arguments
    /// * `host` - Server hostname
    /// * `port` - Server port (default 1433)
    /// * `database` - Database name (optional)
    /// * `username` - Username (None for Windows auth)
    /// * `password` - Password
    /// * `trust_cert` - Whether to trust server certificate (for dev/testing)
    #[tracing::instrument(skip(password))]
    pub async fn connect(
        host: &str,
        port: u16,
        database: Option<&str>,
        username: Option<&str>,
        password: Option<&str>,
        trust_cert: bool,
    ) -> std::result::Result<Self, MssqlConnectionError> {
        tracing::debug!("connecting to MS SQL Server at {}:{}", host, port);

        let mut config = Config::new();
        config.host(host);
        config.port(port);

        if let Some(db) = database {
            config.database(db);
        }

        if trust_cert {
            config.trust_cert();
        }

        config.encryption(EncryptionLevel::Required);

        match (username, password) {
            (Some(user), Some(pass)) => {
                config.authentication(AuthMethod::sql_server(user, pass));
            }
            (Some(user), None) => {
                config.authentication(AuthMethod::sql_server(user, ""));
            }
            (None, _) => {
                #[cfg(windows)]
                {
                    config.authentication(AuthMethod::Integrated);
                }
                #[cfg(not(windows))]
                {
                    return Err(MssqlConnectionError::AuthenticationFailed(
                        "Windows authentication is only supported on Windows".to_string(),
                    ));
                }
            }
        }

        let tcp = TcpStream::connect(config.get_addr())
            .await
            .map_err(|e| MssqlConnectionError::ConnectionFailed(e.to_string()))?;

        tcp.set_nodelay(true)?;
        let compat_stream = tcp.compat_write();

        let client = Client::connect(config, compat_stream)
            .await
            .map_err(|e| MssqlConnectionError::ConnectionFailed(e.to_string()))?;

        tracing::debug!("successfully connected to MS SQL Server");

        let client = Arc::new(Mutex::new(client));
        let database = database.map(String::from);
        let schema_engine = SchemaEngine::new(
            Arc::new(MssqlCatalog::new(client.clone(), database.clone())),
            Arc::new(DefaultDialect),
        );
        Ok(Self {
            client,
            closed: AtomicBool::new(false),
            database,
            schema_engine,
        })
    }

    /// Create connection from config with standard keys
    pub async fn from_config(
        config: &zqlz_core::ConnectionConfig,
    ) -> std::result::Result<Self, MssqlConnectionError> {
        let host = config
            .get_string("host")
            .unwrap_or_else(|| "localhost".to_string());
        let port = if config.port > 0 { config.port } else { 1433 };
        let database = config.get_string("database");
        let use_windows_auth = windows_auth_from_config(config);
        let (username, password) = if use_windows_auth {
            (None, None)
        } else {
            (
                config
                    .get_string("user")
                    .or_else(|| config.get_string("username")),
                config.get_string("password"),
            )
        };
        let trust_cert = trust_cert_from_config(config);

        Self::connect(
            &host,
            port,
            database.as_deref(),
            username.as_deref(),
            password.as_deref(),
            trust_cert,
        )
        .await
    }

    fn ensure_not_closed(&self) -> std::result::Result<(), MssqlConnectionError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(MssqlConnectionError::ConnectionClosed);
        }
        Ok(())
    }
}

pub(crate) fn trust_cert_from_config(config: &zqlz_core::ConnectionConfig) -> bool {
    fn is_truthy(value: &str) -> bool {
        value == "true" || value == "1"
    }

    config
        .params
        .get("trust_certificate")
        .map(String::as_str)
        .or_else(|| config.params.get("trust_cert").map(String::as_str))
        .map(is_truthy)
        .unwrap_or(false)
}

pub(crate) fn windows_auth_from_config(config: &zqlz_core::ConnectionConfig) -> bool {
    config
        .params
        .get("use_windows_auth")
        .map(String::as_str)
        .map(|value| value == "true" || value == "1")
        .unwrap_or(false)
}

#[async_trait]
impl Connection for MssqlConnection {
    fn driver_name(&self) -> &str {
        "mssql"
    }

    fn dialect_id(&self) -> Option<&'static str> {
        Some("mssql")
    }

    fn object_replace_capabilities(&self) -> zqlz_core::ObjectReplaceCapabilities {
        use zqlz_core::{ObjectType, ReplaceForm};
        // `CREATE OR ALTER` needs SQL Server 2016 SP1+; older releases are out of support.
        zqlz_core::ObjectReplaceCapabilities::new(false).with(
            &[
                ObjectType::View,
                ObjectType::Function,
                ObjectType::Procedure,
                ObjectType::Trigger,
            ],
            ReplaceForm::OrAlter,
        )
    }

    fn connected_database(&self) -> Option<String> {
        self.database.clone()
    }

    fn explain_config(&self) -> ExplainConfig {
        mssql_explain_config()
    }

    fn explain_parser_kind(&self) -> ExplainParserKind {
        ExplainParserKind::Raw
    }

    fn quote_identifier(&self, identifier: &str) -> String {
        crate::dialect::MssqlDialect::new().quote_identifier(identifier)
    }

    fn render_table_reference(&self, table_name: &str) -> String {
        match table_name.split_once('.') {
            Some((schema, table)) => {
                format!(
                    "{}.{}",
                    self.quote_identifier(schema),
                    self.quote_identifier(table)
                )
            }
            None => self.quote_identifier(table_name),
        }
    }

    /// `%%physloc%%` is the physical location of a row, which tells duplicate
    /// rows in a keyless table apart. T-SQL limits the subquery with `TOP`
    /// rather than `LIMIT`, so this cannot use the shared row-identity helper.
    async fn single_row_dml_scope(
        &self,
        qualified_table: &str,
        where_clause: &str,
    ) -> SingleRowDmlScope {
        SingleRowDmlScope::WhereClause(format!(
            "%%physloc%% IN (SELECT TOP 1 %%physloc%% FROM {qualified_table} WHERE {where_clause})"
        ))
    }

    fn requires_database_scoped_connection(&self) -> bool {
        true
    }

    async fn resolve_scope(&self, scope: ConnectionScope) -> Result<ResolvedConnectionScope> {
        let mut resolved = ResolvedConnectionScope::default_scope();
        resolved.requested_scope = scope.clone();

        match scope {
            ConnectionScope::Default => {
                resolved.normalized_scope = ConnectionScope::Default;
                resolved.effective_database = self.current_database_name().await?;
                resolved.effective_namespace = self.current_namespace_name().await?;
            }
            ConnectionScope::Database(database_name) => {
                let database_name = database_name.trim().to_string();
                resolved.normalized_scope = ConnectionScope::Database(database_name.clone());
                resolved.effective_database = Some(database_name.clone());
                resolved.physical_database_key = Some(database_name);
                resolved.requires_dedicated_connection = true;
                resolved.effective_namespace = self.current_namespace_name().await?;
            }
            ConnectionScope::Namespace(namespace) => {
                let namespace = namespace.trim().to_string();
                resolved.normalized_scope = ConnectionScope::Namespace(namespace.clone());
                resolved.effective_database = self.current_database_name().await?;
                resolved.effective_namespace = Some(namespace.clone());
                resolved.introspection_scope = Some(namespace);
            }
            ConnectionScope::KeyValueDatabase(index) => {
                resolved.normalized_scope = ConnectionScope::KeyValueDatabase(index);
            }
        }

        Ok(resolved)
    }

    fn bind_placeholder_policy(&self) -> BindPlaceholderPolicy {
        BindPlaceholderPolicy::AtNumbered
    }

    fn max_bind_parameters(&self) -> usize {
        2_100
    }

    fn paginated_select_sql(&self, base_sql: &str, limit: u64, offset: u64) -> String {
        let normalized_base_sql = base_sql.trim_end().trim_end_matches(';');
        let has_order_by = normalized_base_sql
            .to_ascii_uppercase()
            .contains(" ORDER BY ");

        if has_order_by {
            format!(
                "{} OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
                normalized_base_sql, offset, limit
            )
        } else {
            format!(
                "{} ORDER BY (SELECT NULL) OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
                normalized_base_sql, offset, limit
            )
        }
    }

    fn search_text_cast_expression(&self, expression_sql: &str) -> String {
        format!("CAST({} AS NVARCHAR(MAX))", expression_sql)
    }

    fn semantic_default_sql(&self, kind: ImportSemanticDefault) -> Option<String> {
        match kind {
            ImportSemanticDefault::CurrentUser => Some("CURRENT_USER".to_string()),
            ImportSemanticDefault::GeneratedUuid => Some("NEWID()".to_string()),
        }
    }

    fn supports_partial_indexes(&self) -> bool {
        true
    }

    fn supports_include_indexes(&self) -> bool {
        true
    }

    fn supports_nulls_ordering_in_indexes(&self) -> bool {
        false
    }

    fn import_index_capabilities(&self) -> ImportIndexCapabilities {
        ImportIndexCapabilities {
            supports_hash: false,
            supports_gin: false,
            supports_gist: false,
            supports_spgist: false,
            supports_brin: false,
            supports_fulltext: true,
            supports_spatial: true,
            supports_partial: true,
            supports_include: true,
            supports_nulls_ordering: false,
        }
    }

    fn rename_table_sql(&self, table_name: &SqlObjectName, new_table_name: &str) -> Result<String> {
        let full_name = match table_name.namespace.as_deref() {
            Some(namespace) => format!(
                "{}.{}",
                self.quote_identifier(namespace),
                self.quote_identifier(&table_name.name)
            ),
            None => self.quote_identifier(&table_name.name),
        };

        let escaped_full_name = full_name.replace('"', "\"\"");
        let escaped_new_name = new_table_name.replace('"', "\"\"");

        Ok(format!(
            "EXEC sp_rename N'{}', N'{}', 'OBJECT'",
            escaped_full_name, escaped_new_name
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
                "SQL Server does not support DROP TABLE ... CASCADE".to_string(),
            ));
        }
        Ok(sql)
    }

    fn drop_view_sql(&self, view_name: &SqlObjectName, options: DropViewOptions) -> Result<String> {
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "SQL Server does not support DROP VIEW ... CASCADE".to_string(),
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

    fn drop_trigger_sql(
        &self,
        trigger_name: &SqlObjectName,
        _table_name: Option<&SqlObjectName>,
        options: DropTriggerOptions,
    ) -> Result<String> {
        if options.cascade {
            return Err(ZqlzError::NotSupported(
                "SQL Server does not support DROP TRIGGER ... CASCADE".to_string(),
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
            "SELECT * INTO {} FROM {}",
            self.render_qualified_name(new_table_name),
            self.render_qualified_name(source_table_name)
        ))
    }

    fn clear_table_sql(&self, table_name: &SqlObjectName) -> Result<String> {
        self.truncate_table_sql(table_name)
    }

    fn table_has_rows_sql(&self, table_name: &SqlObjectName) -> Result<String> {
        Ok(format!(
            "SELECT TOP 1 1 FROM {}",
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
            "SELECT DISTINCT TOP {} {} FROM {}",
            limit,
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
        Ok(
            r#"
        SELECT
            (SELECT cntr_value FROM sys.dm_os_performance_counters
             WHERE counter_name = 'Batch Requests/sec' AND instance_name = '') as total_queries,
            (SELECT cntr_value FROM sys.dm_os_performance_counters
             WHERE counter_name = 'Buffer cache hit ratio' AND object_name LIKE '%Buffer Manager%') as cache_hit_ratio,
            (SELECT cntr_value FROM sys.dm_os_performance_counters
             WHERE counter_name = 'Database pages' AND object_name LIKE '%Buffer Manager%') as buffer_pages
        "#
            .to_string(),
        )
    }

    async fn resolve_session_namespace(&self) -> Result<Option<String>> {
        let result = self.query("SELECT SCHEMA_NAME()", &[]).await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0))
            .and_then(|value| value.as_str())
            .map(ToString::to_string))
    }

    async fn current_database_name(&self) -> Result<Option<String>> {
        let result = self.query("SELECT DB_NAME()", &[]).await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0))
            .and_then(|value| value.as_str())
            .map(ToString::to_string))
    }

    fn supports_fast_exact_count(&self) -> bool {
        false
    }

    fn check_constraint_enforcement(&self) -> CheckConstraintEnforcement {
        CheckConstraintEnforcement::Enforced
    }

    fn foreign_key_checks_sql(&self) -> Option<ForeignKeyChecksSql> {
        None
    }

    async fn estimated_row_count(&self, table_name: &SqlObjectName) -> Result<Option<u64>> {
        let object_name = match table_name.namespace.as_deref() {
            Some(namespace) => format!("{}.{}", namespace, table_name.name),
            None => table_name.name.clone(),
        };

        let result = self
            .query(
                "SELECT SUM(p.row_count) \
                 FROM sys.dm_db_partition_stats p \
                 WHERE p.object_id = OBJECT_ID(@P1) \
                   AND p.index_id IN (0, 1)",
                &[Value::String(object_name)],
            )
            .await?;

        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0))
            .and_then(|value| value.as_i64())
            .and_then(|value| u64::try_from(value).ok()))
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        self.ensure_not_closed()?;
        run_mssql_execute(&self.client, sql, params).await
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        if let Some((enable, statement, disable)) = split_showplan_batch(sql) {
            return run_mssql_showplan(&self.client, enable, statement, disable).await;
        }
        run_mssql_query(&self.client, sql, params).await
    }

    /// The connection is one session behind a lock, so every later call runs inside the
    /// transaction until it ends. Sent as plain batches: `sp_executesql` would scope it.
    async fn begin_transaction(&self) -> Result<Box<dyn Transaction>> {
        self.ensure_not_closed()?;
        // ROLLBACK ends every nesting level, so it would also undo a transaction the user
        // already has open on this session. One batch, so nothing slips in between.
        run_mssql_query(
            &self.client,
            "IF @@TRANCOUNT > 0 THROW 50000, N'A transaction is already open in this session.', 1; \
             BEGIN TRANSACTION",
            &[],
        )
        .await?;
        Ok(Box::new(MssqlTransaction {
            client: self.client.clone(),
            finished: false,
        }))
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        tracing::debug!("MS SQL Server connection closed");
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn is_busy(&self) -> bool {
        self.client.try_lock().is_err()
    }

    fn as_schema_introspection(&self) -> Option<&dyn SchemaIntrospection> {
        Some(self)
    }
}

async fn run_mssql_execute(
    client: &MssqlClient,
    sql: &str,
    params: &[Value],
) -> Result<StatementResult> {
    let start = std::time::Instant::now();

    let mut client = client.lock().await;

    if runs_as_plain_batch(sql, params) {
        let stream = client
            .simple_query(sql)
            .await
            .map_err(|error| ZqlzError::Driver(error.to_string()))?;
        stream
            .into_results()
            .await
            .map_err(|error| ZqlzError::Driver(error.to_string()))?;
        return Ok(StatementResult {
            is_query: false,
            result: None,
            affected_rows: 0,
            error: None,
        });
    }

    // The count comes from the DONE token, which `SET NOCOUNT ON` (session or server user
    // option) suppresses. SET inside sp_executesql is scoped to the call, so the session keeps it.
    let sql = format!("SET NOCOUNT OFF; {sql}");
    let sql = sql.as_str();
    let result = if params.is_empty() {
        client.execute(sql, &[]).await
    } else {
        let tiberius_params = values_to_tiberius_params(params)?;
        let param_refs: Vec<&dyn tiberius::ToSql> = tiberius_params
            .iter()
            .map(|p| p as &dyn tiberius::ToSql)
            .collect();
        client.execute(sql, &param_refs[..]).await
    };

    match result {
        Ok(exec_result) => {
            let affected_rows = exec_result.rows_affected().iter().sum::<u64>();
            tracing::debug!(
                affected_rows = affected_rows,
                duration_ms = start.elapsed().as_millis() as u64,
                "execute completed"
            );

            Ok(StatementResult {
                is_query: false,
                result: None,
                affected_rows,
                error: None,
            })
        }
        Err(e) => {
            tracing::error!(error = %e, "execute failed");
            Err(ZqlzError::Driver(e.to_string()))
        }
    }
}

/// tiberius sends every parameterised call through `sp_executesql`, which rejects statements
/// that must open a batch (`CREATE VIEW`, `CREATE SCHEMA`, ...) and scopes `BEGIN TRANSACTION`,
/// temp tables, `USE` and `SET` to the call. Text without parameters therefore runs as a plain
/// batch, unless it is DML only: just `sp_executesql` reports how many rows that touched.
pub(crate) fn runs_as_plain_batch(sql: &str, params: &[Value]) -> bool {
    if !params.is_empty() {
        return false;
    }
    let keywords: Vec<Option<String>> =
        zqlz_core::split_sql_statements_for_dialect(sql, zqlz_core::SqlLexDialect::Standard)
            .iter()
            .map(|statement| zqlz_core::leading_sql_keyword(statement))
            .collect();
    let is_dml = |keyword: &Option<String>| {
        matches!(
            keyword.as_deref(),
            Some("INSERT" | "UPDATE" | "DELETE" | "MERGE" | "WITH")
        )
    };
    !(keywords.iter().any(is_dml)
        && keywords
            .iter()
            .all(|keyword| is_dml(keyword) || keyword.as_deref() == Some("DECLARE")))
}

struct MssqlTransaction {
    client: MssqlClient,
    finished: bool,
}

/// A failed statement can make the server roll the transaction back on its own.
const MSSQL_ROLLBACK: &str = "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION";

impl Drop for MssqlTransaction {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        tracing::warn!("MS SQL Server transaction dropped without commit or rollback");
        // The session is shared: take the lock now (when free) so no later statement runs
        // inside the abandoned transaction before the ROLLBACK.
        let client = self.client.clone();
        let guard = client.clone().try_lock_owned();
        crate::driver::mssql_runtime().spawn(async move {
            let mut guard = match guard {
                Ok(guard) => guard,
                Err(_) => client.lock_owned().await,
            };
            let rolled_back = match guard.simple_query(MSSQL_ROLLBACK).await {
                Ok(stream) => stream.into_results().await.map(|_| ()),
                Err(error) => Err(error),
            };
            if let Err(error) = rolled_back {
                tracing::error!(%error, "rolling back an abandoned transaction failed");
            }
        });
    }
}

/// An error can doom a transaction (`XACT_STATE() = -1`: it can only roll back) or make the
/// server roll it back on its own; either way nothing is committed, and the commit says so
/// instead of leaving a doomed transaction open on the session.
const MSSQL_COMMIT: &str = "IF XACT_STATE() = -1 BEGIN ROLLBACK TRANSACTION; \
     THROW 50000, N'An earlier error doomed the transaction, so it was rolled back and nothing was committed.', 1; END; \
     IF @@TRANCOUNT = 0 THROW 50000, N'The server already rolled the transaction back after an earlier error; nothing was committed.', 1; \
     COMMIT TRANSACTION";

#[async_trait]
impl Transaction for MssqlTransaction {
    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.finished = true;
        let committed = run_mssql_query(&self.client, MSSQL_COMMIT, &[]).await;
        if committed.is_err() {
            // Whatever stopped the commit, the session must not stay inside the transaction.
            if let Err(error) = run_mssql_query(&self.client, MSSQL_ROLLBACK, &[]).await {
                tracing::error!(%error, "rolling back after a failed commit failed");
            }
        }
        committed.map(|_| ())
    }

    async fn rollback(mut self: Box<Self>) -> Result<()> {
        self.finished = true;
        run_mssql_query(&self.client, MSSQL_ROLLBACK, &[])
            .await
            .map(|_| ())
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        run_mssql_query(&self.client, sql, params).await
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        run_mssql_execute(&self.client, sql, params).await
    }
}

/// Splits `SET SHOWPLAN_x ON; <sql>; SET SHOWPLAN_x OFF` into its three
/// statements. SQL Server only accepts a SHOWPLAN switch as a batch of its own.
pub(crate) fn split_showplan_batch(sql: &str) -> Option<(&str, &str, &str)> {
    let sql = sql.trim().trim_end_matches(';').trim();
    if !sql.to_ascii_uppercase().starts_with("SET SHOWPLAN_") {
        return None;
    }
    let (enable, rest) = sql.split_once(';')?;
    let (statement, disable) = rest.rsplit_once(';')?;
    if !disable
        .trim()
        .to_ascii_uppercase()
        .starts_with("SET SHOWPLAN_")
    {
        return None;
    }
    Some((enable.trim(), statement.trim(), disable.trim()))
}

/// Runs a statement under a SHOWPLAN switch, one batch per request on the same
/// session, and always switches the setting back off.
// ponytail: the session lock is released between the three requests, so a
// concurrent query on this connection could be planned instead of executed.
async fn run_mssql_showplan(
    client: &MssqlClient,
    enable: &str,
    statement: &str,
    disable: &str,
) -> Result<QueryResult> {
    run_mssql_query(client, enable, &[]).await?;
    let plan = run_mssql_query(client, statement, &[]).await;
    let restored = run_mssql_query(client, disable, &[]).await;
    let plan = plan?;
    restored?;
    Ok(plan)
}

/// Execute a query against a shared MS SQL Server client and collect the
/// result. Shared by `MssqlConnection` and the schema-introspection adapter.
pub(crate) async fn run_mssql_query(
    client: &MssqlClient,
    sql: &str,
    params: &[Value],
) -> Result<QueryResult> {
    let start = std::time::Instant::now();
    let mut client = client.lock().await;

    // Without parameters it is a plain batch, so `SET` options, transactions and temp tables
    // outlive the call (see `runs_as_plain_batch`).
    let stream = if params.is_empty() {
        client.simple_query(sql).await
    } else {
        let tiberius_params = values_to_tiberius_params(params)?;
        let param_refs: Vec<&dyn tiberius::ToSql> = tiberius_params
            .iter()
            .map(|p| p as &dyn tiberius::ToSql)
            .collect();
        client.query(sql, &param_refs[..]).await
    };

    let mut query_stream = stream.map_err(|e| ZqlzError::Driver(e.to_string()))?;
    // Read from the result's metadata, so an empty result still has its columns.
    let columns: Vec<ColumnMeta> = query_stream
        .columns()
        .await
        .map_err(|e| ZqlzError::Driver(e.to_string()))?
        .unwrap_or_default()
        .iter()
        .enumerate()
        .map(|(idx, col)| tiberius_column_to_meta(col, idx))
        .collect();
    let tib_rows = query_stream
        .into_first_result()
        .await
        .map_err(|e| ZqlzError::Driver(e.to_string()))?;

    let column_names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let mut rows: Vec<Row> = Vec::new();
    for tib_row in tib_rows {
        let values = tiberius_row_to_values(tib_row)?;
        rows.push(Row::new(column_names.clone(), values));
    }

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

/// Renders a scaled integer as a decimal string. tiberius' own `Display` prints
/// the fraction with its sign for negatives (`-42.-42`).
pub(crate) fn format_numeric(value: i128, scale: u8) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let magnitude = value.unsigned_abs();
    if scale == 0 {
        return format!("{sign}{magnitude}");
    }
    let divisor = 10u128.pow(u32::from(scale));
    format!(
        "{sign}{}.{:0width$}",
        magnitude / divisor,
        magnitude % divisor,
        width = usize::from(scale)
    )
}

/// T-SQL name of a result column's wire type, so grid headers read `int` and
/// `decimal` rather than tiberius' `Int4` and `Decimaln`.
fn sql_type_name(column_type: tiberius::ColumnType) -> String {
    use tiberius::ColumnType::*;
    match column_type {
        Bit | Bitn => "bit",
        Int1 => "tinyint",
        Int2 => "smallint",
        Int4 | Intn => "int",
        Int8 => "bigint",
        Float4 => "real",
        Float8 | Floatn => "float",
        Decimaln | Numericn => "decimal",
        Money | Money4 => "money",
        Datetime | Datetimen => "datetime",
        Datetime4 => "smalldatetime",
        Datetime2 => "datetime2",
        Daten => "date",
        Timen => "time",
        DatetimeOffsetn => "datetimeoffset",
        Guid => "uniqueidentifier",
        BigVarChar => "varchar",
        BigChar => "char",
        NVarchar => "nvarchar",
        NChar => "nchar",
        BigVarBin => "varbinary",
        BigBinary => "binary",
        Text => "text",
        NText => "ntext",
        Image => "image",
        Xml => "xml",
        SSVariant => "sql_variant",
        other => return format!("{other:?}").to_lowercase(),
    }
    .to_string()
}

/// Convert a tiberius column to ColumnMeta
fn tiberius_column_to_meta(col: &tiberius::Column, ordinal: usize) -> ColumnMeta {
    let data_type = sql_type_name(col.column_type());

    ColumnMeta {
        name: col.name().to_string(),
        data_type,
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

/// Convert a tiberius row to a vector of Values by consuming the row
fn tiberius_row_to_values(row: TiberiusRow) -> Result<Vec<Value>> {
    let mut values = Vec::new();

    for col_data in row.into_iter() {
        let value = column_data_to_value(col_data)?;
        values.push(value);
    }

    Ok(values)
}

/// Convert tiberius ColumnData to zqlz Value
pub(crate) fn column_data_to_value(col_data: ColumnData<'static>) -> Result<Value> {
    match col_data {
        ColumnData::Bit(None) => Ok(Value::Null),
        ColumnData::Bit(Some(v)) => Ok(Value::Bool(v)),
        ColumnData::U8(None) => Ok(Value::Null),
        ColumnData::U8(Some(v)) => Ok(Value::Int32(v as i32)),
        ColumnData::I16(None) => Ok(Value::Null),
        ColumnData::I16(Some(v)) => Ok(Value::Int16(v)),
        ColumnData::I32(None) => Ok(Value::Null),
        ColumnData::I32(Some(v)) => Ok(Value::Int32(v)),
        ColumnData::I64(None) => Ok(Value::Null),
        ColumnData::I64(Some(v)) => Ok(Value::Int64(v)),
        ColumnData::F32(None) => Ok(Value::Null),
        ColumnData::F32(Some(v)) => Ok(Value::Float32(v)),
        ColumnData::F64(None) => Ok(Value::Null),
        ColumnData::F64(Some(v)) => Ok(Value::Float64(v)),
        ColumnData::String(None) => Ok(Value::Null),
        ColumnData::String(Some(v)) => Ok(Value::String(v.into_owned())),
        ColumnData::Guid(None) => Ok(Value::Null),
        ColumnData::Guid(Some(v)) => Ok(Value::Uuid(v)),
        ColumnData::Binary(None) => Ok(Value::Null),
        ColumnData::Binary(Some(v)) => Ok(Value::Bytes(v.into_owned())),
        ColumnData::Numeric(None) => Ok(Value::Null),
        ColumnData::Numeric(Some(v)) => Ok(Value::Decimal(format_numeric(v.value(), v.scale()))),
        ColumnData::DateTime(None) => Ok(Value::Null),
        ColumnData::DateTime(Some(v)) => {
            let dt = chrono::NaiveDateTime::new(
                chrono::NaiveDate::from_ymd_opt(1900, 1, 1).expect("1900-01-01 is a valid date")
                    + chrono::Duration::days(v.days() as i64),
                chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                    (v.seconds_fragments() as f64 / 300.0) as u32,
                    0,
                )
                .unwrap_or_default(),
            );
            Ok(Value::DateTime(dt))
        }
        ColumnData::SmallDateTime(None) => Ok(Value::Null),
        ColumnData::SmallDateTime(Some(v)) => {
            let dt = chrono::NaiveDateTime::new(
                chrono::NaiveDate::from_ymd_opt(1900, 1, 1).expect("1900-01-01 is a valid date")
                    + chrono::Duration::days(v.days() as i64),
                chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                    (v.seconds_fragments() as u32) * 60,
                    0,
                )
                .unwrap_or_default(),
            );
            Ok(Value::DateTime(dt))
        }
        ColumnData::DateTime2(None) => Ok(Value::Null),
        ColumnData::DateTime2(Some(v)) => {
            let date = v.date();
            let time = v.time();
            let increments_per_second = 10_u64.pow(u32::from(time.scale()));
            let dt = chrono::NaiveDateTime::new(
                chrono::NaiveDate::from_ymd_opt(1, 1, 1).expect("0001-01-01 is a valid date")
                    + chrono::Duration::days(date.days() as i64),
                chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                    (time.increments() / increments_per_second) as u32,
                    ((time.increments() % increments_per_second)
                        * (1_000_000_000 / increments_per_second)) as u32,
                )
                .unwrap_or_default(),
            );
            Ok(Value::DateTime(dt))
        }
        ColumnData::DateTimeOffset(None) => Ok(Value::Null),
        ColumnData::DateTimeOffset(Some(v)) => {
            let dt2 = v.datetime2();
            let date = dt2.date();
            let time = dt2.time();
            let naive = chrono::NaiveDateTime::new(
                chrono::NaiveDate::from_ymd_opt(1, 1, 1).expect("0001-01-01 is a valid date")
                    + chrono::Duration::days(date.days() as i64),
                chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                    (time.increments() / 10_000_000) as u32,
                    ((time.increments() % 10_000_000) * 100) as u32,
                )
                .unwrap_or_default(),
            );
            let utc =
                chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(naive, chrono::Utc);
            Ok(Value::DateTimeUtc(utc))
        }
        ColumnData::Date(None) => Ok(Value::Null),
        ColumnData::Date(Some(v)) => {
            let date = chrono::NaiveDate::from_ymd_opt(1, 1, 1)
                .expect("0001-01-01 is a valid date")
                + chrono::Duration::days(v.days() as i64);
            Ok(Value::Date(date))
        }
        ColumnData::Time(None) => Ok(Value::Null),
        ColumnData::Time(Some(v)) => {
            let time = chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                (v.increments() / 10_000_000) as u32,
                ((v.increments() % 10_000_000) * 100) as u32,
            )
            .unwrap_or_default();
            Ok(Value::Time(time))
        }
        ColumnData::Xml(None) => Ok(Value::Null),
        ColumnData::Xml(Some(v)) => Ok(Value::String(v.into_owned().into_string())),
    }
}

/// Container for tiberius parameter values
#[derive(Debug)]
pub(crate) enum TiberiusParam {
    Null,
    Bool(bool),
    I16(i16),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    String(String),
    Bytes(Vec<u8>),
    Uuid(uuid::Uuid),
}

impl tiberius::ToSql for TiberiusParam {
    fn to_sql(&self) -> ColumnData<'_> {
        match self {
            TiberiusParam::Null => ColumnData::I32(None),
            TiberiusParam::Bool(v) => ColumnData::Bit(Some(*v)),
            TiberiusParam::I16(v) => ColumnData::I16(Some(*v)),
            TiberiusParam::I32(v) => ColumnData::I32(Some(*v)),
            TiberiusParam::I64(v) => ColumnData::I64(Some(*v)),
            TiberiusParam::F32(v) => ColumnData::F32(Some(*v)),
            TiberiusParam::F64(v) => ColumnData::F64(Some(*v)),
            TiberiusParam::String(v) => {
                ColumnData::String(Some(std::borrow::Cow::Borrowed(v.as_str())))
            }
            TiberiusParam::Bytes(v) => {
                ColumnData::Binary(Some(std::borrow::Cow::Borrowed(v.as_slice())))
            }
            TiberiusParam::Uuid(v) => ColumnData::Guid(Some(*v)),
        }
    }
}

/// Convert zqlz Values to tiberius parameters
pub(crate) fn values_to_tiberius_params(values: &[Value]) -> Result<Vec<TiberiusParam>> {
    values
        .iter()
        .map(|v| {
            let param = match v {
                Value::Null => TiberiusParam::Null,
                Value::Bool(b) => TiberiusParam::Bool(*b),
                Value::Int8(i) => TiberiusParam::I16(*i as i16),
                Value::Int16(i) => TiberiusParam::I16(*i),
                Value::Int32(i) => TiberiusParam::I32(*i),
                Value::Int64(i) => TiberiusParam::I64(*i),
                Value::Float32(f) => TiberiusParam::F32(*f),
                Value::Float64(f) => TiberiusParam::F64(*f),
                Value::Decimal(d) => TiberiusParam::String(d.clone()),
                Value::String(s) => TiberiusParam::String(s.clone()),
                Value::Bytes(b) => TiberiusParam::Bytes(b.clone()),
                Value::Uuid(u) => TiberiusParam::Uuid(*u),
                Value::Date(d) => TiberiusParam::String(d.to_string()),
                Value::Time(t) => TiberiusParam::String(t.to_string()),
                Value::DateTime(dt) => TiberiusParam::String(dt.to_string()),
                // SQL Server cannot read the ` UTC` suffix of `Display`, nor more than seven
                // fraction digits.
                Value::DateTimeUtc(dt) => TiberiusParam::String(format!(
                    "{}.{:07}+00:00",
                    dt.format("%Y-%m-%dT%H:%M:%S"),
                    dt.timestamp_subsec_nanos() / 100
                )),
                Value::Json(j) => TiberiusParam::String(j.to_string()),
                Value::Array(arr) => {
                    let json = serde_json::to_string(arr).unwrap_or_default();
                    TiberiusParam::String(json)
                }
            };
            Ok(param)
        })
        .collect()
}

impl std::fmt::Debug for MssqlConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MssqlConnection")
            .field("database", &self.database)
            .field("closed", &self.closed.load(Ordering::SeqCst))
            .finish()
    }
}

fn mssql_explain_config() -> ExplainConfig {
    ExplainConfig {
        explain_format: Cow::Borrowed("SET SHOWPLAN_TEXT ON; {sql}; SET SHOWPLAN_TEXT OFF"),
        query_plan_format: Some(Cow::Borrowed(
            "SET SHOWPLAN_ALL ON; {sql}; SET SHOWPLAN_ALL OFF",
        )),
        analyze_format: Some(Cow::Borrowed(
            "SET STATISTICS IO ON; SET STATISTICS TIME ON; {sql}; SET STATISTICS IO OFF; SET STATISTICS TIME OFF",
        )),
        explain_description: Cow::Borrowed("Shows text-based execution plan"),
        query_plan_description: Some(Cow::Borrowed(
            "Shows detailed execution plan with cost estimates",
        )),
        analyze_is_safe: false,
    }
}
