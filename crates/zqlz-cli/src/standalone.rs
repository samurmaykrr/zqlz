//! Standalone service bootstrap
//!
//! Used when no ZQLZ GUI instance is running.  Reads connections from the
//! shared SQLite storage database and operates directly through the driver layer.
//!
//! This module deliberately avoids depending on `zqlz-connection` (which
//! transitively depends on GPUI) by inlining the small pieces of
//! driver-connect logic it needs.

use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use uuid::Uuid;
use zqlz_internal_storage::InternalStorage;
use zqlz_internal_storage::credentials::{Vault, ensure_unlocked};
use zqlz_internal_storage::rusqlite;

use zqlz_core::sql_lexing::{SqlLexDialect, split_sql_statements_for_dialect};
use zqlz_core::{
    AgentAccess, AgentSession, Connection, ConnectionConfig, Environment, SqlDecision,
    enter_read_only, hidden_message, leave_read_only, read_only_message, sql_decision_for_session,
    sql_decision_in_database,
};
use zqlz_drivers::DriverRegistry;

use crate::ipc::{
    ColumnInfo, ColumnMeta, ConnectionSummary, FunctionSummary, HistoryEntry, IndexSummary,
    QueryExecution, RelationEntry, Row, SavedConnection, StatementResult, ViewSummary,
};

// ---------------------------------------------------------------------------
// Minimal SavedConnection (mirrors zqlz_connection::SavedConnection)
// ---------------------------------------------------------------------------

/// Build a driver `ConnectionConfig` from the persisted params.
///
/// Mirrors `zqlz_connection::SavedConnection::to_connection_config` so the
/// CLI produces identical configs without pulling in the GPUI dependency.
fn connection_config(saved: &SavedConnection) -> ConnectionConfig {
    let params = &saved.params;
    let mut config = ConnectionConfig::new(&saved.driver, &saved.name);

    for (key, value) in params {
        if key == zqlz_core::Environment::PARAM_KEY {
            continue;
        }
        config = config.with_param(key, value.clone());
    }

    config.host = params.get("host").cloned().unwrap_or_default();
    config.port = params
        .get("port")
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(0);
    config.database = params
        .get("database")
        .cloned()
        .or_else(|| params.get("path").cloned());
    config.username = params
        .get("username")
        .cloned()
        .or_else(|| params.get("user").cloned());
    config.password = params.get("password").cloned();

    config
}

// ---------------------------------------------------------------------------
// Storage path
// ---------------------------------------------------------------------------

fn open_storage(path: &std::path::Path) -> rusqlite::Result<rusqlite::Connection> {
    let db = rusqlite::Connection::open(path)?;
    zqlz_core::paths::restrict_file(path);
    Ok(db)
}

/// Adds `query_history.source` to a database the app has not migrated yet.
fn ensure_history_source(db: &rusqlite::Connection) -> Result<()> {
    let has_source: bool = db.query_row(
        "SELECT COUNT(*) > 0 FROM pragma_table_info('query_history') WHERE name = 'source'",
        [],
        |row| row.get(0),
    )?;
    if !has_source {
        db.execute("ALTER TABLE query_history ADD COLUMN source TEXT", [])
            .context("adding the history source column")?;
    }
    Ok(())
}

fn storage_db_path() -> Result<PathBuf> {
    Ok(InternalStorage::for_config_file("storage.db")?
        .path()
        .to_path_buf())
}

// ---------------------------------------------------------------------------
// Connection CRUD (direct SQLite access)
// ---------------------------------------------------------------------------

/// Load all saved connections from the shared storage database.
pub fn load_connections() -> Result<Vec<SavedConnection>> {
    let db_path = storage_db_path()?;

    if !db_path.exists() {
        return Ok(Vec::new());
    }

    let db = open_storage(&db_path)
        .with_context(|| format!("opening storage database at {}", db_path.display()))?;

    // Ensure optional columns exist before querying — same migration guard used
    // in save_connection, needed here too for DBs created before these columns.
    for ddl in &[
        "ALTER TABLE connections ADD COLUMN folder TEXT",
        "ALTER TABLE connections ADD COLUMN color TEXT",
    ] {
        if let Err(e) = db.execute(ddl, []) {
            tracing::debug!(
                "migration step skipped ('{}') — likely already applied: {}",
                ddl,
                e
            );
        }
    }

    let mut db = db;
    let vault = Vault::system();
    if let Err(error) = vault.migrate_plaintext(&mut db, &zqlz_drivers::secret_param_keys) {
        eprintln!("Warning: could not seal saved passwords: {error}");
    }

    let mut stmt = db
        .prepare(
            "SELECT id, name, driver, params_json, folder, color, created_at, updated_at
             FROM connections ORDER BY updated_at DESC",
        )
        .context("preparing connections query")?;

    let connections: Vec<SavedConnection> = stmt
        .query_map([], |row| {
            let id_str: String = row.get(0)?;
            let name: String = row.get(1)?;
            let driver: String = row.get(2)?;
            let params_json: String = row.get(3)?;
            let folder: Option<String> = row.get(4)?;
            let color: Option<String> = row.get(5)?;
            let created_at_str: Option<String> = row.get(6)?;
            let updated_at_str: Option<String> = row.get(7)?;

            // One damaged row (hand-edited id, broken params) must not take
            // every other connection down with it.
            let (Ok(id), Ok(mut params)) = (
                Uuid::parse_str(&id_str),
                serde_json::from_str::<HashMap<String, String>>(&params_json),
            ) else {
                eprintln!("Warning: skipping saved connection '{name}': invalid id or parameters");
                return Ok(None);
            };

            vault.unseal_params(&mut params);

            let created_at = created_at_str
                .as_deref()
                .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
                .unwrap_or_else(chrono::Utc::now);

            let modified_at = updated_at_str
                .as_deref()
                .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
                .unwrap_or(created_at);

            Ok(Some(SavedConnection {
                id,
                name,
                driver,
                params,
                folder,
                color,
                created_at,
                modified_at,
                last_connected: None,
            }))
        })
        .context("querying connections")?
        .collect::<Result<Vec<_>, _>>()
        .context("collecting connections")?
        .into_iter()
        .flatten()
        .collect();

    for notice in vault.take_notices() {
        eprintln!("Warning: {notice}");
    }
    Ok(connections)
}

/// Persist a new or updated connection to the shared storage database.
///
/// All params are stored in `params_json`; secret values are sealed when a key is available.
pub fn save_connection(saved: &SavedConnection) -> Result<()> {
    let db_path = storage_db_path()?;

    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating config directory {}", parent.display()))?;
    }

    let db = open_storage(&db_path)
        .with_context(|| format!("opening storage database at {}", db_path.display()))?;

    db.execute(
        "CREATE TABLE IF NOT EXISTS connections (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            driver TEXT NOT NULL,
            params_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )",
        [],
    )
    .context("ensuring connections table exists")?;

    // Migrate older table schemas that were created without folder/color columns.
    // SQLite has no IF NOT EXISTS for ALTER TABLE, so adding a column that already
    // exists returns an error — expected during migration on an up-to-date schema.
    for ddl in &[
        "ALTER TABLE connections ADD COLUMN folder TEXT",
        "ALTER TABLE connections ADD COLUMN color TEXT",
    ] {
        if let Err(e) = db.execute(ddl, []) {
            tracing::debug!(
                "migration step skipped ('{}') — likely already applied: {}",
                ddl,
                e
            );
        }
    }

    let sealed_params = Vault::system().seal_params(
        &db,
        &zqlz_drivers::secret_param_keys(&saved.driver),
        &saved.params,
    );
    let params_json =
        serde_json::to_string(&sealed_params).context("serializing connection params")?;

    db.execute(
        "INSERT OR REPLACE INTO connections
             (id, name, driver, params_json, folder, color, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        rusqlite::params![
            saved.id.to_string(),
            saved.name,
            saved.driver,
            params_json,
            saved.folder,
            saved.color,
            saved.created_at.to_rfc3339(),
            chrono::Utc::now().to_rfc3339(),
        ],
    )
    .context("inserting/updating connection in storage")?;

    Ok(())
}

/// Remove a connection from the shared storage database.
pub fn delete_connection(id: Uuid) -> Result<()> {
    let db_path = storage_db_path()?;

    let db = open_storage(&db_path)
        .with_context(|| format!("opening storage database at {}", db_path.display()))?;

    db.execute(
        "DELETE FROM connections WHERE id = ?1",
        rusqlite::params![id.to_string()],
    )
    .context("deleting connection from storage")?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Connection testing
// ---------------------------------------------------------------------------

/// Open a real driver connection and immediately close it as a connectivity test. Refused, like a
/// query, on connections hidden from agents and while agents are paused.
pub async fn test_connection(saved: &SavedConnection) -> Result<()> {
    visible_access(saved)?;
    let connection = open_connection(saved, None).await?;
    drop(connection);
    Ok(())
}

// ---------------------------------------------------------------------------
// Query execution
// ---------------------------------------------------------------------------

/// Execute SQL against a saved connection and return a serializable execution record.
///
/// Statements run in order and stop at the first failure (the rest are
/// reported as skipped) unless `continue_on_error` is set. When
/// `single_transaction` is true, all statements are wrapped in an explicit
/// `BEGIN` / `COMMIT` block; if any statement fails the transaction is rolled
/// back instead.  The `BEGIN` failure is treated as a soft warning so that
/// drivers without explicit transaction support (e.g. Redis) still work.  A
/// failed `COMMIT` is reported as a failed statement of its own.
pub async fn execute_query(
    saved: &SavedConnection,
    database: Option<&str>,
    sql: &str,
    single_transaction: bool,
    continue_on_error: bool,
) -> Result<QueryExecution> {
    let access = visible_access(saved)?;
    // Decided from the saved driver so a refused statement never opens a session.
    let dialect = Some(saved.driver.as_str());
    // Nothing runs unless every statement is allowed: there is no GUI here to
    // ask, so a write that needs approval is refused too. The session is this call's alone.
    match sql_decision_in_database(
        access,
        dialect,
        sql,
        AgentSession::Own,
        database.or(saved.params.get("database").map(String::as_str)),
    ) {
        SqlDecision::Run => {}
        SqlDecision::Refuse => anyhow::bail!(read_only_message(&saved.name)),
        SqlDecision::Approve if access == AgentAccess::Auto => anyhow::bail!(
            "'{}' runs routine writes (INSERT, UPDATE or DELETE with a WHERE, CREATE, ALTER \
             TABLE … ADD) without asking. This SQL is not one: it is destructive, or a statement \
             such as COPY, CALL, DO or SET ROLE, or SQL ZQLZ could not parse, so it \
             needs approval in ZQLZ. Open ZQLZ and the CLI asks the user there.",
            saved.name
        ),
        SqlDecision::Approve => anyhow::bail!(
            "Writes to '{}' need approval in ZQLZ. Open ZQLZ, or set Agent Access to Allow Writes.",
            saved.name
        ),
    }
    let connection = open_connection(saved, database).await?;

    // MySQL scripts split by MySQL's lexing rules (`#` comments, backslash
    // escapes, `DELIMITER`), not the standard ones.
    let lex_dialect = SqlLexDialect::from_profile_id(dialect);
    let statements = split_sql_statements_for_dialect(sql, lex_dialect);
    let statements: Vec<&str> = statements
        .iter()
        .map(|statement| statement.trim())
        .filter(|statement| !statement.is_empty())
        .collect();

    // Reads also get the database's own read-only mode where the driver has one.
    let read_only =
        sql_decision_for_session(AgentAccess::ReadOnly, dialect, sql, AgentSession::Own)
            == SqlDecision::Run;
    let leave = if read_only {
        enter_read_only(connection.as_ref())
            .await
            .map_err(|error| anyhow::anyhow!("Could not start a read-only session: {error}"))?
    } else {
        &[]
    };
    // A read changes nothing to wrap, and BEGIN would end the read-only scope on MySQL.
    let single_transaction = single_transaction && !read_only;

    let start = std::time::Instant::now();
    let mut statement_results = Vec::new();
    let mut had_error = false;

    let mut began = false;
    if single_transaction {
        match connection.execute("BEGIN", &[]).await {
            Ok(_) => began = true,
            Err(e) => tracing::warn!(
                "BEGIN failed ({}); continuing without transaction wrapping",
                e
            ),
        }
    }

    for (index, stmt_sql) in statements.iter().copied().enumerate() {
        let next_statement = statements.get(index + 1).copied();
        if had_error && !continue_on_error {
            statement_results.push(skipped_statement(stmt_sql));
            continue;
        }

        let stmt_start = std::time::Instant::now();
        let outcome = if is_query(stmt_sql) {
            connection
                .query_before(stmt_sql, &[], next_statement)
                .await
                .map(|result| statement_from_query(stmt_sql, result))
        } else {
            connection
                .execute_before(stmt_sql, &[], next_statement)
                .await
                .map(|result| statement_from_execute(stmt_sql, result))
        };
        let mut statement = outcome.unwrap_or_else(|e| {
            had_error = true;
            failed_statement(stmt_sql, e.to_string())
        });
        statement.duration_ms = stmt_start.elapsed().as_millis() as u64;
        statement_results.push(statement);
    }

    let mut commit_error = None;
    if single_transaction {
        let end_sql = if had_error { "ROLLBACK" } else { "COMMIT" };
        if let Err(e) = connection.execute(end_sql, &[]).await {
            // Without a BEGIN there was nothing to commit, so this loses no writes.
            if began && !had_error {
                commit_error = Some(e.to_string());
            } else {
                tracing::warn!("{} failed: {}", end_sql, e);
            }
        }
    }

    if let Err(error) = leave_read_only(connection.as_ref(), leave).await {
        tracing::warn!("could not leave the read-only session: {}", error);
    }
    let left_open = crate::ipc::roll_back_left_open(connection.as_ref()).await;
    if let Some(error) = commit_error {
        statement_results.push(failed_statement("COMMIT", error));
    } else if let Some(notice) = left_open
        && let Some(last) = statement_results.last_mut()
    {
        last.warnings.push(notice);
    }
    if let Err(error) = connection.close().await {
        tracing::warn!("could not close the session: {}", error);
    }

    let duration_ms = start.elapsed().as_millis() as u64;

    Ok(QueryExecution {
        sql: sql.to_string(),
        duration_ms,
        statements: statement_results,
    })
}

fn empty_statement(sql: &str) -> StatementResult {
    StatementResult {
        sql: sql.to_string(),
        duration_ms: 0,
        columns: Vec::new(),
        rows: Vec::new(),
        affected_rows: 0,
        error: None,
        warnings: Vec::new(),
        skipped: false,
    }
}

fn failed_statement(sql: &str, error: String) -> StatementResult {
    StatementResult {
        error: Some(error),
        ..empty_statement(sql)
    }
}

fn skipped_statement(sql: &str) -> StatementResult {
    StatementResult {
        skipped: true,
        ..empty_statement(sql)
    }
}

/// A result set (possibly empty) with its columns, rows and notices.
fn result_set_statement(
    sql: &str,
    result: zqlz_core::QueryResult,
    affected_rows: u64,
) -> StatementResult {
    StatementResult {
        columns: result
            .columns
            .iter()
            .map(|c| ColumnMeta {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
            })
            .collect(),
        rows: result
            .rows
            .iter()
            .map(|r| {
                let mut row = Row {
                    values: Vec::new(),
                    cells: r.values.iter().map(|v| v.to_wire_json()).collect(),
                };
                row.normalize();
                row
            })
            .collect(),
        affected_rows,
        warnings: result.warnings,
        ..empty_statement(sql)
    }
}

/// Mirrors `statement_from_query_result` in `zqlz-query`: a command that went
/// through `Connection::query` and produced no result set reports only its
/// row count, so it is not shown as an empty grid.
fn statement_from_query(sql: &str, result: zqlz_core::QueryResult) -> StatementResult {
    if result.columns.is_empty() && result.rows.is_empty() && result.affected_rows > 0 {
        return StatementResult {
            affected_rows: result.affected_rows,
            warnings: result.warnings,
            ..empty_statement(sql)
        };
    }
    result_set_statement(sql, result, 0)
}

/// Mirrors `statement_from_statement_result` in `zqlz-query`: statements the
/// server answers with a result set (`INSERT ... RETURNING`, `CALL`, `EXECUTE`,
/// ...) keep their rows; any other `result` only carries notices.
fn statement_from_execute(sql: &str, statement: zqlz_core::StatementResult) -> StatementResult {
    match statement.result {
        Some(result) if !result.columns.is_empty() => {
            result_set_statement(sql, result, statement.affected_rows)
        }
        Some(result) => StatementResult {
            affected_rows: statement.affected_rows,
            warnings: result.warnings,
            ..empty_statement(sql)
        },
        None => StatementResult {
            affected_rows: statement.affected_rows,
            ..empty_statement(sql)
        },
    }
}

// ---------------------------------------------------------------------------
// Schema introspection
// ---------------------------------------------------------------------------

/// List database names available on a connection.
pub async fn list_databases(saved: &SavedConnection) -> Result<Vec<String>> {
    use zqlz_core::DatabaseInfo;

    let connection = open_for_agent(saved, None).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    let databases: Vec<DatabaseInfo> = introspection
        .list_databases()
        .await
        .context("listing databases")?;

    Ok(databases.into_iter().map(|db| db.name).collect())
}

/// List table names in a database.
pub async fn list_tables(saved: &SavedConnection, database: Option<&str>) -> Result<Vec<String>> {
    let connection = open_for_agent(saved, database).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    let tables = introspection
        .list_tables(None)
        .await
        .context("listing tables")?;
    Ok(tables.into_iter().map(|t| t.name).collect())
}

/// List tables and views with their kind (`table`, `view`, `materialized view`).
pub async fn list_relations(
    saved: &SavedConnection,
    database: Option<&str>,
) -> Result<Vec<RelationEntry>> {
    let tables = list_tables(saved, database).await?;
    let mut relations: Vec<RelationEntry> = tables
        .into_iter()
        .map(|name| RelationEntry {
            name,
            kind: "table".to_string(),
        })
        .collect();
    for view in list_views(saved, database).await? {
        if relations.iter().any(|seen| seen.name == view.name) {
            continue;
        }
        let kind = if view.is_materialized {
            "materialized view"
        } else {
            "view"
        };
        relations.push(RelationEntry {
            name: view.name,
            kind: kind.to_string(),
        });
    }
    Ok(relations)
}

/// List columns for a specific table.
pub async fn list_columns(
    saved: &SavedConnection,
    database: Option<&str>,
    table: &str,
) -> Result<Vec<ColumnInfo>> {
    let connection = open_for_agent(saved, database).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    let table_info = introspection
        .get_table(None, table)
        .await
        .with_context(|| format!("fetching table '{}'", table))?;

    let columns = table_info
        .columns
        .into_iter()
        .map(|col| ColumnInfo {
            name: col.name,
            data_type: col.data_type,
            nullable: col.nullable,
            default_value: col.default_value,
            is_primary_key: col.is_primary_key,
        })
        .collect();

    Ok(columns)
}

/// List views in a database.
pub async fn list_views(
    saved: &SavedConnection,
    database: Option<&str>,
) -> Result<Vec<ViewSummary>> {
    let connection = open_for_agent(saved, database).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    // Materialized views are listed separately by the drivers (the summary has
    // a Materialized column, so they belong here).
    let mut views = introspection
        .list_views(None)
        .await
        .context("listing views")?;
    views.extend(
        introspection
            .list_materialized_views(None)
            .await
            .context("listing materialized views")?,
    );

    Ok(views
        .into_iter()
        .map(|v| ViewSummary {
            name: v.name,
            schema: v.schema,
            is_materialized: v.is_materialized,
        })
        .collect())
}

/// List schemas / namespaces on a connection.
pub async fn list_schemas(saved: &SavedConnection) -> Result<Vec<String>> {
    let connection = open_for_agent(saved, None).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    let schemas = introspection
        .list_schemas()
        .await
        .context("listing schemas")?;

    Ok(schemas.into_iter().map(|s| s.name).collect())
}

/// List indexes for a specific table.
pub async fn list_indexes(
    saved: &SavedConnection,
    database: Option<&str>,
    table: &str,
) -> Result<Vec<IndexSummary>> {
    let connection = open_for_agent(saved, database).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    // An unknown table would otherwise look like a table without indexes.
    introspection
        .get_table(None, table)
        .await
        .with_context(|| format!("fetching table '{}'", table))?;

    let indexes = introspection
        .get_indexes(None, table)
        .await
        .with_context(|| format!("listing indexes for table '{}'", table))?;

    Ok(indexes
        .into_iter()
        .map(|idx| IndexSummary {
            name: idx.name,
            columns: idx.columns,
            is_unique: idx.is_unique,
            is_primary: idx.is_primary,
            index_type: idx.index_type,
        })
        .collect())
}

/// List functions in a database.
pub async fn list_functions(
    saved: &SavedConnection,
    database: Option<&str>,
) -> Result<Vec<FunctionSummary>> {
    let connection = open_for_agent(saved, database).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    let functions = introspection
        .list_functions(None)
        .await
        .context("listing functions")?;

    Ok(functions
        .into_iter()
        .map(|f| FunctionSummary {
            name: f.name,
            schema: f.schema,
            language: f.language,
            return_type: f.return_type,
        })
        .collect())
}

/// Generate DDL for a database object using the driver's introspection engine.
pub async fn generate_ddl(
    saved: &SavedConnection,
    database: Option<&str>,
    object_type: zqlz_core::ObjectType,
    object_name: &str,
    schema: Option<&str>,
) -> Result<String> {
    let connection = open_for_agent(saved, database).await?;

    let introspection = connection
        .as_schema_introspection()
        .ok_or_else(|| anyhow::anyhow!("driver does not support schema introspection"))?;

    let object = zqlz_core::DatabaseObject {
        object_type,
        schema: schema.map(String::from),
        name: object_name.to_string(),
        signature: None,
    };

    let ddl = introspection
        .generate_ddl(&object)
        .await
        .with_context(|| format!("generating DDL for '{}'", object_name))?;
    Ok(zqlz_core::replayable_object_ddl(
        connection.as_ref(),
        &object,
        &ddl,
    ))
}

// ---------------------------------------------------------------------------
// History
// ---------------------------------------------------------------------------

/// Load query history entries from the shared storage database.
pub fn load_history(
    limit: usize,
    connection_name_or_id: Option<&str>,
    search: Option<&str>,
) -> Result<Vec<HistoryEntry>> {
    refuse_while_paused()?;
    let db_path = storage_db_path()?;

    if !db_path.exists() {
        return Ok(Vec::new());
    }

    let db = open_storage(&db_path)
        .with_context(|| format!("opening storage database at {}", db_path.display()))?;
    ensure_history_source(&db)?;

    // Optionally resolve the connection filter to a UUID
    let connection_id_filter: Option<String> = if let Some(name_or_id) = connection_name_or_id {
        if Uuid::parse_str(name_or_id).is_ok() {
            Some(name_or_id.to_string())
        } else {
            let result: rusqlite::Result<String> = db.query_row(
                "SELECT id FROM connections WHERE LOWER(name) = LOWER(?1) LIMIT 1",
                rusqlite::params![name_or_id],
                |row| row.get(0),
            );
            match result {
                Ok(id) => Some(id),
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    return Err(anyhow::anyhow!(
                        "no connection found matching '{}'",
                        name_or_id
                    ));
                }
                Err(e) => return Err(e).context("looking up connection by name"),
            }
        }
    } else {
        None
    };

    let mut sql_query = String::from(
        "SELECT id, connection_id, query_text, executed_at, duration_ms, row_count, success, error, source
         FROM query_history WHERE 1=1",
    );

    if connection_id_filter.is_some() {
        sql_query.push_str(" AND connection_id = ?");
    }
    if search.is_some() {
        sql_query.push_str(" AND query_text LIKE ?");
    }
    sql_query.push_str(" ORDER BY executed_at DESC LIMIT ?");

    let mut stmt = db.prepare(&sql_query).context("preparing history query")?;

    let search_pattern = search.map(|s| format!("%{}%", s));
    let limit_val = limit as i64;

    let entries: Vec<HistoryEntry> = stmt
        .query_map(
            rusqlite::params_from_iter(build_history_params(
                connection_id_filter.as_deref(),
                search_pattern.as_deref(),
                limit_val,
            )),
            |row| {
                let id_str: String = row.get(0)?;
                let conn_id_str: Option<String> = row.get(1)?;
                let query_text: String = row.get(2)?;
                let executed_at_str: String = row.get(3)?;
                let duration_ms: Option<u64> = row.get(4)?;
                let row_count: Option<u64> = row.get(5)?;
                let success: bool = row.get::<_, i64>(6).map(|v| v != 0)?;
                let error: Option<String> = row.get(7)?;
                let source: Option<String> = row.get(8)?;

                let id = Uuid::parse_str(&id_str).unwrap_or_else(|_| Uuid::new_v4());
                let connection_id = conn_id_str.as_deref().and_then(|s| Uuid::parse_str(s).ok());
                let executed_at = executed_at_str
                    .parse::<chrono::DateTime<chrono::Utc>>()
                    .unwrap_or_else(|_| chrono::Utc::now());

                Ok(HistoryEntry {
                    id,
                    sql: query_text,
                    connection_id,
                    executed_at,
                    duration_ms: duration_ms.unwrap_or(0),
                    row_count,
                    success,
                    error,
                    source,
                })
            },
        )
        .context("querying history")?
        .collect::<Result<Vec<_>, _>>()
        .context("collecting history entries")?;

    let hidden = hidden_connection_ids()?;
    Ok(entries
        .into_iter()
        .filter(|entry| !entry.connection_id.is_some_and(|id| hidden.contains(&id)))
        .collect())
}

/// Connections whose Agent Access is Off: their history is as hidden as their data.
fn hidden_connection_ids() -> Result<std::collections::HashSet<Uuid>> {
    let mut hidden = std::collections::HashSet::new();
    for saved in load_connections()? {
        if agent_access(&saved)? == AgentAccess::Off {
            hidden.insert(saved.id);
        }
    }
    Ok(hidden)
}

/// Fetch a single history entry by its UUID. Returns `None` when the ID is not
/// found so the caller can produce a user-facing "not found" message without
/// treating the absence as an error.
pub fn load_history_entry(id: Uuid) -> Result<Option<HistoryEntry>> {
    refuse_while_paused()?;
    let db_path = storage_db_path()?;

    if !db_path.exists() {
        return Ok(None);
    }

    let db = open_storage(&db_path)
        .with_context(|| format!("opening storage database at {}", db_path.display()))?;
    ensure_history_source(&db)?;

    let result = db.query_row(
        "SELECT id, connection_id, query_text, executed_at, duration_ms, row_count, success, error, source
         FROM query_history WHERE id = ?1 LIMIT 1",
        rusqlite::params![id.to_string()],
        |row| {
            let id_str: String = row.get(0)?;
            let conn_id_str: Option<String> = row.get(1)?;
            let query_text: String = row.get(2)?;
            let executed_at_str: String = row.get(3)?;
            let duration_ms: Option<u64> = row.get(4)?;
            let row_count: Option<u64> = row.get(5)?;
            let success: bool = row.get::<_, i64>(6).map(|v| v != 0)?;
            let error: Option<String> = row.get(7)?;
            let source: Option<String> = row.get(8)?;

            let entry_id = Uuid::parse_str(&id_str).unwrap_or(id);
            let connection_id = conn_id_str.as_deref().and_then(|s| Uuid::parse_str(s).ok());
            let executed_at = executed_at_str
                .parse::<chrono::DateTime<chrono::Utc>>()
                .unwrap_or_else(|_| chrono::Utc::now());

            Ok(HistoryEntry {
                id: entry_id,
                sql: query_text,
                connection_id,
                executed_at,
                duration_ms: duration_ms.unwrap_or(0),
                row_count,
                success,
                error,
                source,
            })
        },
    );

    match result {
        Ok(entry) => {
            let is_hidden = match entry.connection_id {
                Some(id) => hidden_connection_ids()?.contains(&id),
                None => false,
            };
            Ok((!is_hidden).then_some(entry))
        }
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e).context("querying history entry by id"),
    }
}

fn build_history_params(
    connection_id: Option<&str>,
    search_pattern: Option<&str>,
    limit: i64,
) -> Vec<Box<dyn rusqlite::ToSql>> {
    let mut params: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
    if let Some(id) = connection_id {
        params.push(Box::new(id.to_string()));
    }
    if let Some(pattern) = search_pattern {
        params.push(Box::new(pattern.to_string()));
    }
    params.push(Box::new(limit));
    params
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// The Agent Access in force for a saved connection: the level the app stored
/// under `agent_access:<id>`, else the environment's default.
pub fn agent_access(saved: &SavedConnection) -> Result<AgentAccess> {
    let explicit = stored_setting(&AgentAccess::setting_key(saved.id))?
        .and_then(|value| AgentAccess::parse(&value));
    Ok(AgentAccess::effective(
        explicit,
        Environment::from_params(&saved.params),
    ))
}

/// A value from the app's settings table; `None` before the app ever stored it.
fn stored_setting(key: &str) -> Result<Option<String>> {
    let db_path = storage_db_path()?;
    if !db_path.exists() {
        return Ok(None);
    }
    let db = open_storage(&db_path)
        .with_context(|| format!("opening storage database at {}", db_path.display()))?;
    let stored = db.query_row(
        "SELECT value FROM settings WHERE key = ?1",
        rusqlite::params![key],
        |row| row.get::<_, String>(0),
    );
    match stored {
        Ok(value) => Ok(Some(value)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        // The app has not created its settings table yet.
        Err(error) if error.to_string().contains("no such table") => Ok(None),
        Err(error) => Err(error).with_context(|| format!("reading the {key} setting")),
    }
}

/// "Pause agents" in the app stops the CLI too, also while the app is closed.
fn refuse_while_paused() -> Result<()> {
    if stored_setting("agents_paused")?.as_deref() == Some("true") {
        anyhow::bail!(
            "The user paused agents in ZQLZ. Ask them to resume (status bar → Resume agents)."
        );
    }
    Ok(())
}

/// `connections update` and `remove` follow the same rule as the app's socket (see
/// `connection_change_refusal`), and nothing changes while agents are paused.
pub fn ensure_agents_may_change(
    before: &SavedConnection,
    after: Option<&SavedConnection>,
) -> Result<()> {
    refuse_while_paused()?;
    let secret_keys = zqlz_drivers::secret_param_keys(&before.driver);
    match crate::ipc::connection_change_refusal(before, after, agent_access(before)?, &secret_keys)
    {
        Some(refusal) => anyhow::bail!(refusal),
        None => Ok(()),
    }
}

/// `connections list`: a connection hidden from agents shows only its name.
pub fn agent_summary(saved: &SavedConnection) -> Result<ConnectionSummary> {
    Ok(if agent_access(saved)? == AgentAccess::Off {
        ConnectionSummary::hidden_from_agents(saved)
    } else {
        ConnectionSummary::from_saved(saved)
    })
}

/// The level for `zqlz query` and `zqlz schema`: connections hidden from
/// agents, and everything while agents are paused, are refused before anything
/// connects.
fn visible_access(saved: &SavedConnection) -> Result<AgentAccess> {
    refuse_while_paused()?;
    let access = agent_access(saved)?;
    if access == AgentAccess::Off {
        anyhow::bail!(hidden_message(&saved.name));
    }
    Ok(access)
}

pub(crate) async fn open_for_agent(
    saved: &SavedConnection,
    database: Option<&str>,
) -> Result<Arc<dyn Connection>> {
    visible_access(saved)?;
    open_connection(saved, database).await
}

/// Open a driver connection for a saved connection config.
///
/// When `database` is `Some`, the connection is opened against that specific
/// database (for drivers like PostgreSQL that scope connections per-database).
async fn open_connection(
    saved: &SavedConnection,
    database: Option<&str>,
) -> Result<Arc<dyn Connection>> {
    ensure_unlocked(&saved.name, &saved.params)?;
    let registry = DriverRegistry::with_defaults();
    let driver = registry
        .get(&saved.driver)
        .ok_or_else(|| anyhow::anyhow!("unknown driver '{}'", saved.driver))?;

    let param = |name: &str| saved.params.get(name).map(String::as_str).unwrap_or("");
    let target = param("target_session_attrs");
    let client_features = [
        "socket",
        "login_path",
        "option_file",
        "option_group",
        "compression",
        "enable_cleartext_plugin",
        "init_commands",
    ]
    .iter()
    .any(|name| !["", "false"].contains(&param(name).trim()));
    if (driver.name() == "postgres"
        && (!param("service").is_empty()
            || param("host").contains(',')
            || !["", "any"].contains(&target)))
        || (driver.name() == "mysql" && client_features)
    {
        anyhow::bail!(
            "Only the ZQLZ app can open '{}'. Start it first.",
            saved.name
        );
    }

    let mut config = connection_config(saved);
    if let Some(db) = database {
        config = config.with_param("database", db);
    }

    let connection = driver
        .connect(&config)
        .await
        .with_context(|| format!("connecting to '{}'", saved.name))?;

    Ok(connection)
}

/// Whether a statement is routed through `Connection::query` by its leading
/// keyword. Only a routing hint: `execute` also returns the rows of anything
/// else that has a result set.
fn is_query(sql: &str) -> bool {
    matches!(
        leading_word(sql).as_str(),
        "SELECT" | "WITH" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "TABLE" | "VALUES"
    )
}

/// First keyword of `sql`, upper-cased, skipping whitespace, comments and `(`.
fn leading_word(sql: &str) -> String {
    let mut rest = sql;
    loop {
        rest = rest.trim_start_matches(|c: char| c.is_whitespace() || c == '(');
        if let Some(after) = rest.strip_prefix("--") {
            rest = after.split_once('\n').map_or("", |(_, tail)| tail);
        } else if let Some(after) = rest.strip_prefix("/*") {
            rest = after.split_once("*/").map_or("", |(_, tail)| tail);
        } else {
            break;
        }
    }
    rest.chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use zqlz_core::{ColumnMeta as CoreColumn, QueryResult, Value};

    fn result(
        columns: &[&str],
        rows: Vec<Vec<Value>>,
        affected: u64,
        notice: &[&str],
    ) -> QueryResult {
        let mut result = QueryResult::empty();
        result.columns = columns
            .iter()
            .map(|name| CoreColumn {
                name: name.to_string(),
                data_type: "text".into(),
                ..Default::default()
            })
            .collect();
        result.rows = rows
            .into_iter()
            .map(|values| zqlz_core::Row::new(Vec::new(), values))
            .collect();
        result.affected_rows = affected;
        result.warnings = notice.iter().map(|n| n.to_string()).collect();
        result
    }

    #[test]
    fn leading_word_skips_comments_and_parens() {
        assert_eq!(leading_word("  /* hi */ -- x\n (select 1)"), "SELECT");
        assert_eq!(leading_word("withdraw()"), "WITHDRAW");
        assert!(is_query("values (1)"));
        assert!(is_query("TABLE users"));
        assert!(!is_query("insert into t values (1) returning id"));
        assert!(!is_query("withdraw()"));
    }

    #[test]
    fn execute_with_result_set_keeps_rows_and_notices() {
        let returning = zqlz_core::StatementResult {
            is_query: true,
            result: Some(result(
                &["id", "name"],
                vec![
                    vec![Value::Int64(1), Value::Null],
                    vec![Value::Int64(2), Value::String("NULL".into())],
                ],
                0,
                &["NOTICE: hi"],
            )),
            affected_rows: 2,
            error: None,
        };
        let statement = statement_from_execute("INSERT ... RETURNING id", returning);
        assert_eq!(statement.columns.len(), 2);
        assert_eq!(statement.rows.len(), 2);
        assert_eq!(statement.affected_rows, 2);
        assert_eq!(statement.warnings, vec!["NOTICE: hi"]);
        // SQL NULL and the string 'NULL' stay distinguishable in the typed cells.
        assert_eq!(statement.rows[0].cells[1], serde_json::Value::Null);
        assert_eq!(statement.rows[1].cells[1], serde_json::json!("NULL"));
    }

    #[test]
    fn execute_without_result_set_reports_counts_and_notices_only() {
        let command = zqlz_core::StatementResult {
            is_query: false,
            result: Some(result(&[], Vec::new(), 0, &["NOTICE: hi"])),
            affected_rows: 3,
            error: None,
        };
        let statement = statement_from_execute("UPDATE t SET a = 1", command);
        assert!(statement.columns.is_empty() && statement.rows.is_empty());
        assert_eq!(statement.affected_rows, 3);
        assert_eq!(statement.warnings, vec!["NOTICE: hi"]);
    }

    #[test]
    fn query_without_result_set_is_reported_as_a_statement() {
        let statement = statement_from_query("SELECT 1 INTO t", result(&[], Vec::new(), 4, &[]));
        assert!(statement.columns.is_empty());
        assert_eq!(statement.affected_rows, 4);

        let statement =
            statement_from_query("SELECT 1 WHERE false", result(&["a"], Vec::new(), 0, &[]));
        assert_eq!(
            statement.columns.len(),
            1,
            "an empty SELECT still shows its columns"
        );
    }

    #[test]
    fn splitting_respects_dollar_quoted_bodies() {
        let statements = split_sql_statements_for_dialect(
            "CREATE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END $$ LANGUAGE plpgsql; SELECT 1;",
            SqlLexDialect::Standard,
        );
        assert_eq!(statements.len(), 2);
    }
}
