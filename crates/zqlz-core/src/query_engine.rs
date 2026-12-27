//! Query execution engine

use crate::{
    Connection, QueryResult, Result, SqlLexDialect, SqlProtectedRangeKind, StatementResult, Value,
    split_sql_statements_for_dialect, sql_protected_ranges_for_dialect,
};
use sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, BinaryOperator, Expr, FromTable, MergeAction, Query,
    SetExpr, SqliteOnConflict, Statement,
};
use sqlparser::dialect::{
    ClickHouseDialect, Dialect, DuckDbDialect, GenericDialect, MsSqlDialect, MySqlDialect,
    PostgreSqlDialect, SQLiteDialect,
};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};
use std::sync::Arc;

/// Information about a destructive operation that requires confirmation
#[derive(Clone, Debug)]
pub struct DestructiveOperationWarning {
    /// The type of operation (DELETE, UPDATE, DROP, TRUNCATE)
    pub operation_type: DestructiveOperationType,
    /// The table or object being affected
    pub affected_object: String,
    /// Why this operation is considered destructive
    pub reason: String,
    /// The full SQL statement
    pub sql: String,
}

/// Types of destructive operations
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DestructiveOperationType {
    /// DELETE with a WHERE that `EXPLAIN ANALYZE` would really run
    Delete,
    /// UPDATE with a WHERE that `EXPLAIN ANALYZE` would really run
    Update,
    /// DELETE without WHERE clause
    DeleteWithoutWhere,
    /// UPDATE without WHERE clause
    UpdateWithoutWhere,
    /// DROP TABLE/DATABASE statement
    Drop,
    /// TRUNCATE TABLE statement
    Truncate,
    /// Redis KEYS, which blocks the server while it walks every key
    BlockingScan,
}

impl DestructiveOperationType {
    /// Get a human-readable name for the operation type
    pub fn display_name(&self) -> &'static str {
        match self {
            Self::Delete => "DELETE",
            Self::Update => "UPDATE",
            Self::DeleteWithoutWhere => "DELETE without WHERE",
            Self::UpdateWithoutWhere => "UPDATE without WHERE",
            Self::Drop => "DROP",
            Self::Truncate => "TRUNCATE",
            Self::BlockingScan => "KEYS",
        }
    }
}

/// Bad user SQL (syntax error, division by zero, ...) is expected input, not an app fault, so
/// only connection-level failures are logged at error.
fn log_execution_failure(e: &crate::ZqlzError, msg: &str) {
    use crate::ZqlzError;
    match e {
        ZqlzError::Connection(_) | ZqlzError::Io(_) | ZqlzError::Timeout(_) => {
            tracing::error!(error = %e, "{msg}")
        }
        _ => tracing::warn!(error = %e, "{msg}"),
    }
}

/// Query execution engine
pub struct QueryEngine;

impl QueryEngine {
    /// Create a new query engine
    pub fn new() -> Self {
        Self
    }

    /// Execute a query and return results. `next_statement` is the batch
    /// statement that runs right after it, if any.
    #[tracing::instrument(skip(self, conn, sql, next_statement), fields(sql_preview = %sql.chars().take(100).collect::<String>()))]
    pub async fn execute_query(
        &self,
        conn: &Arc<dyn Connection>,
        sql: &str,
        next_statement: Option<&str>,
    ) -> Result<QueryResult> {
        tracing::info!("executing query");
        let result = conn
            .query_before(sql, &[], next_statement)
            .await
            .inspect_err(|e| {
                log_execution_failure(e, "query execution failed");
            })?;
        tracing::info!(
            rows = result.rows.len(),
            execution_time_ms = result.execution_time_ms,
            "query executed successfully"
        );
        Ok(result)
    }

    /// Execute a query with bound parameter values.
    #[tracing::instrument(skip(self, conn, sql, params, next_statement), fields(sql_preview = %sql.chars().take(100).collect::<String>(), param_count = params.len()))]
    pub async fn execute_query_with_params(
        &self,
        conn: &Arc<dyn Connection>,
        sql: &str,
        params: &[Value],
        next_statement: Option<&str>,
    ) -> Result<QueryResult> {
        tracing::info!("executing query with parameters");
        let result = conn
            .query_before(sql, params, next_statement)
            .await
            .inspect_err(|e| {
                log_execution_failure(e, "query execution failed");
            })?;
        tracing::info!(
            rows = result.rows.len(),
            execution_time_ms = result.execution_time_ms,
            "query executed successfully"
        );
        Ok(result)
    }

    /// Execute a statement (INSERT, UPDATE, DELETE, etc.). `next_statement`
    /// is the batch statement that runs right after it, if any.
    #[tracing::instrument(skip(self, conn, sql, next_statement), fields(sql_preview = %sql.chars().take(100).collect::<String>()))]
    pub async fn execute_statement(
        &self,
        conn: &Arc<dyn Connection>,
        sql: &str,
        next_statement: Option<&str>,
    ) -> Result<StatementResult> {
        tracing::info!("executing statement");
        let result = conn
            .execute_before(sql, &[], next_statement)
            .await
            .inspect_err(|e| {
                log_execution_failure(e, "statement execution failed");
            })?;
        tracing::info!(
            affected_rows = result.affected_rows,
            "statement executed successfully"
        );
        Ok(result)
    }

    /// Execute a statement (INSERT, UPDATE, DELETE, etc.) with bound parameter values.
    #[tracing::instrument(skip(self, conn, sql, params, next_statement), fields(sql_preview = %sql.chars().take(100).collect::<String>(), param_count = params.len()))]
    pub async fn execute_statement_with_params(
        &self,
        conn: &Arc<dyn Connection>,
        sql: &str,
        params: &[Value],
        next_statement: Option<&str>,
    ) -> Result<StatementResult> {
        tracing::info!("executing statement with parameters");
        let result = conn
            .execute_before(sql, params, next_statement)
            .await
            .inspect_err(|e| {
                log_execution_failure(e, "statement execution failed");
            })?;
        tracing::info!(
            affected_rows = result.affected_rows,
            "statement executed successfully"
        );
        Ok(result)
    }

    /// Parse SQL and determine if it's a query or statement
    pub fn is_query(&self, sql: &str) -> bool {
        tracing::trace!(sql_preview = %sql.chars().take(50).collect::<String>(), "checking if SQL is query");
        let dialect = GenericDialect {};
        let sql = strip_leading_comments(sql);
        match Parser::parse_sql(&dialect, sql) {
            Ok(statements) => statements.first().is_some_and(statement_returns_rows),
            Err(_) => first_sql_word(sql, &dialect).is_some_and(|word| {
                matches!(
                    word.as_str(),
                    "SELECT" | "WITH" | "SHOW" | "DESCRIBE" | "EXPLAIN"
                    // Only DuckDB starts a statement with these.
                        | "FROM" | "SUMMARIZE" | "PIVOT" | "UNPIVOT"
                )
            }),
        }
    }

    /// Returns `true` only when every statement in `sql` provably reads without
    /// writing. Unparseable SQL is treated as a write, so callers that gate
    /// unattended execution on this fail closed.
    ///
    /// Catches data-modifying CTEs, `SELECT ... INTO`, row locks
    /// (`FOR UPDATE`), `EXPLAIN ANALYZE` of writes, and calls to well-known
    /// side-effecting built-ins (`setval`, `pg_terminate_backend`, `dblink`,
    /// ...; see [`SIDE_EFFECT_FUNCTIONS`]).
    ///
    /// It cannot see side effects inside user-defined functions, so this is
    /// not a security boundary on its own: the agent `run_query` path also
    /// runs the SQL in a read-only transaction where the database supports
    /// one. Other callers use this only as a best-effort classifier.
    pub fn is_read_only(&self, sql: &str) -> bool {
        self.is_read_only_for_dialect(sql, None)
    }

    /// [`Self::is_read_only`] using the rules of `dialect_id` (`Connection::dialect_id` or the
    /// saved connection's driver name, case-insensitive).
    ///
    /// Accepted ids: `mysql`/`mariadb`, `postgresql`/`postgres`/`pg`, `sqlite`, `redis`,
    /// `mongodb`/`mongo`, `mssql`/`sqlserver`/`sql_server`, `clickhouse`, `duckdb`,
    /// `turso`/`libsql`. `None` and unknown ids are treated like the dialects without a
    /// server-side read-only guard: every statement must be a plain query, `SHOW`,
    /// `DESCRIBE` or `EXPLAIN` without `ANALYZE`, and every dialect-specific function
    /// deny-list applies.
    ///
    /// ClickHouse is judged by the first word of each statement, because most of its own syntax
    /// (`PREWHERE`, `LIMIT ... BY`, `ARRAY JOIN`, `SETTINGS`) does not parse here. Nothing in a
    /// statement that starts as a read can write, apart from the functions it calls.
    ///
    /// MySQL needs its own pass (`#` comments, backslash escapes and `--` needing trailing
    /// whitespace decide where statements end). Redis and MongoDB are allowlists of
    /// commands, not SQL.
    pub fn is_read_only_for_dialect(&self, sql: &str, dialect_id: Option<&str>) -> bool {
        let family = DialectFamily::from_id(dialect_id);
        match family {
            DialectFamily::MySql => mysql_is_read_only(sql),
            DialectFamily::Redis => redis_is_read_only(sql),
            DialectFamily::Mongo => mongo_is_read_only(sql),
            DialectFamily::ClickHouse => clickhouse_is_read_only(sql),
            // The generic parser rejects `[bracketed]` names, `TOP` and table hints, and the
            // T-SQL one stops at the `;` after a `DECLARE`, so each statement is judged alone.
            DialectFamily::MsSql => {
                let statements = split_sql_statements_for_dialect(sql, SqlLexDialect::Standard);
                !statements.is_empty()
                    && statements.iter().all(|statement| {
                        generic_is_read_only(
                            &MsSqlDialect {},
                            strip_leading_comments(statement),
                            family,
                        )
                    })
            }
            DialectFamily::DuckDb => {
                let statements = split_sql_statements_for_dialect(sql, SqlLexDialect::Standard);
                !statements.is_empty()
                    && statements.iter().all(|statement| {
                        let statement = strip_leading_comments(statement);
                        generic_is_read_only(&GenericDialect {}, statement, family)
                            || duckdb_query_is_read_only(statement)
                    })
            }
            _ => {
                // MySQL runs the content of `/*! ... */`, which a parser sees as a comment.
                !sql.contains("/*!")
                    && generic_is_read_only(&GenericDialect {}, strip_leading_comments(sql), family)
            }
        }
    }

    /// The functions `sql` calls that are not plain scalar built-ins (`lower`, `now`, `coalesce`,
    /// ...). A user-defined function can write, which the static check cannot see, so a caller
    /// that runs `sql` without the database's read-only mode refuses these.
    pub fn unvouched_function_calls(&self, sql: &str) -> Vec<String> {
        const SAFE: &[&str] = &[
            "lower",
            "upper",
            "length",
            "char_length",
            "trim",
            "ltrim",
            "rtrim",
            "substr",
            "substring",
            "left",
            "right",
            "concat",
            "coalesce",
            "nullif",
            "abs",
            "round",
            "floor",
            "ceil",
            "ceiling",
            "now",
            "current_date",
            "current_timestamp",
            "date",
            "date_trunc",
            "date_part",
            "extract",
            "cast",
            "to_char",
            "to_date",
            "to_timestamp",
            "replace",
            "strftime",
            "datetime",
            "julianday",
            "ifnull",
            "isnull",
            "greatest",
            "least",
            "lpad",
            "rpad",
            "position",
            "date_add",
            "date_sub",
            "dateadd",
            "datediff",
            "year",
            "month",
            "day",
            "unix_timestamp",
            "from_unixtime",
            "count",
            "sum",
            "avg",
            "min",
            "max",
            "string_agg",
            "group_concat",
            "array_agg",
            "bool_and",
            "bool_or",
            "current_time",
            "localtime",
            "localtimestamp",
            "curdate",
            "curtime",
            "date_format",
            "str_to_date",
            "timestampdiff",
            "timestampadd",
            "getdate",
            "getutcdate",
            "sysdatetime",
            "datepart",
            "datename",
            "eomonth",
            "hour",
            "minute",
            "second",
            "week",
            "quarter",
            "dayofweek",
            "dayofmonth",
            "dayofyear",
            "age",
            "make_date",
            "unixepoch",
            "time",
            "json_extract",
            "json_unquote",
            "json_value",
            "json_query",
            "json_contains",
            "json_length",
            "json_valid",
            "json_typeof",
            "jsonb_typeof",
            "json_array_length",
            "jsonb_array_length",
            "json_extract_path",
            "json_extract_path_text",
            "jsonb_extract_path",
            "jsonb_extract_path_text",
            "json_extract_scalar",
            "isjson",
            "initcap",
            "reverse",
            "split_part",
            "octet_length",
            "iif",
            "nvl",
            "sign",
        ];
        const KEYWORDS: &[&str] = &[
            "in", "any", "all", "exists", "and", "or", "not", "select", "from", "where", "on",
            "as", "case", "when", "then", "else", "end", "like", "ilike", "between", "interval",
            "array", "row", "values", "some", "is", "using",
        ];
        let Ok(tokens) = Tokenizer::new(&GenericDialect {}, sql).tokenize() else {
            return vec!["unparseable text".to_string()];
        };
        let significant: Vec<_> = tokens
            .iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .collect();
        significant
            .iter()
            .enumerate()
            .filter_map(|(index, token)| {
                let (Token::Word(word), Some(Token::LParen)) = (token, significant.get(index + 1))
                else {
                    return None;
                };
                let name = word.value.to_ascii_lowercase();
                // `schema.name(` can be a user function that shares a built-in's name.
                let qualifier = index
                    .checked_sub(2)
                    .filter(|before| {
                        matches!(significant[index - 1], Token::Period) && *before < index
                    })
                    .and_then(|before| match significant[before] {
                        Token::Word(schema) => Some(schema.value.to_ascii_lowercase()),
                        _ => None,
                    });
                if let Some(schema) = qualifier
                    && schema != "pg_catalog"
                {
                    return Some(format!("{schema}.{name}"));
                }
                let known = word.quote_style.is_none()
                    && (SAFE.contains(&name.as_str()) || KEYWORDS.contains(&name.as_str()));
                (!known).then_some(name)
            })
            .collect()
    }

    /// Returns `true` if the SQL contains any DDL statement that modifies the
    /// database schema (CREATE, ALTER, DROP, RENAME, TRUNCATE).
    ///
    /// Callers should invalidate their schema cache after executing SQL for
    /// which this returns `true`.
    pub fn is_schema_modifying(&self, sql: &str) -> bool {
        let dialect = GenericDialect {};
        let sql = strip_leading_comments(sql);
        let Ok(statements) = Parser::parse_sql(&dialect, sql) else {
            return first_sql_word(sql, &dialect).is_some_and(|word| {
                matches!(
                    word.as_str(),
                    "CREATE" | "ALTER" | "DROP" | "RENAME" | "TRUNCATE"
                )
            });
        };

        statements.iter().any(statement_modifies_schema)
    }

    /// What each statement of `sql` does, for a one-line summary: `UPDATE`, `DROP TABLE`,
    /// `ALTER TABLE`, ... When the text does not parse, the leading keyword of each
    /// `;`-separated statement is used.
    pub fn statement_kinds(&self, sql: &str, dialect: Option<&str>) -> Vec<String> {
        let sql = strip_leading_comments(sql);
        let parsed = match DialectFamily::from_id(dialect) {
            DialectFamily::MySql => Parser::parse_sql(&MySqlDialect {}, sql),
            _ => Parser::parse_sql(&GenericDialect {}, sql),
        };
        match parsed {
            Ok(statements) => statements
                .iter()
                .map(|statement| statement_kind(&statement.to_string()))
                .collect(),
            Err(_) => sql
                .split(';')
                .map(str::trim)
                .filter(|statement| !statement.is_empty())
                .map(|statement| statement_kind(strip_leading_comments(statement)))
                .collect(),
        }
    }

    /// Whether `sql` parses as SQL of `dialect`. Redis and MongoDB are not SQL and always
    /// count as parsed.
    pub fn parses_for_dialect(&self, sql: &str, dialect: Option<&str>) -> bool {
        let sql = strip_leading_comments(sql);
        let shorthand = table_shorthand(sql);
        let sql = shorthand.as_deref().unwrap_or(sql);
        match DialectFamily::from_id(dialect) {
            DialectFamily::Redis | DialectFamily::Mongo => true,
            DialectFamily::MySql => Parser::parse_sql(&MySqlDialect {}, sql).is_ok(),
            _ => Parser::parse_sql(&GenericDialect {}, sql).is_ok(),
        }
    }

    /// A `SELECT COUNT(*)` that counts the rows a lone single-table `UPDATE` or `DELETE` with a
    /// `WHERE` would touch. `None` for anything else, where the count cannot be derived safely
    /// (joins, `FROM`/`USING`, `LIMIT`, several statements).
    pub fn affected_rows_probe(&self, sql: &str, dialect: Option<&str>) -> Option<String> {
        let sql = strip_leading_comments(sql);
        let mut statements = match DialectFamily::from_id(dialect) {
            DialectFamily::MySql => Parser::parse_sql(&MySqlDialect {}, sql),
            _ => Parser::parse_sql(&GenericDialect {}, sql),
        }
        .ok()?;
        if statements.len() != 1 {
            return None;
        }
        let (table, selection) = match statements.pop()? {
            Statement::Update {
                table,
                from: None,
                selection: Some(selection),
                ..
            } if table.joins.is_empty() => (table.relation, selection),
            Statement::Delete(delete) => {
                let (FromTable::WithFromKeyword(mut from) | FromTable::WithoutKeyword(mut from)) =
                    delete.from;
                let table = from.pop().filter(|_| from.is_empty())?;
                if delete.using.is_some()
                    || !delete.tables.is_empty()
                    || !table.joins.is_empty()
                    || !delete.order_by.is_empty()
                    || delete.limit.is_some()
                {
                    return None;
                }
                (table.relation, delete.selection?)
            }
            _ => return None,
        };
        if !matches!(table, sqlparser::ast::TableFactor::Table { .. }) {
            return None;
        }
        // The count runs before anyone approved the write, and its filter is the agent's text:
        // `WHERE pg_terminate_backend(1)` must not run as part of a count.
        let probe = format!("SELECT COUNT(*) FROM {table} WHERE {selection}");
        self.is_read_only_for_dialect(&probe, dialect)
            .then_some(probe)
    }

    /// [`Self::analyze_for_destructive_operations`] for any dialect: Redis and MongoDB
    /// commands are checked by name, everything else is SQL.
    pub fn analyze_for_destructive_operations_for_dialect(
        &self,
        sql: &str,
        dialect_id: Option<&str>,
    ) -> Option<DestructiveOperationWarning> {
        match DialectFamily::from_id(dialect_id) {
            DialectFamily::Redis => redis_destructive_warning(sql),
            DialectFamily::Mongo => mongo_destructive_warning(sql),
            family => destructive_sql_warning(sql, sql_parser_dialect(family).as_ref()),
        }
    }

    /// Whether every statement of `sql` is an everyday write that an agent may run without
    /// approval under Allow Writes: `INSERT`, `UPDATE`, `DELETE`, `MERGE`, creating tables,
    /// indexes, views, schemas and sequences, and `ALTER TABLE` that only adds or renames.
    /// Everything else goes to the user: text that does not parse, `REPLACE`, `LOAD DATA`,
    /// `COPY`, procedures and dynamic SQL, session, role and server settings, transaction
    /// control, retyping columns, writes to catalog tables (`pg_authid`, `mysql.user`,
    /// `sqlite_master`, ...), and calls to side-effecting built-ins such as `lo_unlink`.
    /// For Redis, the data commands of the command catalog except `PUBLISH`; for MongoDB,
    /// `insert`, `update`, `delete`, `findAndModify`, `create` and `createIndexes` outside
    /// `system.*` collections.
    ///
    /// User-defined functions called from a routine write are not looked into.
    ///
    /// Whether a routine write is still destructive (no `WHERE`, `DEL`, ...) is decided by
    /// [`Self::analyze_for_destructive_operations_for_dialect`].
    pub fn is_routine_write_for_dialect(&self, sql: &str, dialect_id: Option<&str>) -> bool {
        is_routine_write(sql, dialect_id, RoutineScope::default())
    }

    /// Analyze SQL statement for destructive operations that require confirmation
    pub fn analyze_for_destructive_operations(
        &self,
        sql: &str,
    ) -> Option<DestructiveOperationWarning> {
        destructive_sql_warning(sql, &GenericDialect {})
    }

    /// Generate a DELETE statement with primary key WHERE clause
    ///
    /// Builds a parameterized DELETE statement using primary key columns for the WHERE clause.
    /// This is safer and more efficient than using full row matching.
    ///
    /// # Arguments
    /// * `table_name` - Name of the table to delete from
    /// * `pk_columns` - Names of the primary key columns
    /// * `pk_values` - Values for the primary key columns (must match order of pk_columns)
    ///
    /// # Returns
    /// A tuple of (SQL string, parameter values) ready for execution
    ///
    /// # Example
    /// ```ignore
    /// let (sql, params) = engine.generate_delete_by_pk(
    ///     "users",
    ///     &["id"],
    ///     &[Value::Integer(123)]
    /// );
    /// // sql: "DELETE FROM users WHERE id = ?"
    /// // params: [Value::Integer(123)]
    /// ```
    #[cfg(test)]
    pub fn generate_delete_by_pk(
        &self,
        table_name: &str,
        pk_columns: &[String],
        pk_values: &[crate::Value],
    ) -> (String, Vec<crate::Value>) {
        if pk_columns.is_empty() || pk_values.is_empty() {
            tracing::warn!("Cannot generate DELETE with empty primary key columns or values");
            return (String::new(), Vec::new());
        }

        if pk_columns.len() != pk_values.len() {
            tracing::warn!(
                "Primary key column count ({}) does not match value count ({})",
                pk_columns.len(),
                pk_values.len()
            );
            return (String::new(), Vec::new());
        }

        let where_conditions: Vec<String> = pk_columns
            .iter()
            .map(|col| format!("\"{}\" = ?", col.replace('"', "\"\"")))
            .collect();

        let sql = format!(
            "DELETE FROM \"{}\" WHERE {}",
            table_name.replace('"', "\"\""),
            where_conditions.join(" AND ")
        );

        let params = pk_values.to_vec();

        tracing::debug!(
            table = %table_name,
            pk_columns = ?pk_columns,
            "generated DELETE statement with primary key"
        );

        (sql, params)
    }

    /// Generate a DELETE statement using all column values for matching
    ///
    /// Builds a DELETE statement that matches on all column values. This is used when
    /// no primary key is available. NULL values are matched with IS NULL.
    ///
    /// # Arguments
    /// * `table_name` - Name of the table to delete from
    /// * `column_names` - Names of all columns in the row
    /// * `column_values` - Values for all columns (must match order of column_names)
    ///
    /// # Returns
    /// A tuple of (SQL string, parameter values) ready for execution
    #[cfg(test)]
    pub fn generate_delete_by_full_row(
        &self,
        table_name: &str,
        column_names: &[String],
        column_values: &[crate::Value],
    ) -> (String, Vec<crate::Value>) {
        if column_names.is_empty() || column_values.is_empty() {
            tracing::warn!("Cannot generate DELETE with empty columns or values");
            return (String::new(), Vec::new());
        }

        if column_names.len() != column_values.len() {
            tracing::warn!(
                "Column count ({}) does not match value count ({})",
                column_names.len(),
                column_values.len()
            );
            return (String::new(), Vec::new());
        }

        let mut where_conditions = Vec::new();
        let mut params = Vec::new();

        for (col_name, col_value) in column_names.iter().zip(column_values.iter()) {
            if matches!(col_value, crate::Value::Null) {
                where_conditions.push(format!("\"{}\" IS NULL", col_name.replace('"', "\"\"")));
            } else {
                where_conditions.push(format!("\"{}\" = ?", col_name.replace('"', "\"\"")));
                params.push(col_value.clone());
            }
        }

        let sql = format!(
            "DELETE FROM \"{}\" WHERE {}",
            table_name.replace('"', "\"\""),
            where_conditions.join(" AND ")
        );

        tracing::debug!(
            table = %table_name,
            column_count = column_names.len(),
            "generated DELETE statement with full row match"
        );

        (sql, params)
    }

    /// Generate a DROP TABLE statement
    ///
    /// Returns a DROP TABLE statement. The caller is responsible for executing this
    /// through proper confirmation flows (Feature 113 guardrails).
    pub fn generate_drop_table(&self, table_name: &str, if_exists: bool) -> String {
        let if_exists_clause = if if_exists { " IF EXISTS" } else { "" };
        let sql = format!(
            "DROP TABLE{} \"{}\"",
            if_exists_clause,
            table_name.replace('"', "\"\"")
        );

        tracing::debug!(table = %table_name, "generated DROP TABLE statement");
        sql
    }

    /// Generate a TRUNCATE TABLE statement
    ///
    /// Returns a TRUNCATE TABLE statement. The caller is responsible for executing this
    /// through proper confirmation flows (Feature 113 guardrails).
    #[cfg(test)]
    pub fn generate_truncate_table(&self, table_name: &str) -> String {
        let sql = format!("TRUNCATE TABLE \"{}\"", table_name.replace('"', "\"\""));

        tracing::debug!(table = %table_name, "generated TRUNCATE TABLE statement");
        sql
    }
}

impl Default for QueryEngine {
    fn default() -> Self {
        Self::new()
    }
}

/// Drops leading whitespace and comments (`# ...`, `-- ...`, `/* ... */`) so classification
/// sees the first real keyword. `/*! ... */` is not skipped: MySQL executes its content.
///
/// A `#` cannot start a statement in any dialect, so stripping it is safe outside MySQL too.
fn strip_leading_comments(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        let rest = if sql.starts_with('#') || sql.starts_with("--") {
            sql.find('\n').map(|newline| &sql[newline + 1..])
        } else if sql.starts_with("/*") && !sql.starts_with("/*!") {
            sql.find("*/").map(|end| &sql[end + 2..])
        } else {
            return sql;
        };
        match rest {
            Some(rest) => sql = rest,
            None => return "",
        }
    }
}

/// Parses for classification. Text sqlparser 0.52 rejects gets one more try in the form
/// [`parser_gap_rewrite`] gives it; anything else that does not parse stays an error.
fn parse_for_classification(
    dialect: &dyn Dialect,
    sql: &str,
) -> std::result::Result<Vec<Statement>, sqlparser::parser::ParserError> {
    let sql = strip_leading_comments(sql);
    parse_all(dialect, sql).or_else(|error| match parser_gap_rewrite(dialect, sql) {
        Some(rewritten) => parse_all(dialect, &rewritten).map_err(|_| error),
        None => Err(error),
    })
}

/// `Parser::parse_sql` that fails when it did not read the whole text. sqlparser stops at an
/// `END` after a statement (for `BEGIN ... END`) and hands back what came before, so T-SQL's
/// `SELECT 1 x END CONVERSATION h` looks like a lone `SELECT`, while the server runs the rest.
fn parse_all(
    dialect: &dyn Dialect,
    sql: &str,
) -> std::result::Result<Vec<Statement>, sqlparser::parser::ParserError> {
    let mut parser = Parser::new(dialect).try_with_sql(sql)?;
    let statements = parser.parse_statements()?;
    match parser.peek_token().token {
        Token::EOF => Ok(statements),
        unread => Err(sqlparser::parser::ParserError::ParserError(format!(
            "unexpected {unread} after the statement"
        ))),
    }
}

/// `sql` with the parts sqlparser 0.52 cannot read rewritten to ones it can, for
/// classification only. Each edit keeps the statement's kind and the table it writes:
/// MySQL's `UPDATE ... LIMIT n` loses the limit (so it is judged as touching more rows,
/// never fewer), Postgres' `CREATE UNLOGGED TABLE` loses `UNLOGGED`, and Postgres'
/// `INSERT ... SELECT ... FROM t RETURNING ...`, where the parser takes `RETURNING` for an
/// alias of `t`, gets a `WHERE TRUE` in front of it. `None` when nothing applies.
fn parser_gap_rewrite(dialect: &dyn Dialect, sql: &str) -> Option<String> {
    let mysql = dialect.is::<MySqlDialect>();
    let postgres = dialect.is::<PostgreSqlDialect>();
    if !mysql && !postgres {
        return None;
    }
    let tokens = Tokenizer::new(dialect, sql).tokenize_with_location().ok()?;
    let line_starts: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(index, _)| index + 1))
        .collect();
    let offset = |location: &sqlparser::tokenizer::Location| -> Option<usize> {
        let line_start = *line_starts.get(usize::try_from(location.line).ok()?.checked_sub(1)?)?;
        let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
        let line = sql.get(line_start..)?;
        Some(
            line_start
                + line
                    .char_indices()
                    .nth(column)
                    .map_or(line.len(), |(index, _)| index),
        )
    };
    let significant: Vec<(usize, &Token)> = tokens
        .iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .map(|token| Some((offset(&token.location)?, &token.token)))
        .collect::<Option<_>>()?;
    let keyword = |token: &Token, expected: &str| matches!(token, Token::Word(word) if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(expected));

    let mut edits: Vec<(usize, usize, &str)> = Vec::new();
    let mut depth = 0usize;
    let mut statement_start = 0usize;
    for (index, (start, token)) in significant.iter().enumerate() {
        let next = |step: usize| significant.get(index + step);
        let first = significant.get(statement_start).map(|(_, token)| *token);
        match token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::SemiColon => {
                depth = 0;
                statement_start = index + 1;
            }
            _ if depth > 0 => {}
            _ if mysql
                && keyword(token, "LIMIT")
                && first.is_some_and(|first| keyword(first, "UPDATE"))
                && matches!(next(1), Some((_, Token::Number(..))))
                && next(2).is_none_or(|(_, token)| matches!(token, Token::SemiColon)) =>
            {
                let end = next(2).map_or(sql.len(), |(end, _)| *end);
                edits.push((*start, end, ""));
            }
            _ if postgres
                && keyword(token, "UNLOGGED")
                && index
                    .checked_sub(1)
                    .and_then(|previous| significant.get(previous))
                    .is_some_and(|(_, previous)| keyword(previous, "CREATE"))
                && next(1).is_some_and(|(_, next)| keyword(next, "TABLE")) =>
            {
                let end = next(1).map_or(sql.len(), |(end, _)| *end);
                edits.push((*start, end, ""));
            }
            _ if postgres
                && keyword(token, "RETURNING")
                && first.is_some_and(|first| keyword(first, "INSERT"))
                && index
                    .checked_sub(1)
                    .and_then(|previous| significant.get(previous))
                    .is_some_and(|(_, previous)| matches!(previous, Token::Word(_))) =>
            {
                edits.push((*start, *start, "WHERE TRUE "));
            }
            _ => {}
        }
    }
    if edits.is_empty() {
        return None;
    }
    let mut rewritten = String::with_capacity(sql.len() + 16);
    let mut copied = 0;
    for (start, end, replacement) in edits {
        rewritten.push_str(sql.get(copied..start)?);
        rewritten.push_str(replacement);
        copied = end;
    }
    rewritten.push_str(sql.get(copied..)?);
    Some(rewritten)
}

fn generic_is_read_only(
    dialect: &dyn sqlparser::dialect::Dialect,
    sql: &str,
    family: DialectFamily,
) -> bool {
    if sqlite_pragma_is_read(sql) {
        return true;
    }
    let shorthand = table_shorthand(sql);
    let sql = shorthand.as_deref().unwrap_or(sql);
    match parse_all(dialect, sql) {
        Ok(statements) => {
            !statements.is_empty()
                && statements.iter().all(|statement| {
                    // The read-only guard's ROLLBACK undoes a Postgres `SET`.
                    statement_is_read_only(statement)
                        || statement_sets_search_path(statement, family)
                        || mssql_declares_variables(statement, family)
                })
                && !calls_side_effecting_function(dialect, sql, family, false)
        }
        Err(_) => false,
    }
}

/// Judges the queries of DuckDB that the parser does not know (`FROM t`, `SUMMARIZE t`,
/// `PIVOT t ON c`) by their words. Inside a query only a data-modifying CTE writes, and that
/// needs its keyword.
fn duckdb_query_is_read_only(statement: &str) -> bool {
    const QUERIES: &[&str] = &[
        "SELECT",
        "FROM",
        "WITH",
        "VALUES",
        "SUMMARIZE",
        "DESCRIBE",
        "PIVOT",
        "UNPIVOT",
    ];
    const WRITES: &[&str] = &[
        "insert", "update", "delete", "merge", "into", "create", "drop", "alter", "copy", "call",
        "execute",
    ];
    let dialect = GenericDialect {};
    // Escapes and dollar quotes are read differently by the tokenizer and by DuckDB.
    if statement.contains(['\\', '$']) || statement.contains("/*!") {
        return false;
    }
    let Ok(tokens) = Tokenizer::new(&dialect, statement).tokenize() else {
        return false;
    };
    first_sql_word(statement, &dialect).is_some_and(|word| QUERIES.contains(&word.as_str()))
        && !tokens.iter().any(|token| match token {
            Token::SemiColon => true,
            Token::Word(word) => {
                word.quote_style.is_none()
                    && WRITES
                        .iter()
                        .any(|write| word.value.eq_ignore_ascii_case(write))
            }
            _ => false,
        })
        && !calls_side_effecting_function(&dialect, statement, DialectFamily::DuckDb, false)
}

/// `DECLARE @x int = ...` only creates variables that end with the batch. Cursors are not
/// variables, and the initial value is checked like any other expression by
/// [`calls_side_effecting_function`].
fn mssql_declares_variables(statement: &Statement, family: DialectFamily) -> bool {
    family == DialectFamily::MsSql
        && matches!(statement, Statement::Declare { stmts } if stmts.iter().all(|declare| {
            declare.declare_type.is_none()
                && declare.for_query.is_none()
                && declare.names.iter().all(|name| name.value.starts_with('@'))
        }))
}

/// MySQL scripts are split with MySQL's own lexing rules and each statement is judged on its
/// own. Text the generic parser would read differently from the server (`--x`, executable
/// `/*! ... */` comments) fails closed instead of being parsed.
fn mysql_is_read_only(sql: &str) -> bool {
    let statements = split_sql_statements_for_dialect(sql, SqlLexDialect::MySql);
    !statements.is_empty()
        && statements
            .iter()
            .all(|statement| mysql_statement_is_read_only(statement))
}

fn mysql_statement_is_read_only(statement: &str) -> bool {
    // A backslash escapes the quote in MySQL but not in the parser, so `'a\\'; DROP ...`
    // would be read as two different strings.
    if statement.contains('\\')
        || statement.contains("/*!")
        || statement.contains("/*M!")
        || has_double_dash_operator(statement)
    {
        return false;
    }
    let statement = strip_leading_comments(statement);
    let first_word = statement
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .next()
        .unwrap_or_default();
    // Everything `SHOW` can list is a read. `EXPLAIN` and everything else go through the
    // parser below. `USE` is not a read: it outlives the read-only transaction and would
    // switch the database of a session the user's editor shares.
    if ["SHOW", "DESCRIBE", "DESC"]
        .iter()
        .any(|keyword| first_word.eq_ignore_ascii_case(keyword))
    {
        return true;
    }
    generic_is_read_only(&MySqlDialect {}, statement, DialectFamily::MySql)
}

/// MySQL reads `--` as two minus signs unless whitespace follows, but SQL parsers read it as
/// a comment that hides the rest of the line.
fn has_double_dash_operator(sql: &str) -> bool {
    let ranges = sql_protected_ranges_for_dialect(sql, SqlLexDialect::MySql);
    // Ranges come in text order, so one pass over both stays linear on large scripts.
    let mut ranges = ranges.iter().peekable();
    let bytes = sql.as_bytes();
    (0..bytes.len().saturating_sub(1)).any(|index| {
        if bytes[index] != b'-' || bytes[index + 1] != b'-' {
            return false;
        }
        while ranges.next_if(|range| range.end <= index).is_some() {}
        !ranges.peek().is_some_and(|range| range.contains(index))
    })
}

fn clickhouse_is_read_only(sql: &str) -> bool {
    let statements = split_sql_statements_for_dialect(sql, SqlLexDialect::ClickHouse);
    !statements.is_empty()
        && statements
            .iter()
            .all(|statement| clickhouse_statement_is_read_only(statement))
}

fn clickhouse_statement_is_read_only(statement: &str) -> bool {
    const READS: &[&str] = &[
        "SELECT", "WITH", "FROM", "SHOW", "DESCRIBE", "DESC", "EXISTS", "CHECK", "EXPLAIN",
    ];
    let mut index = 0;
    let mut words: Vec<&str> = Vec::new();
    let ranges = sql_protected_ranges_for_dialect(statement, SqlLexDialect::ClickHouse);
    let mut ranges = ranges.iter().peekable();
    // The name just read, for when a parenthesis makes it a call.
    let mut name: Option<&str> = None;
    while index < statement.len() {
        if let Some(range) = ranges.next_if(|range| range.start == index) {
            let text = &statement[range.start..range.end];
            match range.kind {
                // What a nested or unclosed comment hides depends on the server's version.
                SqlProtectedRangeKind::Comment => {
                    if text.starts_with("/*")
                        && (text.matches("/*").count() != 1 || !text.ends_with("*/"))
                    {
                        return false;
                    }
                }
                SqlProtectedRangeKind::QuotedIdentifier => name = Some(text),
                _ => name = None,
            }
            index = range.end;
            continue;
        }
        let rest = &statement[index..];
        let length = rest
            .find(|character: char| !(character.is_alphanumeric() || character == '_'))
            .unwrap_or(rest.len());
        if length > 0 {
            name = Some(&rest[..length]);
            words.push(&rest[..length]);
            index += length;
            continue;
        }
        let character = rest.chars().next().unwrap_or(' ');
        if character == '('
            && let Some(called) = name.take()
        {
            // `\`u\x72l\`(...)` is a call of `url`.
            if called.contains('\\')
                || function_is_denied(
                    &called.trim_matches(['`', '"']).to_ascii_lowercase(),
                    DialectFamily::ClickHouse,
                )
            {
                return false;
            }
        }
        if !character.is_whitespace() {
            name = None;
        }
        index += character.len_utf8();
    }
    let is = |position: usize, keyword: &str| {
        words
            .get(position)
            .is_some_and(|word| word.eq_ignore_ascii_case(keyword))
    };
    READS.iter().any(|keyword| is(0, keyword))
        // `EXPLAIN ANALYZE` runs what it explains.
        && !(is(0, "EXPLAIN") && is(1, "ANALYZE"))
        // `WITH ... INSERT INTO`, `EXPLAIN INSERT INTO` and `INTO OUTFILE`.
        && !(0..words.len()).any(|position| is(position, "INTO"))
}

/// SQLite pragmas that only report. Those in the first list take a table or index name in
/// parentheses; every other pragma's `(value)` form sets it, like `= value`.
const SQLITE_PRAGMAS_WITH_NAME: &[&str] = &[
    "table_info",
    "table_xinfo",
    "table_list",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
    "foreign_key_check",
    "integrity_check",
    "quick_check",
];
const SQLITE_READ_PRAGMAS: &[&str] = &[
    "database_list",
    "collation_list",
    "function_list",
    "module_list",
    "pragma_list",
    "compile_options",
    "foreign_keys",
    "user_version",
    "schema_version",
    "application_id",
    "data_version",
    "encoding",
    "page_size",
    "page_count",
    "freelist_count",
    "journal_mode",
    "auto_vacuum",
    "busy_timeout",
    "cache_size",
    "synchronous",
    "query_only",
    "recursive_triggers",
];

/// A lone `PRAGMA [schema.]name` or `PRAGMA [schema.]name(table)` that only reports, e.g.
/// `PRAGMA table_info(users)`. The parser only accepts quoted arguments, so this is read
/// from the text.
fn sqlite_pragma_is_read(sql: &str) -> bool {
    let statement = sql.trim().trim_end_matches(';').trim_end();
    let Some((keyword, rest)) = statement.split_once(char::is_whitespace) else {
        return false;
    };
    if !keyword.eq_ignore_ascii_case("pragma") {
        return false;
    }
    let is_name = |text: &str| {
        !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    let (name, argument) = match rest.trim().split_once('(') {
        Some((name, argument)) => (name.trim_end(), argument.strip_suffix(')').map(str::trim)),
        None => (rest.trim(), None),
    };
    let pragma = match name.split_once('.') {
        Some((schema, pragma)) if is_name(schema) => pragma,
        Some(_) => return false,
        None => name,
    }
    .to_ascii_lowercase();
    if !is_name(&pragma) {
        return false;
    }
    match argument {
        None if rest.contains('(') => false,
        None => {
            SQLITE_READ_PRAGMAS.contains(&pragma.as_str())
                || SQLITE_PRAGMAS_WITH_NAME.contains(&pragma.as_str())
        }
        Some(argument) => {
            let unquoted = ['\'', '"', '`']
                .iter()
                .find_map(|quote| argument.strip_prefix(*quote)?.strip_suffix(*quote))
                .unwrap_or(argument);
            SQLITE_PRAGMAS_WITH_NAME.contains(&pragma.as_str()) && is_name(unquoted)
        }
    }
}

fn first_sql_word(sql: &str, dialect: &dyn sqlparser::dialect::Dialect) -> Option<String> {
    let mut tokenizer = Tokenizer::new(dialect, sql);
    let tokens = tokenizer.tokenize().ok()?;
    tokens.into_iter().find_map(|token| match token {
        Token::Word(word) if word.quote_style.is_none() => Some(word.value.to_ascii_uppercase()),
        _ => None,
    })
}

fn statement_returns_rows(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Query(_)
            | Statement::ShowFunctions { .. }
            | Statement::ShowVariable { .. }
            | Statement::ShowStatus { .. }
            | Statement::ShowVariables { .. }
            | Statement::ShowCreate { .. }
            | Statement::ShowColumns { .. }
            | Statement::ShowDatabases { .. }
            | Statement::ShowSchemas { .. }
            | Statement::ShowTables { .. }
            | Statement::ShowViews { .. }
            | Statement::ShowCollation { .. }
            | Statement::ExplainTable { .. }
            | Statement::Explain { .. }
    )
}

/// Postgres' `TABLE x` is `SELECT * FROM x`, but the generic dialect cannot
/// parse it. Only a lone statement naming a plain (optionally quoted,
/// schema-qualified) identifier is rewritten; anything else stays unparseable
/// and therefore fails closed.
fn table_shorthand(sql: &str) -> Option<String> {
    let statement = sql.trim().trim_end_matches(';').trim();
    let (keyword, name) = statement.split_once(char::is_whitespace)?;
    let name = name.trim();
    let is_identifier = |part: &str| match part.strip_prefix('"').and_then(|p| p.strip_suffix('"'))
    {
        Some(quoted) => !quoted.is_empty() && !quoted.contains('"'),
        None => {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_alphanumeric() || c == '_' || c == '$')
        }
    };
    (keyword.eq_ignore_ascii_case("table") && name.split('.').all(is_identifier))
        .then(|| format!("SELECT * FROM {name}"))
}

fn statement_is_read_only(statement: &Statement) -> bool {
    match statement {
        Statement::Query(query) => query_is_read_only(query),
        // `EXPLAIN (ANALYZE) ...` carries the flag in `options`, not `analyze`.
        Statement::Explain {
            analyze,
            options,
            statement,
            ..
        } => (!analyze && options.is_none()) || statement_is_read_only(statement),
        other => statement_returns_rows(other),
    }
}

fn query_is_read_only(query: &Query) -> bool {
    let ctes_read_only = query.with.as_ref().is_none_or(|with| {
        with.cte_tables
            .iter()
            .all(|cte| query_is_read_only(&cte.query))
    });
    // `FOR UPDATE` / `FOR SHARE` take row locks, which block writers.
    ctes_read_only && query.locks.is_empty() && set_expr_is_read_only(&query.body)
}

fn set_expr_is_read_only(set_expr: &SetExpr) -> bool {
    match set_expr {
        SetExpr::Select(select) => select.into.is_none(),
        SetExpr::Query(query) => query_is_read_only(query),
        SetExpr::SetOperation { left, right, .. } => {
            set_expr_is_read_only(left) && set_expr_is_read_only(right)
        }
        SetExpr::Values(_) | SetExpr::Table(_) => true,
        _ => false,
    }
}

/// Built-ins that change state without being a write statement, so a
/// read-only transaction does not stop them (or, for `nextval`/`setval`, they
/// fail only at run time). Matched case-insensitively on the bare function
/// name, whatever schema qualifies it.
///
/// Unknown and user-defined functions are deliberately allowed: refusing every
/// function we cannot classify would break ordinary reads (`count`, `lower`,
/// `my_schema.my_view_fn()`), and the read-only transaction covers their writes.
const SIDE_EFFECT_FUNCTIONS: &[&str] = &[
    // sequences and transaction ids
    "nextval",
    "setval",
    "txid_current",
    "pg_current_xact_id",
    // session and server state
    "set_config",
    "pg_sleep",
    "pg_sleep_for",
    "pg_sleep_until",
    "pg_notify",
    "pg_reload_conf",
    "pg_rotate_logfile",
    "pg_switch_wal",
    "pg_promote",
    "pg_export_snapshot",
    "pg_import_system_collations",
    "pg_start_backup",
    "pg_stop_backup",
    // large objects
    "loread",
    "lowrite",
    // MySQL
    "get_lock",
    "release_lock",
    "release_all_locks",
    "sleep",
    "load_file",
    "benchmark",
    // Postgres: reset stats, serialise whole databases, run SQL text
    "pg_stat_statements_reset",
    "database_to_xml",
    "schema_to_xml",
    "cursor_to_xml",
    "query_to_xml",
    // SQLite: load code, touch files
    "load_extension",
    "writefile",
    "readfile",
    "edit",
];

/// Prefixes of function families that are all side-effecting.
const SIDE_EFFECT_FUNCTION_PREFIXES: &[&str] = &[
    "pg_terminate_",
    "pg_cancel_",
    "pg_advisory_",
    "pg_try_advisory_",
    "pg_create_",
    "pg_drop_",
    "pg_replication_",
    "pg_logical_",
    "pg_wal_replay_",
    "pg_backup_",
    "pg_stat_reset",
    "pg_read_",
    "pg_ls_",
    "pg_stat_file",
    "pg_file_",
    "lo_",
    "dblink",
    // run the SQL text they are given
    "query_to_xml",
];

/// Table functions and procedures that read files, reach other servers or run commands.
/// Applied to their own dialect and to unknown ones, so a Postgres function that happens to
/// be called `url` is not blocked.
const CLICKHOUSE_FUNCTIONS: &[&str] = &[
    "arrowflight",
    "azureblobstorage",
    "azureblobstoragecluster",
    "bigquery",
    "cosn",
    "elasticsearch",
    // runs the SQL text it is given
    "eval",
    "executable",
    "file",
    "filecluster",
    "filesystem",
    "gcs",
    "hdfs",
    "hdfscluster",
    "hive",
    "hudi",
    "hudicluster",
    "jdbc",
    "mongodb",
    "mssql",
    "mysql",
    "odbc",
    "oracle",
    "oss",
    "postgresql",
    "redis",
    "remote",
    "remotesecure",
    "s3",
    "s3cluster",
    "sftp",
    "sftpcluster",
    "sqlite",
    "url",
    "urlcluster",
    "ytsaurus",
    // hold the query up, or use up a number of a series
    "sleepeachrow",
    "generateserialid",
];
/// `deltaLakeS3`, `icebergCluster`, `paimonHDFS` and so on, and the functions that send rows to
/// a model: `aiGenerate`, `aiClassify`.
const CLICKHOUSE_FUNCTION_PREFIXES: &[&str] = &[
    "deltalake",
    "iceberg",
    "paimon",
    "aiclassify",
    "aiembed",
    "aiextract",
    "aifilter",
    "aigenerate",
    "airedact",
    "aisimilarity",
    "aitranslate",
];
const DUCKDB_FUNCTIONS: &[&str] = &[
    "glob",
    "sniff_csv",
    "getenv",
    "which_secret",
    // run the SQL text, or read the table or file, they are given the name of
    "query",
    "query_table",
    "json_execute_serialized_sql",
    // change the instance every connection to the file shares
    "checkpoint",
    "force_checkpoint",
    "enable_logging",
    "disable_logging",
    "truncate_duckdb_logs",
    "write_log",
    "enable_profiling",
    "disable_profiling",
    "add_grammar_extension",
    "remove_grammar_extension",
    "register_external_resource",
    "register_external_resource_type",
    "deregister_external_resource",
    "create_external_resource",
    "destroy_external_resource",
    // from extensions
    "st_read",
    "st_read_meta",
    "st_drivers",
    "iceberg_scan",
    "iceberg_metadata",
    "iceberg_snapshots",
    "delta_scan",
    "http_get",
    "http_post",
    "load_aws_credentials",
];
/// What else a table, and so a file, can follow.
const DUCKDB_FROM_KEYWORDS: &[&str] = &[
    "describe",
    "desc",
    "summarize",
    "show",
    "table",
    "pivot",
    "unpivot",
];
const DUCKDB_FUNCTION_PREFIXES: &[&str] = &[
    "read_",
    "parquet_",
    "sqlite_",
    "postgres_",
    "mysql_",
    "quack_",
];
const MSSQL_FUNCTIONS: &[&str] = &[
    "openrowset",
    "openquery",
    "opendatasource",
    "fn_trace_gettable",
    "fn_get_audit_file",
    "fn_xe_file_target_read_file",
    "fn_dump_dblog",
];
/// T-SQL needs no `;` between statements and the parser reads a keyword after a complete
/// `SELECT` as its column alias (`SELECT 1 DELETE FROM t` is two statements to the server), so
/// a reserved word that starts a statement counts as one wherever it appears. A column of that
/// name has to be `[bracketed]`.
const MSSQL_STATEMENT_KEYWORDS: &[&str] = &[
    "insert",
    "update",
    "delete",
    "merge",
    "truncate",
    "create",
    "alter",
    "drop",
    "exec",
    "execute",
    "grant",
    "revoke",
    "deny",
    "backup",
    "restore",
    "bulk",
    "dbcc",
    "kill",
    "shutdown",
    "reconfigure",
    "waitfor",
    "begin",
    "commit",
    "rollback",
    "save",
    "set",
    "use",
    "writetext",
    "updatetext",
    "readtext",
    "checkpoint",
    "open",
    "close",
    "deallocate",
];
/// Table hints that take locks other sessions wait on, like `FOR UPDATE`.
const MSSQL_LOCK_HINTS: &[&str] = &["updlock", "xlock", "tablockx", "holdlock"];
const MSSQL_FUNCTION_PREFIXES: &[&str] = &["xp_", "sp_"];

fn function_is_denied(name: &str, family: DialectFamily) -> bool {
    let applies = |own| family == own || family == DialectFamily::Other;
    let listed = |names: &[&str], prefixes: &[&str]| {
        names.contains(&name) || prefixes.iter().any(|prefix| name.starts_with(prefix))
    };
    listed(SIDE_EFFECT_FUNCTIONS, SIDE_EFFECT_FUNCTION_PREFIXES)
        || (applies(DialectFamily::ClickHouse)
            && listed(CLICKHOUSE_FUNCTIONS, CLICKHOUSE_FUNCTION_PREFIXES))
        || (applies(DialectFamily::DuckDb) && listed(DUCKDB_FUNCTIONS, DUCKDB_FUNCTION_PREFIXES))
        || (applies(DialectFamily::MsSql) && listed(MSSQL_FUNCTIONS, MSSQL_FUNCTION_PREFIXES))
}

/// True when `sql` calls (`name (`) a function in the deny-lists, or uses syntax that writes
/// outside the statement's own result: `INTO` (`SELECT ... INTO OUTFILE|DUMPFILE|@var`),
/// `LOCK IN SHARE MODE` and `@var := ...`. Works on tokens, so string literals and comments
/// never match and a call is found anywhere: select list, FROM, subquery, CTE or EXPLAIN
/// target.
///
/// In a write (`in_write`), `INTO` is its own syntax and the sequence functions of
/// [`ROUTINE_WRITE_FUNCTIONS`] are ordinary.
fn calls_side_effecting_function(
    dialect: &dyn sqlparser::dialect::Dialect,
    sql: &str,
    family: DialectFamily,
    in_write: bool,
) -> bool {
    let Ok(tokens) = Tokenizer::new(dialect, sql).tokenize() else {
        return true;
    };
    let mut significant = tokens
        .iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .peekable();
    let duckdb_files = matches!(family, DialectFamily::DuckDb | DialectFamily::Other);
    let mut after_from = false;
    let mut depth = 0usize;
    // Paren depth of the FROM list being read, so `FROM a, 'file.csv'` is seen too.
    let mut from_list_depth: Option<usize> = None;
    while let Some(token) = significant.next() {
        if matches!(token, Token::Assignment) {
            return true;
        }
        // DuckDB reads `FROM 'data.csv'`, `DESCRIBE 'data.csv'` and `FROM "/path/x.parquet"`
        // as files.
        let from_target = std::mem::take(&mut after_from);
        match token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth = depth.saturating_sub(1);
                if from_list_depth.is_some_and(|from_depth| from_depth > depth) {
                    from_list_depth = None;
                }
            }
            Token::SemiColon => from_list_depth = None,
            Token::Comma if from_list_depth == Some(depth) => after_from = true,
            Token::Word(word)
                if word.quote_style.is_none()
                    && from_list_depth == Some(depth)
                    && FROM_LIST_END
                        .iter()
                        .any(|end| word.value.eq_ignore_ascii_case(end)) =>
            {
                from_list_depth = None;
            }
            _ => {}
        }
        if duckdb_files && from_target {
            match token {
                Token::SingleQuotedString(_) => return true,
                Token::Word(word)
                    if word.quote_style.is_some() && word.value.contains(['/', '.']) =>
                {
                    return true;
                }
                _ => {}
            }
        }
        let Token::Word(word) = token else {
            continue;
        };
        if word.quote_style.is_none() {
            after_from =
                word.value.eq_ignore_ascii_case("from") || word.value.eq_ignore_ascii_case("join");
            if after_from {
                from_list_depth = Some(depth);
            } else if duckdb_files {
                after_from = DUCKDB_FROM_KEYWORDS
                    .iter()
                    .any(|keyword| word.value.eq_ignore_ascii_case(keyword));
            }
            if word.value.eq_ignore_ascii_case("procedure")
                && matches!(significant.peek(), Some(Token::Word(next))
                    if next.value.eq_ignore_ascii_case("analyse")
                        || next.value.eq_ignore_ascii_case("analyze"))
            {
                return true;
            }
        }
        if word.quote_style.is_none() {
            if !in_write && word.value.eq_ignore_ascii_case("into") {
                return true;
            }
            if family == DialectFamily::MsSql
                && ((!in_write
                    && MSSQL_STATEMENT_KEYWORDS
                        .iter()
                        .any(|keyword| word.value.eq_ignore_ascii_case(keyword)))
                    || MSSQL_LOCK_HINTS
                    .iter()
                    .any(|hint| word.value.eq_ignore_ascii_case(hint))
                    // `NEXT VALUE FOR sequence` advances it.
                    || (word.value.eq_ignore_ascii_case("next")
                        && matches!(significant.peek(), Some(Token::Word(next))
                            if next.value.eq_ignore_ascii_case("value"))))
            {
                return true;
            }
            if word.value.eq_ignore_ascii_case("lock")
                && matches!(significant.peek(), Some(Token::Word(next)) if next.value.eq_ignore_ascii_case("in"))
            {
                return true;
            }
        }
        if matches!(significant.peek(), Some(Token::LParen)) {
            let name = word.value.to_ascii_lowercase();
            if function_is_denied(&name, family)
                && !(in_write && ROUTINE_WRITE_FUNCTIONS.contains(&name.as_str()))
            {
                return true;
            }
        }
    }
    false
}

/// Deny-listed built-ins that are ordinary in a write: they only advance or set sequences.
const ROUTINE_WRITE_FUNCTIONS: &[&str] =
    &["nextval", "setval", "txid_current", "pg_current_xact_id"];

/// [`QueryEngine::is_routine_write_for_dialect`]. On a session opened for this call alone
/// (`own_session`), transaction control and switching the database or `search_path` are
/// routine too: nobody else's transaction or editor can be affected.
pub(crate) fn is_routine_write(sql: &str, dialect_id: Option<&str>, scope: RoutineScope) -> bool {
    match DialectFamily::from_id(dialect_id) {
        DialectFamily::Redis => redis_is_routine_write(sql),
        DialectFamily::Mongo => mongo_is_routine_write(sql),
        family => {
            sql_is_routine_write(sql, family, scope)
                && backslash_reading(sql, family)
                    .is_none_or(|other| sql_is_routine_write(&other, family, scope))
        }
    }
}

/// The same text as a server configured the other way reads it: MySQL with
/// `NO_BACKSLASH_ESCAPES`, Postgres with `standard_conforming_strings = off`. Where the two
/// readings split the text differently, a quote can hide a second statement from one of them.
fn backslash_reading(sql: &str, family: DialectFamily) -> Option<String> {
    if !sql.contains('\\') {
        return None;
    }
    match family {
        DialectFamily::MySql => Some(sql.replace('\\', "\\\\")),
        DialectFamily::Postgres => {
            let mut reading = String::with_capacity(sql.len());
            let mut characters = sql.chars();
            while let Some(character) = characters.next() {
                reading.push(character);
                if character == '\\' {
                    match characters.next() {
                        Some('\'') => reading.replace_range(reading.len() - 1.., "''"),
                        Some(escaped) => reading.push(escaped),
                        None => {}
                    }
                }
            }
            Some(reading)
        }
        _ => None,
    }
}

/// Where a script runs: whether the session is the call's own, and the database the agent
/// named (MySQL and SQL Server resolve unqualified names in it).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RoutineScope<'a> {
    pub own_session: bool,
    pub database: Option<&'a str>,
}

fn sql_is_routine_write(sql: &str, family: DialectFamily, scope: RoutineScope) -> bool {
    // The server runs `/*! ... */` and `/*M! ... */` and reads MySQL's `--x` as two minus
    // signs, none of which the parser sees.
    if sql.contains("/*!")
        || sql.contains("/*M!")
        || (family == DialectFamily::MySql && has_double_dash_operator(sql))
    {
        return false;
    }
    let dialect = sql_parser_dialect(family);
    let Ok(statements) = parse_for_classification(dialect.as_ref(), sql) else {
        return false;
    };
    !statements.is_empty()
        && statements
            .iter()
            .all(|statement| statement_is_routine_write(statement, family, scope))
        && !(family == DialectFamily::MsSql && statements.iter().any(names_a_statement_keyword))
        && !calls_side_effecting_function(dialect.as_ref(), sql, family, true)
}

/// T-SQL needs no `;`, so `INSERT INTO a SELECT 1 DELETE FROM t` parses as one INSERT whose
/// column alias is `DELETE`, while the server runs two statements. A statement keyword
/// parsed as a name means the text is read differently from how the server runs it.
fn names_a_statement_keyword(statement: &Statement) -> bool {
    let debug = format!("{statement:?}").to_ascii_lowercase();
    MSSQL_STATEMENT_KEYWORDS
        .iter()
        .any(|keyword| debug.contains(&format!("value: \"{keyword}\", quote_style: none")))
}

fn statement_is_routine_write(
    statement: &Statement,
    family: DialectFamily,
    scope: RoutineScope,
) -> bool {
    let own_session = scope.own_session;
    let routine = match statement {
        Statement::Insert(insert) => {
            !insert.replace_into
                && !insert.overwrite
                && insert.or != Some(SqliteOnConflict::Replace)
        }
        // A temporary table lives in the session, which the user's editors share.
        Statement::CreateTable(create) => !create.or_replace && (own_session || !create.temporary),
        // `CREATE SCHEMA ... AUTHORIZATION role` creates it owned by someone else.
        Statement::CreateSchema { schema_name, .. } => {
            matches!(schema_name, sqlparser::ast::SchemaName::Simple(_))
        }
        Statement::CreateView { temporary, .. } | Statement::CreateSequence { temporary, .. } => {
            own_session || !temporary
        }
        Statement::Update { .. }
        | Statement::Delete(_)
        | Statement::Merge { .. }
        | Statement::CreateIndex(_)
        | Statement::Comment { .. } => true,
        Statement::AlterTable { operations, .. } => operations.iter().all(|operation| {
            matches!(
                operation,
                AlterTableOperation::AddColumn { .. }
                    | AlterTableOperation::AddConstraint(_)
                    | AlterTableOperation::RenameColumn { .. }
                    | AlterTableOperation::RenameConstraint { .. }
                    | AlterTableOperation::RenameTable { .. }
                    | AlterTableOperation::AlterColumn {
                        op: AlterColumnOperation::SetNotNull
                            | AlterColumnOperation::DropNotNull
                            | AlterColumnOperation::SetDefault { .. }
                            | AlterColumnOperation::DropDefault,
                        ..
                    }
            )
        }),
        // `WITH ... INSERT` / `WITH ... UPDATE` parse as a query around the write.
        Statement::Query(query) => match query.body.as_ref() {
            SetExpr::Insert(inner) | SetExpr::Update(inner) => {
                query.locks.is_empty()
                    && query.with.as_ref().is_none_or(|with| {
                        with.cte_tables
                            .iter()
                            .all(|cte| query_is_read_only(&cte.query))
                    })
                    && statement_is_routine_write(inner, family, scope)
            }
            _ => query_is_read_only(query),
        },
        Statement::Use(target) => {
            own_session
                && match target {
                    sqlparser::ast::Use::Object(name)
                    | sqlparser::ast::Use::Database(name)
                    | sqlparser::ast::Use::Schema(name)
                    | sqlparser::ast::Use::Catalog(name) => {
                        !name.0.iter().any(|part| is_system_schema(&part.value))
                    }
                    _ => true,
                }
        }
        Statement::StartTransaction { .. }
        | Statement::Commit { .. }
        | Statement::Rollback { .. }
        | Statement::Savepoint { .. }
        | Statement::ReleaseSavepoint { .. } => own_session,
        other => {
            statement_is_read_only(other)
                || (own_session && statement_sets_search_path(other, family))
        }
    };
    routine
        && !write_targets(statement)
            .iter()
            .any(|name| is_system_object(name, family, scope.database))
        && (own_session
            || !write_targets(statement)
                .iter()
                .any(|name| is_temporary_name(name)))
}

/// `pg_temp.t`, `pg_temp_3.t`, SQLite's `temp.t` and SQL Server's `#t` / `##t` live in the
/// session, which the user's editors share, whatever the statement says about `TEMPORARY`.
fn is_temporary_name(name: &sqlparser::ast::ObjectName) -> bool {
    let Some((object, schemas)) = name.0.split_last() else {
        return false;
    };
    object.value.starts_with('#')
        || schemas.iter().any(|schema| {
            let schema = schema.value.to_ascii_lowercase();
            schema == "temp" || schema == "pg_temp" || schema.starts_with("pg_temp_")
        })
}

/// Postgres' `SET search_path ...`.
fn statement_sets_search_path(statement: &Statement, family: DialectFamily) -> bool {
    matches!(statement, Statement::SetVariable { variables, .. }
    if family == DialectFamily::Postgres
        && variables.len() == 1
        && variables.iter().all(|name| {
            name.0.len() == 1 && name.0.iter().all(|part| part.value.eq_ignore_ascii_case("search_path"))
        }))
}

/// The objects a statement writes to or defines. Tables it only reads (`FROM`, `USING`,
/// subqueries) are not included.
fn write_targets(statement: &Statement) -> Vec<&sqlparser::ast::ObjectName> {
    use sqlparser::ast::{TableFactor, TableWithJoins};
    fn table_names(table: &TableWithJoins) -> Vec<&sqlparser::ast::ObjectName> {
        std::iter::once(&table.relation)
            .chain(table.joins.iter().map(|join| &join.relation))
            .filter_map(|factor| match factor {
                TableFactor::Table { name, .. } => Some(name),
                _ => None,
            })
            .collect()
    }
    match statement {
        Statement::Insert(insert) => vec![&insert.table_name],
        // MySQL's multi-table `UPDATE a JOIN b SET b.x = ...` writes to any joined table.
        Statement::Update { table, .. } => table_names(table),
        Statement::Delete(delete) => {
            let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &delete.from;
            delete
                .tables
                .iter()
                .chain(from.iter().flat_map(table_names))
                .collect()
        }
        Statement::Merge {
            table: TableFactor::Table { name, .. },
            ..
        }
        | Statement::CreateView { name, .. }
        | Statement::CreateSequence { name, .. }
        | Statement::AlterTable { name, .. }
        | Statement::Comment {
            object_name: name, ..
        } => vec![name],
        Statement::CreateTable(create) => vec![&create.name],
        Statement::CreateIndex(index) => vec![&index.table_name],
        Statement::Query(query) => match query.body.as_ref() {
            SetExpr::Insert(inner) | SetExpr::Update(inner) => write_targets(inner),
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

/// Catalog tables and schemas, whose rows are users, privileges and server settings:
/// `pg_catalog.pg_authid`, `mysql.user`, `performance_schema.setup_*`, `sqlite_master`, ...
/// Unqualified `pg_*` names resolve to `pg_catalog` first.
fn is_system_object(
    name: &sqlparser::ast::ObjectName,
    family: DialectFamily,
    database: Option<&str>,
) -> bool {
    let Some((object, schemas)) = name.0.split_last() else {
        return false;
    };
    let object = object.value.to_ascii_lowercase();
    let applies = |own| family == own || family == DialectFamily::Other;
    // On MySQL a database is a schema, so `UPDATE user` inside `mysql` is `mysql.user`.
    let unqualified_in_system_database = schemas.is_empty()
        && matches!(family, DialectFamily::MySql | DialectFamily::MsSql)
        && database.is_some_and(is_system_schema);
    unqualified_in_system_database
        || schemas.iter().any(|schema| is_system_schema(&schema.value))
        || (applies(DialectFamily::Postgres) && object.starts_with("pg_"))
        || (applies(DialectFamily::Sqlite) && object.starts_with("sqlite_"))
}

fn is_system_schema(name: &str) -> bool {
    const SYSTEM_SCHEMAS: &[&str] = &[
        "pg_catalog",
        "pg_toast",
        "information_schema",
        "mysql",
        "sys",
        "performance_schema",
        "master",
        "msdb",
        "system",
    ];
    SYSTEM_SCHEMAS
        .iter()
        .any(|system| name.eq_ignore_ascii_case(system))
}

/// Keywords that end a FROM list at its own paren depth.
const FROM_LIST_END: &[&str] = &[
    "where",
    "group",
    "having",
    "window",
    "qualify",
    "order",
    "limit",
    "offset",
    "fetch",
    "union",
    "except",
    "intersect",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DialectFamily {
    MySql,
    Postgres,
    Sqlite,
    Redis,
    Mongo,
    ClickHouse,
    DuckDb,
    MsSql,
    /// `None`, turso/libsql and unknown ids: no server-side guard is assumed.
    Other,
}

impl DialectFamily {
    fn from_id(id: Option<&str>) -> Self {
        match id.map(str::to_ascii_lowercase).as_deref() {
            Some("mysql" | "mariadb") => Self::MySql,
            Some("postgresql" | "postgres" | "pg") => Self::Postgres,
            Some("sqlite") => Self::Sqlite,
            Some("redis") => Self::Redis,
            Some("mongodb" | "mongo") => Self::Mongo,
            Some("clickhouse") => Self::ClickHouse,
            Some("duckdb") => Self::DuckDb,
            Some("mssql" | "sqlserver" | "sql_server") => Self::MsSql,
            _ => Self::Other,
        }
    }
}

const REDIS_READ_COMMANDS: &[&str] = &[
    "GET",
    "MGET",
    "EXISTS",
    "TYPE",
    "TTL",
    "PTTL",
    "STRLEN",
    "GETRANGE",
    "LRANGE",
    "LLEN",
    "LINDEX",
    "SMEMBERS",
    "SISMEMBER",
    "SCARD",
    "SRANDMEMBER",
    "HGET",
    "HMGET",
    "HGETALL",
    "HKEYS",
    "HVALS",
    "HLEN",
    "HEXISTS",
    "ZRANGE",
    "ZRANGEBYSCORE",
    "ZREVRANGE",
    "ZCARD",
    "ZSCORE",
    "ZRANK",
    "ZCOUNT",
    "SCAN",
    "SSCAN",
    "HSCAN",
    "ZSCAN",
    "INFO",
    "DBSIZE",
    "PING",
    "TIME",
    "XRANGE",
    "XREVRANGE",
    "XLEN",
    "XINFO",
    "XPENDING",
    "JSON.GET",
    "JSON.MGET",
    "JSON.TYPE",
    "JSON.STRLEN",
    "JSON.ARRLEN",
    "JSON.OBJKEYS",
    "JSON.OBJLEN",
    "SUBSTR",
    "LCS",
    "GETBIT",
    "BITCOUNT",
    "BITPOS",
    "BITFIELD_RO",
    "LPOS",
    "SMISMEMBER",
    "SINTER",
    "SINTERCARD",
    "SUNION",
    "SDIFF",
    "HSTRLEN",
    "HRANDFIELD",
    "ZRANGEBYLEX",
    "ZREVRANGEBYSCORE",
    "ZREVRANGEBYLEX",
    "ZREVRANK",
    "ZLEXCOUNT",
    "ZMSCORE",
    "ZRANDMEMBER",
    "ZINTER",
    "ZINTERCARD",
    "ZUNION",
    "ZDIFF",
    "GEOPOS",
    "GEODIST",
    "GEOHASH",
    "GEOSEARCH",
    "GEORADIUS_RO",
    "GEORADIUSBYMEMBER_RO",
    "PFCOUNT",
    "SORT_RO",
    "DUMP",
    "RANDOMKEY",
    "EXPIRETIME",
    "PEXPIRETIME",
];

const REDIS_DESTRUCTIVE_COMMANDS: &[&str] = &[
    "FLUSHALL",
    "FLUSHDB",
    "DEL",
    "UNLINK",
    "EVAL",
    "EVALSHA",
    "FCALL",
    "SWAPDB",
    "SHUTDOWN",
    "GETDEL",
    "RENAME",
    "LTRIM",
    "ZREMRANGEBYRANK",
    "ZREMRANGEBYSCORE",
    "ZREMRANGEBYLEX",
    "XTRIM",
    "RESTORE",
    // Moves the key off this server, replacing it on the target with `REPLACE`.
    "MIGRATE",
    // `DEBUG RELOAD`, `DEBUG SEGFAULT`, ...
    "DEBUG",
];

/// Splits Redis console input into one argument list per line, the way redis-cli splits a
/// line (`sdssplitargs`): in double quotes `\xHH`, `\n`, `\r`, `\t`, `\b`, `\a` and `\<c>`
/// are escapes, in single quotes only `\'` is, a quote may open mid-argument (`a"b c"` is
/// `ab c`), a closing quote must end the argument, and a quote left open at the end of the
/// line is an error. A `#` at the start of an argument comments out the rest of the line.
/// An argument whose `\x` escapes do not form UTF-8 is refused rather than altered. The
/// Redis driver executes exactly these arguments and the agent checks classify them, so both
/// always see the same commands.
pub fn split_redis_commands(input: &str) -> Result<Vec<Vec<String>>> {
    let mut commands = Vec::new();
    for line in input.split('\n') {
        let arguments = split_redis_line(line)?;
        if !arguments.is_empty() {
            commands.push(arguments);
        }
    }
    Ok(commands)
}

fn split_redis_line(line: &str) -> Result<Vec<String>> {
    let error = |message: &str| crate::ZqlzError::Driver(format!("Redis command {message}"));
    // C `isspace` in the C locale: Unicode spaces are part of an argument, as in redis-cli.
    let is_space =
        |character: char| matches!(character, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c');
    let mut arguments = Vec::new();
    let mut characters = line.chars().peekable();
    loop {
        while characters
            .next_if(|character| is_space(*character))
            .is_some()
        {}
        match characters.peek() {
            None | Some('#') => break,
            Some(_) => {}
        }
        let mut argument: Vec<u8> = Vec::new();
        let push = |argument: &mut Vec<u8>, character: char| {
            argument.extend_from_slice(character.encode_utf8(&mut [0; 4]).as_bytes());
        };
        loop {
            match characters.next() {
                None | Some(' ' | '\t' | '\r' | '\0') => break,
                Some(quote @ ('"' | '\'')) => {
                    loop {
                        match characters.next() {
                            None => {
                                return Err(error("contains an unterminated quoted string"));
                            }
                            Some(character) if character == quote => break,
                            Some('\\') if quote == '\'' => {
                                if characters.next_if_eq(&'\'').is_some() {
                                    argument.push(b'\'');
                                } else {
                                    argument.push(b'\\');
                                }
                            }
                            Some('\\') => {
                                let hex = |character: Option<&char>| {
                                    character.and_then(|character| character.to_digit(16))
                                };
                                let mut lookahead = characters.clone();
                                if lookahead.next() == Some('x')
                                    && let Some(high) = hex(lookahead.peek())
                                    && let Some(low) = hex(lookahead.nth(1).as_ref())
                                {
                                    characters = lookahead;
                                    argument.push(u8::try_from(high * 16 + low).unwrap_or(0));
                                    continue;
                                }
                                let escaped = match characters.next() {
                                    None => {
                                        return Err(error(
                                            "contains an unterminated quoted string",
                                        ));
                                    }
                                    Some('n') => '\n',
                                    Some('r') => '\r',
                                    Some('t') => '\t',
                                    Some('b') => '\x08',
                                    Some('a') => '\x07',
                                    Some(other) => other,
                                };
                                push(&mut argument, escaped);
                            }
                            Some(character) => push(&mut argument, character),
                        }
                    }
                    if characters.peek().is_some_and(|next| !is_space(*next)) {
                        return Err(error("has a closing quote that is not followed by a space"));
                    }
                    break;
                }
                Some(character) => push(&mut argument, character),
            }
        }
        arguments.push(String::from_utf8(argument).map_err(|_| {
            error("has a \\x escape that is not UTF-8 text, which the console cannot send")
        })?);
    }
    Ok(arguments)
}

/// [`split_redis_commands`] with each command name in upper case. Redis matches names
/// ASCII-case-insensitively, so only ASCII is folded: `fluſhall` stays an unknown command
/// instead of becoming `FLUSHALL`. Input the driver refuses to run yields no commands.
fn redis_command_lines(sql: &str) -> Vec<Vec<String>> {
    let mut commands = split_redis_commands(sql).unwrap_or_default();
    for tokens in &mut commands {
        if let Some(command) = tokens.first_mut() {
            command.make_ascii_uppercase();
        }
    }
    commands
}

fn redis_command_name(tokens: &[String]) -> &str {
    tokens.first().map_or("", String::as_str)
}

/// True when the `EX`/`PX`/`EXAT`/`PXAT`-style expiry `value` removes the key at once:
/// a relative timeout of at most a second, or an absolute time that has already passed.
fn redis_expiry_is_immediate(unit: &str, value: Option<&String>) -> bool {
    let Some(value) = value.and_then(|value| value.parse::<i64>().ok()) else {
        return false;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let seconds = i64::try_from(now.as_secs()).unwrap_or(i64::MAX);
    let milliseconds = i64::try_from(now.as_millis()).unwrap_or(i64::MAX);
    match unit {
        "EX" => value <= 1,
        "PX" => value <= 1000,
        "EXAT" => value <= seconds.saturating_add(1),
        "PXAT" => value <= milliseconds.saturating_add(1000),
        _ => false,
    }
}

fn redis_command_is_destructive(tokens: &[String]) -> bool {
    let command = redis_command_name(tokens);
    if REDIS_DESTRUCTIVE_COMMANDS.contains(&command) {
        return true;
    }
    let argument = |index: usize| tokens.get(index).map(|token| token.to_ascii_uppercase());
    let has_option = |option: &str| {
        tokens
            .iter()
            .skip(1)
            .any(|token| token.eq_ignore_ascii_case(option))
    };
    match command {
        "FUNCTION" => matches!(argument(1).as_deref(), Some("FLUSH" | "DELETE")),
        "SCRIPT" => argument(1).as_deref() == Some("FLUSH"),
        "CLUSTER" => matches!(argument(1).as_deref(), Some("RESET" | "FLUSHSLOTS")),
        "ACL" => argument(1).as_deref() == Some("DELUSER"),
        // A replica discards its own dataset to load the primary's.
        "REPLICAOF" | "SLAVEOF" => argument(1).as_deref() != Some("NO"),
        "COPY" => has_option("REPLACE"),
        // Drops the group, or a consumer, with its pending entries.
        "XGROUP" => matches!(argument(1).as_deref(), Some("DESTROY" | "DELCONSUMER")),
        "FT.DROPINDEX" => has_option("DD"),
        // Whatever the timeout, the existing key is deleted when it runs out.
        "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" => true,
        "GETEX" => has_option("EX") || has_option("PX") || has_option("EXAT") || has_option("PXAT"),
        "SETEX" => redis_expiry_is_immediate("EX", tokens.get(2)),
        "PSETEX" => redis_expiry_is_immediate("PX", tokens.get(2)),
        // `SET k v PX 1` replaces the value and then deletes the key.
        "SET" => tokens.iter().enumerate().skip(3).any(|(index, option)| {
            redis_expiry_is_immediate(&option.to_ascii_uppercase(), tokens.get(index + 1))
        }),
        _ => false,
    }
}

/// Allowlist on the command of every line. `KEYS` blocks the server (use `SCAN`);
/// `SORT` can `STORE`; scripts and `OBJECT`/`CONFIG`/`DEBUG` are never reads.
fn redis_is_read_only(sql: &str) -> bool {
    let commands = redis_command_lines(sql);
    !commands.is_empty()
        && commands.iter().all(|tokens| {
            let command = redis_command_name(tokens);
            let subcommand = tokens.get(1).map(|word| word.to_ascii_uppercase());
            REDIS_READ_COMMANDS.contains(&command)
                || (command == "MEMORY" && subcommand.as_deref() == Some("USAGE"))
                || (command == "OBJECT"
                    && matches!(
                        subcommand.as_deref(),
                        Some("ENCODING" | "FREQ" | "IDLETIME" | "REFCOUNT")
                    ))
        })
}

/// Catalog groups whose commands only read or write keys. Server, cluster, scripting,
/// connection and search commands are not routine writes.
const REDIS_ROUTINE_GROUPS: &[&str] = &[
    "string",
    "list",
    "set",
    "sorted-set",
    "hash",
    "stream",
    "geo",
    "hyperloglog",
    "bitmap",
    "generic",
    "pubsub",
    "transactions",
];

fn redis_is_routine_write(sql: &str) -> bool {
    let commands = redis_command_lines(sql);
    let catalog = crate::redis_command_catalog::builtin_commands();
    !commands.is_empty()
        && commands.iter().all(|tokens| {
            let command = redis_command_name(tokens);
            // `PUBLISH` reaches whatever programs subscribe, like Postgres' `NOTIFY`.
            !matches!(command, "PUBLISH" | "SPUBLISH")
                && (command.starts_with("JSON.")
                    || matches!(command, "EVAL_RO" | "EVALSHA_RO" | "FCALL_RO")
                    || catalog
                        .get(command)
                        .is_some_and(|spec| REDIS_ROUTINE_GROUPS.contains(&spec.group.as_str())))
        })
}

fn redis_destructive_warning(sql: &str) -> Option<DestructiveOperationWarning> {
    let commands = redis_command_lines(sql);
    let destructive = commands
        .iter()
        .find(|tokens| redis_command_is_destructive(tokens));
    let Some(destructive) = destructive else {
        return commands
            .iter()
            .any(|tokens| redis_command_name(tokens) == "KEYS")
            .then(|| DestructiveOperationWarning {
                operation_type: DestructiveOperationType::BlockingScan,
                reason: "KEYS scans every key and blocks the server while it runs. Use SCAN."
                    .to_string(),
                affected_object: "KEYS".to_string(),
                sql: sql.to_string(),
            });
    };
    let command = redis_command_name(destructive).to_string();
    Some(DestructiveOperationWarning {
        operation_type: DestructiveOperationType::Drop,
        reason: format!("{command} permanently changes or removes data"),
        affected_object: command,
        sql: sql.to_string(),
    })
}

fn sql_parser_dialect(family: DialectFamily) -> Box<dyn Dialect> {
    match family {
        DialectFamily::MySql => Box::new(MySqlDialect {}),
        DialectFamily::Postgres => Box::new(PostgreSqlDialect {}),
        DialectFamily::Sqlite => Box::new(SQLiteDialect {}),
        DialectFamily::ClickHouse => Box::new(ClickHouseDialect {}),
        DialectFamily::DuckDb => Box::new(DuckDbDialect {}),
        DialectFamily::MsSql => Box::new(MsSqlDialect {}),
        _ => Box::new(GenericDialect {}),
    }
}

/// A filtered write is not destructive to type, but under `EXPLAIN ANALYZE` it is a surprise.
fn analyzed_write_warning(statement: &Statement, sql: &str) -> Option<DestructiveOperationWarning> {
    let (operation_type, affected_object) = match statement {
        Statement::Delete(delete) if !matches_every_row(&delete.selection) => {
            let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &delete.from;
            let table = from.first().map(|table| table.relation.to_string());
            (DestructiveOperationType::Delete, table)
        }
        Statement::Update {
            table, selection, ..
        } if !matches_every_row(selection) => (
            DestructiveOperationType::Update,
            Some(table.relation.to_string()),
        ),
        _ => return None,
    };
    Some(DestructiveOperationWarning {
        operation_type,
        affected_object: affected_object.unwrap_or_else(|| "unknown".to_string()),
        reason: "EXPLAIN ANALYZE runs the statement, so these rows really change.".to_string(),
        sql: sql.to_string(),
    })
}

/// Parses with the connection's own dialect. Text that still does not parse gets a conservative
/// keyword check so a destructive statement is never waved through just because it is unparseable.
fn destructive_sql_warning(
    sql: &str,
    dialect: &dyn Dialect,
) -> Option<DestructiveOperationWarning> {
    // MySQL runs the content of `/*! ... */` and MariaDB that of `/*M! ... */`, which the
    // parser sees as comments.
    if sql.contains("/*!") || sql.contains("/*M!") {
        let unwrapped = unwrap_conditional_comments(&sql.replace("/*M!", "/*!"));
        return destructive_sql_warning(&unwrapped, dialect).map(|mut warning| {
            warning.sql = sql.to_string();
            warning
        });
    }
    let Ok(statements) = parse_for_classification(dialect, sql) else {
        return destructive_keyword_warning(sql);
    };

    for mut statement in statements {
        // `EXPLAIN ANALYZE` runs what it wraps, so that is what gets judged and named.
        let mut analyzed = false;
        while let Statement::Explain {
            analyze,
            options,
            statement: explained,
            ..
        } = &statement
            && (*analyze
                || options
                    .iter()
                    .flatten()
                    .any(|option| option.name.value.eq_ignore_ascii_case("analyze")))
        {
            statement = *explained.clone();
            analyzed = true;
        }
        // `WITH ... UPDATE` parses as a query wrapping the update.
        let statement = match &statement {
            Statement::Query(query) => match query.body.as_ref() {
                SetExpr::Update(update) => update.clone(),
                _ => statement,
            },
            _ => statement,
        };
        if analyzed && let Some(warning) = analyzed_write_warning(&statement, sql) {
            return Some(warning);
        }
        match statement {
            Statement::Delete(delete) => {
                if matches_every_row(&delete.selection) {
                    // `tables` is only filled for MySQL's multi-table `DELETE t FROM ...`.
                    let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) =
                        &delete.from;
                    let table_name = delete
                        .tables
                        .first()
                        .map(|table| table.to_string())
                        .or_else(|| from.first().map(|table| table.relation.to_string()))
                        .unwrap_or_else(|| "unknown".to_string());

                    return Some(DestructiveOperationWarning {
                        operation_type: DestructiveOperationType::DeleteWithoutWhere,
                        affected_object: table_name.clone(),
                        reason: format!(
                            "This DELETE statement will remove ALL rows from table '{}'",
                            table_name
                        ),
                        sql: sql.to_string(),
                    });
                }
            }
            Statement::Update {
                table, selection, ..
            } => {
                if matches_every_row(&selection) {
                    let table_name = table.relation.to_string();

                    return Some(DestructiveOperationWarning {
                        operation_type: DestructiveOperationType::UpdateWithoutWhere,
                        affected_object: table_name.clone(),
                        reason: format!(
                            "This UPDATE statement will modify ALL rows in table '{}'",
                            table_name
                        ),
                        sql: sql.to_string(),
                    });
                }
            }
            Statement::Drop {
                object_type, names, ..
            } => {
                let object_names = names
                    .iter()
                    .map(|n| n.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");

                return Some(DestructiveOperationWarning {
                    operation_type: DestructiveOperationType::Drop,
                    affected_object: object_names.clone(),
                    reason: format!(
                        "This DROP statement will permanently delete {} '{}'",
                        object_type, object_names
                    ),
                    sql: sql.to_string(),
                });
            }
            Statement::Insert(insert)
                if insert.replace_into
                    || insert.overwrite
                    || insert.or == Some(SqliteOnConflict::Replace) =>
            {
                let table_name = insert.table_name.to_string();
                return Some(DestructiveOperationWarning {
                    operation_type: DestructiveOperationType::Drop,
                    affected_object: table_name.clone(),
                    reason: format!(
                        "This statement deletes the rows of '{table_name}' that the new rows \
                         replace, along with anything that cascades from them"
                    ),
                    sql: sql.to_string(),
                });
            }
            Statement::CreateTable(create) if create.or_replace => {
                let table_name = create.name.to_string();
                return Some(DestructiveOperationWarning {
                    operation_type: DestructiveOperationType::Drop,
                    affected_object: table_name.clone(),
                    reason: format!(
                        "CREATE OR REPLACE TABLE drops '{table_name}' and every row in it first"
                    ),
                    sql: sql.to_string(),
                });
            }
            Statement::Merge {
                table, on, clauses, ..
            } if !expression_is_selective(&on)
                && clauses
                    .iter()
                    .any(|clause| matches!(clause.action, MergeAction::Update { .. })) =>
            {
                let table_name = table.to_string();
                return Some(DestructiveOperationWarning {
                    operation_type: DestructiveOperationType::UpdateWithoutWhere,
                    affected_object: table_name.clone(),
                    reason: format!(
                        "This MERGE matches every row of '{table_name}' and updates them all"
                    ),
                    sql: sql.to_string(),
                });
            }
            Statement::Truncate { table_names, .. } => {
                let table_names_str = table_names
                    .iter()
                    .map(|n| n.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");

                return Some(DestructiveOperationWarning {
                    operation_type: DestructiveOperationType::Truncate,
                    affected_object: table_names_str.clone(),
                    reason: format!(
                        "This TRUNCATE statement will remove ALL rows from table(s) '{}'",
                        table_names_str
                    ),
                    sql: sql.to_string(),
                });
            }
            other => {
                // Data-modifying CTEs, `EXPLAIN ANALYZE DELETE`, `MERGE ... DELETE`, `DO` blocks and
                // `ALTER TABLE ... DROP` hide the keyword inside a statement the arms above skip.
                // Definitions that merely mention the word (`ON DELETE CASCADE`, `GRANT DELETE`,
                // `AFTER DELETE`) remove nothing.
                let word = match &other {
                    Statement::AlterTable { operations, .. } => operations
                        .iter()
                        .any(|operation| format!("{operation:?}").starts_with("Drop"))
                        .then(|| "DROP".to_string()),
                    Statement::CreateTable(_)
                    | Statement::CreateView { .. }
                    | Statement::CreateIndex(_)
                    | Statement::CreateTrigger { .. }
                    | Statement::CreatePolicy { .. }
                    | Statement::Grant { .. }
                    | Statement::Revoke { .. }
                    | Statement::Insert(_) => None,
                    _ if !statement_is_read_only(&other) => destructive_word(&other.to_string()),
                    _ => None,
                };
                if let Some(word) = word {
                    return Some(DestructiveOperationWarning {
                        operation_type: DestructiveOperationType::Drop,
                        affected_object: word.clone(),
                        reason: format!("This statement contains {word} and may remove data"),
                        sql: sql.to_string(),
                    });
                }
            }
        }
    }

    None
}

/// No filter, or one that cannot tell rows apart.
fn matches_every_row(selection: &Option<Expr>) -> bool {
    !selection.as_ref().is_some_and(expression_is_selective)
}

/// Whether a filter can tell rows apart. A comparison does when one side reads a column and
/// the other does not read the same one (`id = 5`, `a = b`, `created_at < now()`); `1 IN (1)`,
/// `id = id`, `(SELECT 1) = 1`, `CURRENT_DATE = CURRENT_DATE` do not. An `AND` needs one such
/// conjunct, an `OR` needs every branch to be. A filter of constants counts as matching every
/// row, a constant false one too: it touches nothing, so asking first costs nothing.
///
/// Negated predicates (`NOT x`, `<>`, `NOT IN`, `NOT BETWEEN`, `NOT LIKE`, `IS DISTINCT FROM`,
/// `IS NOT NULL`) hold for nearly every row, so on their own they do not count. The exception
/// is a column compared with a constant that is not NULL by `<>` or `NOT IN`
/// (`status <> 'done'`), and a bare `NOT flag`. An `OR` that joins a positive and a negative
/// predicate on one column (`id IS NULL OR id IS DISTINCT FROM NULL`) covers every row.
fn expression_is_selective(expression: &Expr) -> bool {
    let reads = |expression: &Expr| {
        let mut columns = ColumnReads::default();
        columns.collect(expression);
        columns
    };
    // One side reads a column and the other does not read the same one.
    let compares = |left: &Expr, right: &Expr| {
        let (left, right) = (reads(left), reads(right));
        (!left.columns.is_empty() || !right.columns.is_empty()) && !left.overlaps(&right)
    };
    let is_constant = |expression: &Expr| {
        matches!(expression, Expr::Value(value) if *value != sqlparser::ast::Value::Null)
            || matches!(expression, Expr::TypedString { .. })
    };
    let is_column = |expression: &Expr| {
        let mut inner = expression;
        while let Expr::Nested(nested) = inner {
            inner = nested;
        }
        matches!(inner, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
    };
    match expression {
        Expr::Nested(inner) => expression_is_selective(inner),
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Not,
            expr,
        } => is_column(expr),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Or,
            right,
        } => {
            let mut leaves = Vec::new();
            polarity_leaves(expression, &mut leaves);
            let mixed = leaves
                .iter()
                .any(|(column, negated)| leaves.contains(&(column.clone(), !negated)));
            !mixed && expression_is_selective(left) && expression_is_selective(right)
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => expression_is_selective(left) || expression_is_selective(right),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::NotEq,
            right,
        } => compares(left, right) && (is_constant(left) || is_constant(right)),
        Expr::BinaryOp { left, right, .. } => compares(left, right),
        Expr::AnyOp {
            left,
            compare_op,
            right,
            ..
        }
        | Expr::AllOp {
            left,
            compare_op,
            right,
        } => *compare_op != BinaryOperator::NotEq && compares(left, right),
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            list.iter().all(|item| compares(expr, item))
                && (!negated || list.iter().all(is_constant))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => !negated && compares(expr, low) && compares(expr, high),
        Expr::Like {
            expr,
            pattern,
            negated,
            ..
        }
        | Expr::ILike {
            expr,
            pattern,
            negated,
            ..
        } => {
            !negated
                && !matches!(pattern.as_ref(), Expr::Value(sqlparser::ast::Value::SingleQuotedString(text))
                    if text.chars().all(|character| character == '%'))
                && compares(expr, pattern)
        }
        // `x IS NOT NULL` holds for nearly every row; `x IS NULL` picks some.
        Expr::IsNull(inner) => !reads(inner).columns.is_empty(),
        Expr::IsNotNull(_) | Expr::IsDistinctFrom(..) => false,
        Expr::IsNotDistinctFrom(left, right) => compares(left, right),
        Expr::IsTrue(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotFalse(inner) => expression_is_selective(inner),
        Expr::InSubquery { expr, negated, .. } => !negated && !reads(expr).columns.is_empty(),
        // Correlated: the subquery names a table other than its own, and its own filter has
        // to tell rows apart.
        Expr::Exists {
            subquery,
            negated: false,
        } => match subquery.body.as_ref() {
            SetExpr::Select(select) => select.selection.as_ref().is_some_and(|selection| {
                expression_is_selective(selection) && refers_outside(selection, &select.from)
            }),
            _ => false,
        },
        Expr::Exists { .. } | Expr::Value(_) | Expr::TypedString { .. } => false,
        other => !reads(other).columns.is_empty(),
    }
}

/// Every column of an `OR`'s predicates with whether the predicate is negated.
fn polarity_leaves(expression: &Expr, leaves: &mut Vec<(String, bool)>) {
    match expression {
        Expr::Nested(inner) => polarity_leaves(inner, leaves),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Or | BinaryOperator::And,
            right,
        } => {
            polarity_leaves(left, leaves);
            polarity_leaves(right, leaves);
        }
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Not,
            expr,
        } => {
            let mut inner = Vec::new();
            polarity_leaves(expr, &mut inner);
            leaves.extend(
                inner
                    .into_iter()
                    .map(|(column, negated)| (column, !negated)),
            );
        }
        other => {
            let negated = matches!(
                other,
                Expr::BinaryOp {
                    op: BinaryOperator::NotEq,
                    ..
                } | Expr::InList { negated: true, .. }
                    | Expr::Between { negated: true, .. }
                    | Expr::Like { negated: true, .. }
                    | Expr::ILike { negated: true, .. }
                    | Expr::InSubquery { negated: true, .. }
                    | Expr::IsNotNull(_)
                    | Expr::IsDistinctFrom(..)
            );
            let mut columns = ColumnReads::default();
            columns.collect(other);
            for column in columns.columns {
                if let Some(name) = column.last() {
                    leaves.push((name.clone(), negated));
                }
            }
        }
    }
}

/// Whether `selection` reads a column qualified by something the subquery's own `FROM` does
/// not name, which is how a correlated subquery reaches the outer row.
fn refers_outside(selection: &Expr, from: &[sqlparser::ast::TableWithJoins]) -> bool {
    use sqlparser::ast::TableFactor;
    let own: Vec<String> = from
        .iter()
        .flat_map(|table| {
            std::iter::once(&table.relation).chain(table.joins.iter().map(|join| &join.relation))
        })
        .flat_map(|factor| match factor {
            TableFactor::Table { name, alias, .. } => alias
                .as_ref()
                .map(|alias| alias.name.value.to_lowercase())
                .into_iter()
                .chain(name.0.last().map(|part| part.value.to_lowercase()))
                .collect::<Vec<_>>(),
            TableFactor::Derived {
                alias: Some(alias), ..
            } => {
                vec![alias.name.value.to_lowercase()]
            }
            _ => Vec::new(),
        })
        .collect();
    let mut columns = ColumnReads::default();
    columns.collect(selection);
    columns
        .columns
        .iter()
        .any(|column| column.len() > 1 && !own.contains(&column[0]))
}

/// The columns an expression reads, each as its lowercase name parts. `opaque` is set where
/// the expression has a shape this does not look into, which counts as reading some column.
#[derive(Default)]
struct ColumnReads {
    columns: Vec<Vec<String>>,
    opaque: bool,
}

impl ColumnReads {
    /// `t.id` and `id` may be the same column; `t.id` and `u.id` are not.
    fn overlaps(&self, other: &Self) -> bool {
        self.columns.iter().any(|column| {
            other.columns.iter().any(|candidate| {
                column.last() == candidate.last()
                    && (column.len() == 1
                        || candidate.len() == 1
                        || column.len() == candidate.len() && column == candidate)
            })
        })
    }

    fn collect(&mut self, expression: &Expr) {
        match expression {
            Expr::Identifier(ident) => self.columns.push(vec![ident.value.to_lowercase()]),
            Expr::CompoundIdentifier(parts) => self
                .columns
                .push(parts.iter().map(|part| part.value.to_lowercase()).collect()),
            Expr::Value(_) | Expr::TypedString { .. } => {}
            Expr::Nested(inner)
            | Expr::UnaryOp { expr: inner, .. }
            | Expr::Cast { expr: inner, .. }
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner) => self.collect(inner),
            Expr::BinaryOp { left, right, .. } => {
                self.collect(left);
                self.collect(right);
            }
            Expr::Interval(interval) => self.collect(&interval.value),
            Expr::Function(function) => {
                if let sqlparser::ast::FunctionArguments::List(list) = &function.args {
                    for argument in &list.args {
                        match argument {
                            sqlparser::ast::FunctionArg::Named {
                                arg: sqlparser::ast::FunctionArgExpr::Expr(inner),
                                ..
                            }
                            | sqlparser::ast::FunctionArg::Unnamed(
                                sqlparser::ast::FunctionArgExpr::Expr(inner),
                            ) => self.collect(inner),
                            _ => self.opaque = true,
                        }
                    }
                } else {
                    self.opaque = true;
                }
            }
            _ => self.opaque = true,
        }
    }
}

fn unwrap_conditional_comments(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(start) = rest.find("/*!") {
        out.push_str(&rest[..start]);
        rest = rest[start + 3..].trim_start_matches(|c: char| c.is_ascii_digit());
        match rest.find("*/") {
            Some(end) => {
                out.push(' ');
                out.push_str(&rest[..end]);
                out.push(' ');
                rest = &rest[end + 2..];
            }
            None => break,
        }
    }
    out.push_str(rest);
    out
}

/// First DELETE, DROP or TRUNCATE word outside single-quoted strings.
fn destructive_word(text: &str) -> Option<String> {
    let mut unquoted = String::with_capacity(text.len());
    let mut in_quote = false;
    for character in text.chars() {
        if character == '\'' {
            in_quote = !in_quote;
            unquoted.push(' ');
        } else if !in_quote {
            unquoted.push(character);
        }
    }
    unquoted
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .map(str::to_ascii_uppercase)
        .find(|word| matches!(word.as_str(), "DELETE" | "DROP" | "TRUNCATE"))
}

fn destructive_keyword_warning(sql: &str) -> Option<DestructiveOperationWarning> {
    for statement in strip_leading_comments(sql).split(';') {
        let statement = strip_leading_comments(statement.trim());
        let words: Vec<String> = statement
            .split_whitespace()
            .map(str::to_ascii_uppercase)
            .collect();
        let Some(first) = words.first().cloned() else {
            continue;
        };
        let has_where = words.iter().any(|word| word == "WHERE");
        // `REPLACE INTO`, SQLite's `INSERT OR REPLACE` / `UPDATE OR REPLACE`, and
        // `LOAD DATA ... REPLACE INTO TABLE` delete the rows the new ones collide with.
        let replaces = match first.as_str() {
            "REPLACE" => true,
            "INSERT" | "UPDATE" => {
                words.get(1).map(String::as_str) == Some("OR")
                    && words.get(2).map(String::as_str) == Some("REPLACE")
            }
            "LOAD" => words.iter().any(|word| word == "REPLACE"),
            _ => false,
        };
        let operation_type = match first.as_str() {
            _ if replaces => DestructiveOperationType::Drop,
            "DROP" => DestructiveOperationType::Drop,
            "TRUNCATE" => DestructiveOperationType::Truncate,
            "DELETE" if !has_where => DestructiveOperationType::DeleteWithoutWhere,
            "UPDATE" if !has_where => DestructiveOperationType::UpdateWithoutWhere,
            "SELECT" | "SHOW" | "DESCRIBE" | "DESC" | "DELETE" | "UPDATE" => continue,
            _ if destructive_word(statement).is_some() => DestructiveOperationType::Drop,
            _ => continue,
        };
        return Some(DestructiveOperationWarning {
            operation_type,
            affected_object: first.clone(),
            reason: format!("This {first} statement could not be parsed and looks destructive"),
            sql: sql.to_string(),
        });
    }
    None
}

const MONGO_READ_COMMANDS: &[&str] = &[
    "find",
    "count",
    "countDocuments",
    "estimatedDocumentCount",
    "distinct",
    "aggregate",
    "listCollections",
    "listIndexes",
    "collStats",
    "dbStats",
];

/// Keys that run server-side JavaScript or write from inside a pipeline.
const MONGO_FORBIDDEN_KEYS: &[&str] = &["$function", "$where", "$accumulator", "$out", "$merge"];

/// The first key of a JSON command document decides which command the server runs.
fn mongo_first_key(text: &str) -> Option<String> {
    let rest = text.trim_start().strip_prefix('{')?.trim_start();
    let mut deserializer = serde_json::Deserializer::from_str(rest).into_iter::<String>();
    deserializer.next()?.ok()
}

fn mongo_contains_key(value: &serde_json::Value, keys: &[&str]) -> bool {
    match value {
        serde_json::Value::Object(map) => map
            .iter()
            .any(|(key, inner)| keys.contains(&key.as_str()) || mongo_contains_key(inner, keys)),
        serde_json::Value::Array(items) => items.iter().any(|item| mongo_contains_key(item, keys)),
        _ => false,
    }
}

/// Splits a shell call `db[.getSiblingDB("x")].<collection>.<method>(` into the method name,
/// the only part of the shell syntax the driver accepts beyond `find` and `aggregate`.
fn mongo_shell_method(text: &str) -> Option<&str> {
    let mut rest = text.strip_prefix("db")?;
    let quoted_argument = |after: &str| -> Option<usize> {
        let end = after.find(')')?;
        let argument = after[..end].trim();
        let inner = argument.strip_prefix('"')?.strip_suffix('"')?;
        (!inner.contains(['"', '\\'])).then_some(end + 1)
    };
    if let Some(after) = rest.strip_prefix(".getSiblingDB(") {
        rest = after[quoted_argument(after)?..].strip_prefix('.')?;
    } else {
        rest = rest.strip_prefix('.')?;
    }
    if let Some(after) = rest.strip_prefix("getCollection(") {
        rest = after[quoted_argument(after)?..].strip_prefix('.')?;
    } else {
        rest = rest.split_once('.')?.1;
    }
    let end = rest.find('(')?;
    Some(&rest[..end])
}

fn mongo_is_read_only(sql: &str) -> bool {
    let text = sql.trim().trim_end_matches(';').trim();
    // `$where` decodes to a key the text scan below would not see.
    if text.contains("\\u") {
        return false;
    }
    // The driver keeps the last of two equal keys, so a parsed document can hide a
    // `{"$where":..,"$where":1}` pair; the text scan sees both.
    if MONGO_FORBIDDEN_KEYS.iter().any(|key| text.contains(key)) {
        return false;
    }
    if text.starts_with("db") {
        return matches!(mongo_shell_method(text), Some("find" | "aggregate"));
    }
    let Some(command) = mongo_first_key(text) else {
        return false;
    };
    MONGO_READ_COMMANDS.contains(&command.as_str())
        && serde_json::from_str::<serde_json::Value>(text)
            .is_ok_and(|document| !mongo_contains_key(&document, MONGO_FORBIDDEN_KEYS))
}

const MONGO_ROUTINE_WRITE_COMMANDS: &[&str] = &[
    "insert",
    "update",
    "delete",
    "findAndModify",
    "create",
    "createIndexes",
];

fn mongo_is_routine_write(sql: &str) -> bool {
    let text = sql.trim().trim_end_matches(';').trim();
    if text.contains("\\u") || MONGO_FORBIDDEN_KEYS.iter().any(|key| text.contains(key)) {
        return false;
    }
    let Some(command) = mongo_first_key(text) else {
        return false;
    };
    // `system.users`, `system.roles`, `system.js`, ... hold users, privileges and code.
    let targets_system_collection = serde_json::from_str::<serde_json::Value>(text)
        .ok()
        .and_then(|document| document.get(&command)?.as_str().map(str::to_string))
        .is_some_and(|collection| collection.starts_with("system."));
    !targets_system_collection
        && (MONGO_ROUTINE_WRITE_COMMANDS.contains(&command.as_str())
            || MONGO_READ_COMMANDS.contains(&command.as_str()))
}

/// An empty filter, or one every document passes: `{"$expr": true}`, `{"_id": {"$exists":
/// true}}`, an `$or` with such a member, an `$and` of only such members. A filter that is
/// not a document makes the server refuse the command, and is counted too.
fn mongo_filter_matches_everything(filter: &serde_json::Value) -> bool {
    let Some(filter) = filter.as_object() else {
        return true;
    };
    let members = |value: &serde_json::Value| value.as_array().cloned().unwrap_or_default();
    filter.iter().all(|(key, value)| match key.as_str() {
        "$expr" => {
            value.as_bool() == Some(true) || value.as_f64().is_some_and(|number| number != 0.0)
        }
        "$or" => members(value).iter().any(mongo_filter_matches_everything),
        "$and" => members(value).iter().all(mongo_filter_matches_everything),
        "_id" => *value == serde_json::json!({ "$exists": true }),
        _ => false,
    })
}

fn mongo_destructive_warning(sql: &str) -> Option<DestructiveOperationWarning> {
    let text = sql.trim().trim_end_matches(';').trim();
    let warning = |operation_type, object: String, reason: &str| {
        Some(DestructiveOperationWarning {
            operation_type,
            affected_object: object,
            reason: reason.to_string(),
            sql: sql.to_string(),
        })
    };
    let writes_from_pipeline = ["$out", "$merge"].iter().any(|key| text.contains(key));
    if text.starts_with("db") {
        let method = mongo_shell_method(text)?;
        return match method {
            "drop" | "dropDatabase" => warning(
                DestructiveOperationType::Drop,
                method.to_string(),
                "This command permanently deletes data",
            ),
            "deleteMany" | "remove" if text.contains("({})") || text.contains("({ })") => warning(
                DestructiveOperationType::DeleteWithoutWhere,
                method.to_string(),
                "This command deletes every document in the collection",
            ),
            "aggregate" if writes_from_pipeline => warning(
                DestructiveOperationType::Drop,
                method.to_string(),
                "This pipeline writes its results into a collection",
            ),
            _ => None,
        };
    }
    let command = mongo_first_key(text)?;
    let document = serde_json::from_str::<serde_json::Value>(text).ok()?;
    let target = document
        .get(command.as_str())
        .and_then(|value| value.as_str())
        .unwrap_or("database")
        .to_string();
    match command.as_str() {
        "drop"
        | "dropDatabase"
        | "dropIndexes"
        | "dropAllUsersFromDatabase"
        | "dropAllRolesFromDatabase"
        | "dropUser"
        | "dropRole" => warning(
            DestructiveOperationType::Drop,
            target,
            "This command permanently deletes data",
        ),
        "renameCollection"
            if document.get("dropTarget") == Some(&serde_json::Value::Bool(true)) =>
        {
            warning(
                DestructiveOperationType::Drop,
                target,
                "This rename overwrites an existing collection",
            )
        }
        "findAndModify"
            if document.get("remove") == Some(&serde_json::Value::Bool(true))
                && document
                    .get("query")
                    .is_none_or(mongo_filter_matches_everything) =>
        {
            warning(
                DestructiveOperationType::DeleteWithoutWhere,
                target,
                "This command removes a document without a filter",
            )
        }
        "update" => {
            let updates = document.get("updates")?.as_array()?;
            let matches_everything = updates.iter().any(|entry| {
                entry.get("multi") == Some(&serde_json::Value::Bool(true))
                    && entry.get("q").is_none_or(mongo_filter_matches_everything)
            });
            matches_everything.then(|| DestructiveOperationWarning {
                operation_type: DestructiveOperationType::UpdateWithoutWhere,
                affected_object: target,
                reason: "This update has an empty filter and modifies every document".to_string(),
                sql: sql.to_string(),
            })
        }
        "delete" => {
            let deletes = document.get("deletes")?.as_array()?;
            let matches_everything = deletes
                .iter()
                .any(|entry| entry.get("q").is_none_or(mongo_filter_matches_everything));
            matches_everything.then(|| DestructiveOperationWarning {
                operation_type: DestructiveOperationType::DeleteWithoutWhere,
                affected_object: target,
                reason: "This delete has an empty filter and removes every document".to_string(),
                sql: sql.to_string(),
            })
        }
        "aggregate" if mongo_contains_key(&document, &["$out", "$merge"]) => warning(
            DestructiveOperationType::Drop,
            target,
            "This pipeline writes its results into a collection",
        ),
        _ => None,
    }
}

/// `UPDATE`, `DROP TABLE`, `CREATE INDEX`, ...: the first keyword, plus the object kind
/// for the statements that name one.
fn statement_kind(statement: &str) -> String {
    const MODIFIERS: &[&str] = &[
        "OR",
        "REPLACE",
        "UNIQUE",
        "TEMP",
        "TEMPORARY",
        "MATERIALIZED",
        "GLOBAL",
        "LOCAL",
    ];
    let mut words = statement
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty());
    let Some(first) = words.next().map(str::to_ascii_uppercase) else {
        return String::new();
    };
    if !matches!(first.as_str(), "DROP" | "ALTER" | "CREATE") {
        return first;
    }
    let object = words.find(|word| !MODIFIERS.contains(&word.to_ascii_uppercase().as_str()));
    match object {
        Some(object) => format!("{first} {}", object.to_ascii_uppercase()),
        None => first,
    }
}

fn statement_modifies_schema(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::CreateTable { .. }
            | Statement::CreateView { .. }
            | Statement::CreateIndex { .. }
            | Statement::CreateFunction { .. }
            | Statement::CreateProcedure { .. }
            | Statement::CreateTrigger { .. }
            | Statement::AlterTable { .. }
            | Statement::AlterView { .. }
            | Statement::AlterIndex { .. }
            | Statement::Drop { .. }
            | Statement::DropFunction { .. }
            | Statement::Truncate { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every agent call and every editor keystroke runs these on the whole script.
    #[test]
    fn large_scripts_are_classified_in_linear_time() {
        let line = "INSERT INTO t (a, b) VALUES ('x -- y', 'it''s'); -- note\n";
        let script = line.repeat(2_000_000 / line.len());
        let started = std::time::Instant::now();
        assert!(!has_double_dash_operator(&script));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn redis_arguments_are_split_like_redis_cli() {
        let split = |input: &str| split_redis_commands(input).map_err(|error| error.to_string());
        let ok = |input: &str| split(input).unwrap_or_default();
        assert_eq!(ok(r#"SET k "a\x41\n\q\"""#), [["SET", "k", "aA\nq\""]]);
        assert_eq!(ok(r"SET k 'it\'s \n'"), [["SET", "k", "it's \\n"]]);
        assert_eq!(
            ok(r#"SET k a"b c"d"#).len(),
            0,
            "closing quote must end the argument"
        );
        assert_eq!(ok(r#"SET a"b c""#), [["SET", "ab c"]]);
        assert_eq!(
            ok("SET k a#b # note\n# whole line\nGET k"),
            [vec!["SET", "k", "a#b"], vec!["GET", "k"]]
        );
        assert_eq!(ok("SET\u{a0}k v"), [["SET\u{a0}k", "v"]]);
        assert_eq!(ok(r#"SET k "\xe2\x82\xac""#), [["SET", "k", "\u{20ac}"]]);
        assert!(split(r#"SET k "\xff""#).is_err_and(|error| error.contains("UTF-8")));
        assert!(split(r#""SET""k" v"#).is_err());
        assert!(split("SET k \"open").is_err());
        assert!(split("SET k 'a\nb'").is_err());
    }

    #[test]
    fn redis_quoted_commands_are_analysed_unquoted() {
        for sql in [
            "\"FLUSHALL\"",
            "'flushall'",
            "\"DEL\" k",
            "\"EVAL\" \"return 1\" 0",
            "SWAPDB 0 1",
            "FUNCTION FLUSH",
            "EXPIRE k 0",
            "PEXPIRE k 1",
            "GETDEL k",
            "LTRIM l 1 0",
            "XTRIM s MAXLEN 0",
        ] {
            assert!(redis_destructive_warning(sql).is_some(), "{sql}");
            assert!(!redis_is_read_only(sql), "{sql}");
        }
        for sql in [
            "EXPIRE k 600",
            "PEXPIRE k 500",
            "GETEX k EX 100",
            "SETEX k 1 v",
            "PSETEX k 900 v",
            "SET k v PX 500",
        ] {
            assert!(redis_destructive_warning(sql).is_some(), "{sql}");
        }
        for sql in [
            "SETEX k 60 v",
            "PSETEX k 5000 v",
            "SET k v EX 60",
            "GETEX k PERSIST",
        ] {
            assert!(redis_destructive_warning(sql).is_none(), "{sql}");
        }
        assert!(redis_is_read_only("\"GET\" k"));
        for sql in [
            "  \"FlUsHaLl\"",
            "\tFLUSHDB ASYNC",
            "SET a 1\nFLUSHALL",
            "MULTI\nSET a 1\nFLUSHDB\nEXEC",
            "SET k \"a\\nb\"\nFLUSHALL",
            "COPY a b REPLACE",
            "MIGRATE h 6379 k 0 1000",
            "RESTORE k 0 payload REPLACE",
            "SCRIPT FLUSH",
            "ACL DELUSER bob",
            "DEBUG RELOAD",
            "REPLICAOF h 6379",
            "EXPIREAT k 1000",
            "PEXPIREAT k 1000",
            "GETEX k PXAT 1",
        ] {
            assert!(redis_destructive_warning(sql).is_some(), "{sql}");
        }
        for sql in ["COPY a b", "REPLICAOF NO ONE", "SET k v"] {
            assert!(redis_destructive_warning(sql).is_none(), "{sql}");
        }
        // redis-cli reads a raw newline inside quotes as an unterminated argument.
        assert!(split_redis_commands("SET k \"a\nb\"\nFLUSHALL").is_err());
        assert!(!redis_is_routine_write("SET k \"a\nb\"\nFLUSHALL"));
        // Redis folds ASCII case only, so this is an unknown command, never FLUSHALL.
        assert_eq!(redis_command_lines("fluſhall")[0][0], "FLUſHALL");
        assert!(!redis_is_routine_write("fluſhall"));
        assert!(redis_command_lines("SET k \"unterminated").is_empty());
        assert_eq!(
            redis_destructive_warning("\"KEYS\" *").map(|warning| warning.operation_type),
            Some(DestructiveOperationType::BlockingScan)
        );
    }

    #[test]
    fn mongo_removals_and_blanket_updates_are_destructive() {
        for sql in [
            r#"{"update":"c","updates":[{"q":{},"u":{"$set":{"a":1}},"multi":true}]}"#,
            r#"{"findAndModify":"c","remove":true}"#,
            r#"{"dropIndexes":"c","index":"*"}"#,
            r#"{"renameCollection":"a.b","to":"a.c","dropTarget":true}"#,
            r#"{"dropAllUsersFromDatabase":1}"#,
            r#"{"delete":"c","deletes":[{"q":{"$expr":true},"limit":0}]}"#,
            r#"{"delete":"c","deletes":[{"q":{"$or":[{"a":1},{}]},"limit":0}]}"#,
            r#"{"update":"c","updates":[{"q":{"_id":{"$exists":true}},"u":{"$set":{"a":1}},"multi":true}]}"#,
        ] {
            assert!(mongo_destructive_warning(sql).is_some(), "{sql}");
        }
        assert!(
            mongo_destructive_warning(
                r#"{"update":"c","updates":[{"q":{"a":1},"u":{"$set":{"a":2}},"multi":true}]}"#
            )
            .is_none()
        );
        assert!(
            mongo_destructive_warning(
                r#"{"delete":"c","deletes":[{"q":{"$or":[{"a":1},{"b":2}]},"limit":0}]}"#
            )
            .is_none()
        );
    }

    #[test]
    fn the_count_before_approval_only_runs_filters_that_read() {
        let engine = QueryEngine::new();
        assert_eq!(
            engine.affected_rows_probe("DELETE FROM t WHERE id = 5", Some("postgresql")),
            Some("SELECT COUNT(*) FROM t WHERE id = 5".to_string())
        );
        for sql in [
            "DELETE FROM t WHERE pg_terminate_backend(1)",
            "UPDATE t SET a = 1 WHERE setval('s', 1) > 0",
            "DELETE FROM t WHERE id = (SELECT 1 FROM dblink('x', 'DELETE FROM u') AS d(a int))",
        ] {
            assert_eq!(
                engine.affected_rows_probe(sql, Some("postgresql")),
                None,
                "{sql}"
            );
        }
    }

    #[test]
    fn mssql_names_that_are_statement_keywords_are_not_routine_writes() {
        for sql in [
            "INSERT INTO a SELECT 1 DELETE FROM t",
            "SELECT 1 ROLLBACK",
            "UPDATE t SET a = 1 WHERE id = 1 SELECT 1 SHUTDOWN",
        ] {
            assert!(
                !is_routine_write(sql, Some("mssql"), RoutineScope::default()),
                "{sql}"
            );
        }
        assert!(is_routine_write(
            "UPDATE t SET a = 1 WHERE id = 1",
            Some("mssql"),
            RoutineScope::default()
        ));
    }

    #[test]
    fn a_parser_stop_at_end_is_not_a_read_or_a_routine_write() {
        let engine = QueryEngine::new();
        for sql in [
            "SELECT 1 x END CONVERSATION NEWID() WITH CLEANUP",
            "SELECT 1 x END ENABLE TRIGGER ALL ON t",
        ] {
            assert!(
                !engine.is_read_only_for_dialect(sql, Some("mssql")),
                "{sql}"
            );
        }
        assert!(!is_routine_write(
            "UPDATE t SET a=1 WHERE id=1 END CONVERSATION @h",
            Some("mssql"),
            RoutineScope::default()
        ));
        assert!(engine.is_read_only_for_dialect(
            "SELECT CASE WHEN a = 1 THEN 'x' ELSE 'y' END AS z FROM t",
            Some("mssql")
        ));
    }

    #[test]
    fn temporary_objects_by_name_are_not_routine_on_a_shared_session() {
        let shared = RoutineScope::default();
        for (dialect, sql) in [
            ("postgresql", "CREATE TABLE pg_temp.orders (id int)"),
            ("postgresql", "CREATE VIEW pg_temp.v AS SELECT 1"),
            ("postgresql", "CREATE TABLE pg_temp_3.x (id int)"),
            ("postgresql", "SELECT 1 AS a INTO TEMP t"),
            ("sqlite", "CREATE TABLE temp.orders AS SELECT 1 AS a"),
            ("mssql", "CREATE TABLE #t (id int)"),
            ("mssql", "CREATE TABLE ##t (id int)"),
        ] {
            assert!(
                !is_routine_write(sql, Some(dialect), shared),
                "{dialect}: {sql}"
            );
        }
        let own = RoutineScope {
            own_session: true,
            database: None,
        };
        assert!(is_routine_write(
            "CREATE TABLE pg_temp.orders (id int)",
            Some("postgresql"),
            own
        ));
        assert!(is_routine_write(
            "CREATE TABLE orders (id int)",
            Some("postgresql"),
            shared
        ));
    }

    #[test]
    fn only_filters_that_pick_rows_count_as_selective() {
        let engine = QueryEngine::new();
        let flagged = |sql: &str| {
            engine
                .analyze_for_destructive_operations_for_dialect(sql, Some("postgresql"))
                .is_some()
        };
        for filter in [
            "id IS NULL OR NOT id IS NULL",
            "id IS NULL OR id IS DISTINCT FROM NULL",
            "1 = ANY(ARRAY[1])",
            "CURRENT_DATE = CURRENT_DATE",
            "(SELECT 1) = 1",
            "id NOT BETWEEN 1 AND 0",
            "name NOT LIKE 'zzz'",
            "id <> id",
            "status = 'a' OR status <> 'a'",
            "EXISTS (SELECT 1 FROM u WHERE u.x = 1)",
            "EXISTS (SELECT 1 FROM u)",
            "NOT (id = 5)",
        ] {
            assert!(
                flagged(&format!("DELETE FROM t WHERE {filter}")),
                "{filter}"
            );
        }
        for filter in [
            "id = 5",
            "id = $1",
            "id = ANY($1)",
            "status IN ('a','b')",
            "name LIKE 'a%'",
            "created_at < now() - interval '1 day'",
            "a = 1 OR b = 2",
            "active",
            "NOT deleted",
            "deleted_at IS NULL",
            "data->>'k' = 'v'",
            "tags @> ARRAY['x']",
            "status <> 'done'",
            "status NOT IN ('a','b')",
            "EXISTS (SELECT 1 FROM u WHERE u.t_id = t.id)",
        ] {
            assert!(
                !flagged(&format!("DELETE FROM t WHERE {filter}")),
                "{filter}"
            );
        }
    }

    #[test]
    fn constant_true_filters_and_definitions_are_judged_by_effect() {
        let engine = QueryEngine::new();
        for sql in [
            "DELETE FROM t WHERE 1=1",
            "DELETE FROM t WHERE true",
            "DELETE FROM t WHERE 'a'='a'",
            "DELETE FROM t WHERE NOT FALSE",
            "DELETE FROM t WHERE 1 IS NOT NULL",
            "DELETE FROM t WHERE id = id",
            "DELETE FROM t WHERE id = 5 OR 1=1",
            "UPDATE t SET a=1 WHERE true",
            "UPDATE t SET a=1 WHERE 1=1",
            "MERGE INTO t USING s ON true WHEN MATCHED THEN UPDATE SET a = s.a",
        ] {
            assert!(
                engine
                    .analyze_for_destructive_operations_for_dialect(sql, Some("postgres"))
                    .is_some(),
                "{sql}"
            );
        }
        for (dialect, sql) in [
            (Some("mysql"), "DELETE FROM t WHERE 1"),
            (Some("mysql"), "REPLACE INTO t VALUES (1)"),
            (Some("mysql"), "REPLACE t SET a = 1"),
            (
                Some("mysql"),
                "LOAD DATA LOCAL INFILE '/tmp/x' REPLACE INTO TABLE t",
            ),
            (Some("mysql"), "CREATE OR REPLACE TABLE t (id INT)"),
            (Some("mariadb"), "/*M!100000 DROP TABLE t */"),
            (Some("sqlite"), "INSERT OR REPLACE INTO t VALUES (1)"),
            (Some("sqlite"), "UPDATE OR REPLACE t SET a = 1 WHERE id = 1"),
            (None, "REPLACE INTO t VALUES (1)"),
        ] {
            assert!(
                engine
                    .analyze_for_destructive_operations_for_dialect(sql, dialect)
                    .is_some(),
                "{dialect:?}: {sql}"
            );
        }
        for (dialect, sql) in [
            ("mysql", "CREATE OR REPLACE VIEW v AS SELECT 1"),
            (
                "mysql",
                "UPDATE t SET a = REPLACE(a, 'x', 'y') WHERE id = 1",
            ),
            (
                "mysql",
                "INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE a = 1",
            ),
            ("mysql", "LOAD DATA INFILE '/tmp/x' INTO TABLE t"),
            (
                "postgres",
                "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1",
            ),
            (
                "postgres",
                "CREATE OR REPLACE FUNCTION f() RETURNS int AS 'SELECT 1' LANGUAGE sql",
            ),
            ("postgres", "DELETE FROM t WHERE id = $1"),
            ("postgres", "UPDATE t SET a = 1 WHERE id > 1 AND true"),
        ] {
            assert!(
                engine
                    .analyze_for_destructive_operations_for_dialect(sql, Some(dialect))
                    .is_none(),
                "{dialect}: {sql}"
            );
        }
        for sql in [
            "CREATE TABLE c (p int REFERENCES p(id) ON DELETE CASCADE)",
            "ALTER TABLE t ADD CONSTRAINT f FOREIGN KEY (a) REFERENCES p(id) ON DELETE SET NULL",
            "GRANT SELECT, DELETE ON t TO r",
            "CREATE TRIGGER x AFTER DELETE ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "ALTER TABLE t ALTER COLUMN a DROP NOT NULL",
            "ALTER TABLE t ALTER COLUMN a DROP DEFAULT",
            "DELETE FROM t WHERE id = 1",
        ] {
            assert!(
                engine
                    .analyze_for_destructive_operations_for_dialect(sql, Some("postgres"))
                    .is_none(),
                "{sql}"
            );
        }
        assert!(
            engine
                .analyze_for_destructive_operations_for_dialect(
                    "ALTER TABLE t DROP COLUMN a",
                    Some("postgres")
                )
                .is_some()
        );
    }

    #[test]
    fn statement_kinds_name_each_statement() {
        let engine = QueryEngine::new();
        assert_eq!(
            engine.statement_kinds("UPDATE t SET a=1; DROP TABLE x", None),
            ["UPDATE", "DROP TABLE"]
        );
        assert_eq!(
            engine.statement_kinds(
                "alter table t add column c int; grant select on t to bob",
                None
            ),
            ["ALTER TABLE", "GRANT"]
        );
        assert_eq!(engine.statement_kinds("CALL do_it(1)", None), ["CALL"]);
        assert_eq!(
            engine.statement_kinds("VACUUM FULL; ANALYZE", None),
            ["VACUUM", "ANALYZE"]
        );
    }

    #[test]
    fn affected_rows_probe_counts_single_table_writes() {
        let engine = QueryEngine::new();
        assert_eq!(
            engine
                .affected_rows_probe("DELETE FROM orders WHERE paid = false", None)
                .as_deref(),
            Some("SELECT COUNT(*) FROM orders WHERE paid = false")
        );
        assert_eq!(
            engine
                .affected_rows_probe("UPDATE orders AS o SET a = 1 WHERE o.id > 3", None)
                .as_deref(),
            Some("SELECT COUNT(*) FROM orders AS o WHERE o.id > 3")
        );
        for sql in [
            "UPDATE orders SET a = 1",
            "DELETE FROM orders",
            "UPDATE a SET x = 1 WHERE y = 2; DELETE FROM b WHERE z = 1",
            "UPDATE a SET x = b.x FROM b WHERE a.id = b.id",
            "DELETE FROM a USING b WHERE a.id = b.id",
            "SELECT 1",
        ] {
            assert_eq!(engine.affected_rows_probe(sql, None), None, "{sql}");
        }
    }

    #[test]
    fn user_sql_errors_log_at_warn_and_connection_errors_at_error() {
        use crate::ZqlzError;
        use std::sync::Mutex;
        use tracing::{Level, Metadata, span, subscriber::Interest};

        struct Levels(Mutex<Vec<Level>>);
        impl tracing::Subscriber for &'static Levels {
            fn enabled(&self, _: &Metadata<'_>) -> bool {
                true
            }
            fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
                Interest::always()
            }
            fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
                span::Id::from_u64(1)
            }
            fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
            fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                self.0.lock().unwrap().push(*event.metadata().level());
            }
            fn enter(&self, _: &span::Id) {}
            fn exit(&self, _: &span::Id) {}
        }

        let levels: &'static Levels = Box::leak(Box::new(Levels(Mutex::new(Vec::new()))));
        tracing::subscriber::with_default(levels, || {
            log_execution_failure(&ZqlzError::Query("syntax error".into()), "m");
            log_execution_failure(&ZqlzError::Other("division by zero".into()), "m");
            log_execution_failure(&ZqlzError::Connection("closed".into()), "m");
        });
        assert_eq!(
            *levels.0.lock().unwrap(),
            [Level::WARN, Level::WARN, Level::ERROR]
        );
    }

    #[test]
    fn is_read_only_rejects_hidden_writes() {
        let engine = QueryEngine::new();
        assert!(engine.is_read_only("SELECT * FROM users WHERE id = 1"));
        assert!(engine.is_read_only("WITH recent AS (SELECT 1) SELECT * FROM recent"));
        assert!(engine.is_read_only("EXPLAIN SELECT 1"));
        assert!(engine.is_read_only("SELECT 1; SELECT 2"));

        assert!(!engine.is_read_only("DELETE FROM users"));
        assert!(!engine.is_read_only("SELECT 1; DROP TABLE users"));
        assert!(!engine.is_read_only("SELECT * INTO backup FROM users"));
        assert!(!engine.is_read_only("EXPLAIN ANALYZE DELETE FROM users"));
        assert!(
            !engine
                .is_read_only("WITH gone AS (DELETE FROM users RETURNING id) SELECT * FROM gone")
        );
        assert!(!engine.is_read_only("PRAGMA user_version = 3"));
        assert!(!engine.is_read_only("PRAGMA foreign_keys(ON)"));
        assert!(!engine.is_read_only("this is not sql"));
        assert!(!engine.is_read_only(""));
    }

    #[test]
    fn is_read_only_table() {
        let engine = QueryEngine::new();
        let cases: &[(&str, bool)] = &[
            // plain reads
            ("SELECT 1", true),
            ("select * from zqlz_lab.customers where id = 1", true),
            ("WITH r AS (SELECT 1 AS x) SELECT * FROM r", true),
            ("EXPLAIN SELECT 1", true),
            ("EXPLAIN (FORMAT JSON) SELECT 1", true),
            ("EXPLAIN DELETE FROM users", true),
            ("SHOW search_path", true),
            ("VALUES (1), (2)", true),
            ("SELECT lower(name), count(*) FROM users GROUP BY 1", true),
            ("SELECT my_schema.my_fn(1)", true),
            ("SELECT currval('s')", true),
            ("SELECT current_setting('search_path')", true),
            ("SELECT 'DELETE FROM users; SELECT setval(''s'', 1)'", true),
            ("SELECT 1 -- DROP TABLE users", true),
            ("SELECT /* setval('s', 1) */ 1", true),
            ("SELECT 1; SELECT 2", true),
            ("SELECT 1 AS nextval", true),
            // volatile built-ins
            ("SELECT setval('zqlz_lab.customer_number_seq', 1)", false),
            ("SELECT nextval('s')", false),
            ("select pg_catalog.nextval('s')", false),
            ("SELECT * FROM nextval ('s')", false),
            ("SELECT pg_terminate_backend(0)", false),
            ("SELECT pg_cancel_backend(1)", false),
            ("SELECT pg_reload_conf()", false),
            ("SELECT pg_rotate_logfile()", false),
            ("SELECT pg_advisory_lock(1)", false),
            ("SELECT pg_try_advisory_xact_lock(1)", false),
            ("SELECT set_config('search_path', 'x', false)", false),
            ("SELECT pg_sleep(100)", false),
            ("SELECT lo_import('/etc/passwd')", false),
            ("SELECT lo_unlink(1)", false),
            ("SELECT pg_read_file('/etc/passwd')", false),
            ("SELECT pg_ls_dir('.')", false),
            ("SELECT dblink_exec('dbname=x', 'DELETE FROM t')", false),
            (
                "SELECT * FROM dblink('dbname=x', 'SELECT 1') AS t(a int)",
                false,
            ),
            ("SELECT pg_switch_wal()", false),
            ("SELECT pg_create_restore_point('x')", false),
            ("SELECT txid_current()", false),
            (
                "SELECT query_to_xml('delete from t', true, false, '')",
                false,
            ),
            ("SELECT GET_LOCK('a', 1)", false),
            ("SELECT \"setval\"('s', 1)", false),
            ("EXPLAIN SELECT setval('s', 1)", false),
            ("WITH x AS (SELECT nextval('s')) SELECT * FROM x", false),
            ("SELECT * FROM t WHERE id IN (SELECT nextval('s'))", false),
            // locks and writes
            ("SELECT * FROM users FOR UPDATE", false),
            ("SELECT * FROM users FOR SHARE", false),
            ("SELECT * INTO newtable FROM users", false),
            (
                "WITH d AS (DELETE FROM t RETURNING 1) SELECT * FROM d",
                false,
            ),
            ("EXPLAIN ANALYZE DELETE FROM users", false),
            ("EXPLAIN (ANALYZE) DELETE FROM users", false),
            ("EXPLAIN (ANALYZE, BUFFERS) INSERT INTO t VALUES (1)", false),
            ("SELECT 1; DELETE FROM users", false),
            // statements that are not reads
            ("DO $$ BEGIN PERFORM 1; END $$", false),
            ("CALL do_things()", false),
            ("COPY users TO PROGRAM 'cat'", false),
            ("COPY (SELECT 1) TO PROGRAM 'cat'", false),
            ("SET search_path = x", false),
            ("RESET ALL", false),
            ("LISTEN chan", false),
            ("NOTIFY chan", false),
            ("PREPARE p AS DELETE FROM t", false),
            ("EXECUTE p", false),
            // sqlparser's generic dialect cannot parse a bare `TABLE x`; it is normalised first
            ("TABLE users", true),
            ("table zqlz_lab.customers;", true),
            ("TABLE \"My Schema\".\"Tab\"", true),
            ("TABLE users; DROP TABLE users", false),
            ("TABLE users FOR UPDATE", false),
            ("TABLE", false),
            ("TABLE \"a.b\"", false),
            ("VALUES (1),(2)", true),
            ("SHOW TABLES", true),
            ("EXPLAIN SELECT * FROM t", true),
            ("EXPLAIN (VERBOSE) SELECT * FROM t", true),
            ("BEGIN", false),
            ("COMMIT", false),
        ];
        let wrong: Vec<_> = cases
            .iter()
            .filter(|(sql, expected)| engine.is_read_only(sql) != *expected)
            .map(|(sql, expected)| format!("{sql} (expected {expected})"))
            .collect();
        assert!(wrong.is_empty(), "misclassified:\n{}", wrong.join("\n"));
    }

    #[test]
    fn is_read_only_for_mysql() {
        let engine = QueryEngine::new();
        let cases: &[(&str, bool)] = &[
            ("SELECT 1", true),
            ("# hi\nSELECT 1", true),
            ("-- hi\nSELECT 1", true),
            ("/* x */ # y\n-- z\nSELECT 1", true),
            ("SELECT 1 # INTO OUTFILE '/tmp/x'", true),
            ("SELECT 'INTO OUTFILE; SLEEP(9)'", true),
            ("SELECT 'a\\'; DROP TABLE t; -- '", false),
            ("SELECT `into` FROM t", true),
            ("SELECT /*+ MAX_EXECUTION_TIME(100) */ * FROM t", true),
            ("WITH c AS (SELECT 1) SELECT * FROM c", true),
            ("SHOW TABLES", true),
            ("SHOW CREATE TABLE t", true),
            ("SHOW FULL PROCESSLIST", true),
            ("SHOW GRANTS FOR 'a'@'b'", true),
            ("SHOW ENGINE INNODB STATUS", true),
            ("# c\nSHOW VARIABLES LIKE 'max%'", true),
            ("DESCRIBE t", true),
            ("DESC t", true),
            // Outlives the read-only transaction on a session the user's editor shares.
            ("USE db", false),
            ("TABLE t", true),
            ("VALUES ROW(1, 2), ROW(3, 4)", true),
            ("EXPLAIN SELECT 1", true),
            ("EXPLAIN DELETE FROM t", true),
            ("EXPLAIN ANALYZE SELECT 1", true),
            ("SELECT 1; SELECT 2", true),
            // file and variable sinks
            ("SELECT * FROM t INTO OUTFILE '/tmp/x'", false),
            ("SELECT 1 INTO DUMPFILE '/tmp/x'", false),
            ("SELECT 1 INTO @v", false),
            ("SELECT a INTO @a FROM t", false),
            ("SELECT @a := 5", false),
            // locks
            ("SELECT * FROM t FOR UPDATE", false),
            ("SELECT * FROM t FOR SHARE", false),
            ("SELECT * FROM t FOR UPDATE SKIP LOCKED", false),
            ("SELECT * FROM t LOCK IN SHARE MODE", false),
            ("LOCK TABLES t WRITE", false),
            ("UNLOCK TABLES", false),
            // side-effecting built-ins
            ("SELECT SLEEP(5)", false),
            ("SELECT sleep (5)", false),
            ("SELECT /*+ x */ SLEEP(1)", false),
            ("SELECT GET_LOCK('a', 1)", false),
            ("SELECT RELEASE_LOCK('a')", false),
            ("SELECT LOAD_FILE('/etc/passwd')", false),
            ("SELECT BENCHMARK(1000000, MD5('a'))", false),
            // executable comments run on the server
            ("SELECT /*!50000 SLEEP(100) */ 1", false),
            ("SELECT 1 /*! INTO OUTFILE '/tmp/x' */", false),
            // `--x` is `- -x` in MySQL, not a comment
            ("SELECT 1--1; DROP TABLE t", false),
            ("SELECT 1--x FROM t INTO OUTFILE '/tmp/y'", false),
            ("SELECT 'a\\\\'; DROP TABLE t", false),
            // statements that are not reads
            ("SET @x = 1", false),
            ("SET autocommit = 0", false),
            ("CALL p()", false),
            ("DO SLEEP(1)", false),
            ("HANDLER t OPEN", false),
            ("ANALYZE TABLE t", false),
            ("OPTIMIZE TABLE t", false),
            ("REPAIR TABLE t", false),
            ("FLUSH TABLES", false),
            ("WITH d AS (SELECT 1) DELETE FROM t", false),
            ("EXPLAIN ANALYZE DELETE FROM t WHERE id > 0", false),
            ("PREPARE s FROM 'DELETE FROM t'", false),
            ("EXECUTE s", false),
            ("DEALLOCATE PREPARE s", false),
            ("KILL 1", false),
            ("START TRANSACTION", false),
            ("BEGIN", false),
            ("SELECT 1; KILL 2", false),
            ("SHOW TABLES; DROP TABLE t", false),
            ("", false),
            ("# only a comment", false),
        ];
        let wrong: Vec<_> = cases
            .iter()
            .filter(|(sql, expected)| {
                engine.is_read_only_for_dialect(sql, Some("mysql")) != *expected
            })
            .map(|(sql, expected)| format!("{sql} (expected {expected})"))
            .collect();
        assert!(wrong.is_empty(), "misclassified:\n{}", wrong.join("\n"));
    }

    #[test]
    fn destructive_analysis_per_dialect() {
        let engine = QueryEngine::new();
        let flagged = |sql: &str, dialect: &str| {
            engine
                .analyze_for_destructive_operations_for_dialect(sql, Some(dialect))
                .map(|warning| warning.operation_type)
        };
        assert_eq!(
            flagged("FLUSHALL", "redis"),
            Some(DestructiveOperationType::Drop)
        );
        assert_eq!(
            flagged("keys *", "redis"),
            Some(DestructiveOperationType::BlockingScan)
        );
        assert_eq!(flagged("GET a", "redis"), None);
        assert_eq!(
            flagged("DELETE FROM t ORDER BY id LIMIT 5 @@@", "postgresql"),
            Some(DestructiveOperationType::DeleteWithoutWhere)
        );
        assert_eq!(
            flagged("DELETE FROM t WHERE id = 1 @@@", "postgresql"),
            None
        );
        assert_eq!(
            flagged("DROP TABLE t @@@", "mysql"),
            Some(DestructiveOperationType::Drop)
        );
        assert_eq!(flagged("SELECT * FROM t", "mysql"), None);
        assert_eq!(flagged("SELECT 1 @@@", "mysql"), None);
    }

    #[test]
    fn is_read_only_per_dialect() {
        let engine = QueryEngine::new();
        let cases: &[(&str, &str, bool)] = &[
            ("mysql", "SELECT 1 --1; DROP TABLE t", false),
            ("mariadb", "SELECT 1 #\n;DROP TABLE t", false),
            ("mysql", "SELECT 'a\\'; DROP TABLE t; --'", false),
            ("mysql", "SELECT /*!50000 SLEEP(100)*/ 1", false),
            ("mysql", "SELECT 1 PROCEDURE ANALYSE()", false),
            ("mysql", "SELECT 1 -- comment", true),
            ("mysql", "SELECT * FROM t WHERE a = 1", true),
            ("redis", "FLUSHALL", false),
            ("redis", "SET a b", false),
            ("redis", "EVAL \"redis.call('del','k')\" 0", false),
            ("redis", "SORT l STORE d", false),
            ("redis", "KEYS *", false),
            ("redis", "GET a\nDEL a", false),
            ("redis", "MEMORY DOCTOR", false),
            ("redis", "", false),
            ("redis", "GET a", true),
            ("redis", "get a\n\nHGETALL h", true),
            ("redis", "SCAN 0 MATCH u:* COUNT 100", true),
            ("redis", "MEMORY USAGE k", true),
            (
                "mongodb",
                r#"{"aggregate":"c","pipeline":[{"$out":"x"}]}"#,
                false,
            ),
            (
                "mongodb",
                r#"{"aggregate":"c","pipeline":[{"$lookup":{"pipeline":[{"$merge":"x"}]}}]}"#,
                false,
            ),
            ("mongodb", r#"{"find":"c","filter":{"$where":"1"}}"#, false),
            (
                "mongodb",
                r#"{"find":"c","filter":{"$where":"1"},"filter":{}}"#,
                false,
            ),
            ("mongodb", r#"{"drop":"c"}"#, false),
            ("mongodb", r#"{"find":"c","drop":"c"}"#, true),
            ("mongodb", "not json", false),
            ("mongodb", "db.c.drop()", false),
            ("mongodb", "db.c.aggregate([{ $out: \"x\" }])", false),
            ("mongodb", "db.c.deleteMany({})", false),
            ("mongodb", r#"{"find":"c"}"#, true),
            (
                "mongodb",
                r#"{"aggregate":"c","pipeline":[{"$match":{"a":1}}],"cursor":{}}"#,
                true,
            ),
            ("mongodb", "db.c.find({ a: 1 }).limit(5)", true),
            ("mongodb", "db.getSiblingDB(\"x\").c.find({})", true),
            (
                "mongodb",
                "db.getCollection(\"a.b\").aggregate([{ $match: {} }])",
                true,
            ),
            ("mssql", "EXEC sp_who", false),
            ("sqlserver", "SELECT * INTO #t FROM a", false),
            ("mssql", "SELECT * FROM OPENROWSET('x','y','z')", false),
            ("clickhouse", "SELECT * FROM url('http://x','CSV')", false),
            (
                "clickhouse",
                "SELECT * FROM `u\\x72l`('http://x','CSV')",
                false,
            ),
            (
                "clickhouse",
                "SELECT * FROM `url` /* */ ('http://x')",
                false,
            ),
            ("clickhouse", "DESCRIBE TABLE s3('http://x')", false),
            (
                "clickhouse",
                "SELECT * FROM icebergS3Cluster('c', 'x')",
                false,
            ),
            ("clickhouse", "SELECT * FROM eval('SELECT 1')", false),
            ("clickhouse", "SELECT sleepEachRow(1) FROM t", false),
            ("clickhouse", "SELECT 1 INTO OUTFILE 'x'", false),
            ("clickhouse", "WITH 1 AS x INSERT INTO t SELECT x", false),
            ("clickhouse", "SELECT 'a\\'; b'; DROP TABLE t; --'", false),
            (
                "clickhouse",
                "SELECT 1 /* /* */ ' */; DROP TABLE t -- '",
                false,
            ),
            ("clickhouse", "EXPLAIN ANALYZE SELECT 1", false),
            ("clickhouse", "OPTIMIZE TABLE t FINAL", false),
            ("clickhouse", "SYSTEM FLUSH LOGS", false),
            ("clickhouse", "KILL QUERY WHERE 1", false),
            ("clickhouse", "SET max_threads = 1", false),
            ("clickhouse", "USE other", false),
            ("clickhouse", "EXCHANGE TABLES a AND b", false),
            ("clickhouse", "BACKUP TABLE t TO Disk('b', 'x')", false),
            ("clickhouse", "-- only a comment", false),
            (
                "clickhouse",
                "SELECT id, arr['a'], x ? 'y' : 'z' FROM t FINAL ARRAY JOIN arr PREWHERE d > 1 \
                 LIMIT 1 BY id SETTINGS max_threads = 1 FORMAT JSONEachRow",
                true,
            ),
            ("clickhouse", "(SELECT 1) UNION ALL (SELECT 2)", true),
            ("clickhouse", "FROM t SELECT count()", true),
            ("clickhouse", "SELECT 'it\\'s; DROP'; SHOW TABLES", true),
            (
                "clickhouse",
                "SELECT * FROM clusterAllReplicas('c', system.parts)",
                true,
            ),
            ("clickhouse", "SELECT url, file FROM hits", true),
            ("clickhouse", "SHOW CREATE TABLE t", true),
            ("clickhouse", "EXISTS TABLE t", true),
            ("clickhouse", "CHECK TABLE t", true),
            ("clickhouse", "EXPLAIN indexes = 1 SELECT * FROM t", true),
            ("duckdb", "SELECT * FROM read_csv('/etc/passwd')", false),
            ("duckdb", "SELECT * FROM '/etc/passwd.csv'", false),
            ("duckdb", "SELECT * FROM a, '/etc/passwd.csv'", false),
            (
                "duckdb",
                "SELECT * FROM a JOIN b ON a.x = b.x, 'x.csv'",
                false,
            ),
            (
                "duckdb",
                "SELECT * FROM (SELECT 1) s, \"/tmp/x.parquet\"",
                false,
            ),
            ("duckdb", "SELECT * FROM a, b WHERE a.x IN ('p', 'q')", true),
            ("duckdb", "SELECT f(1, 'x') FROM a, b ORDER BY 1", true),
            ("duckdb", "COPY (SELECT 1) TO '/tmp/x'", false),
            ("duckdb", "ATTACH 'x.db'", false),
            ("duckdb", "INSTALL httpfs", false),
            ("duckdb", "SELECT * FROM query('SELECT * FROM t')", false),
            ("duckdb", "FROM query_table('x.csv')", false),
            ("duckdb", "FROM read_duckdb('/tmp/other.db')", false),
            ("duckdb", "FROM \"read_text\"('/etc/passwd')", false),
            ("duckdb", "SELECT * FROM parquet_metadata('/tmp/x')", false),
            (
                "duckdb",
                "SELECT * FROM postgres_query('db', 'SELECT 1')",
                false,
            ),
            ("duckdb", "SELECT getenv('HOME')", false),
            ("duckdb", "SELECT 'HOME'.getenv()", false),
            ("duckdb", "SELECT write_log('x')", false),
            ("duckdb", "SELECT * FROM checkpoint()", false),
            ("duckdb", "CALL enable_logging()", false),
            ("duckdb", "FROM '/etc/passwd.csv'", false),
            ("duckdb", "FROM '/etc/passwd.csv' SELECT *", false),
            ("duckdb", "SUMMARIZE '/etc/passwd.csv'", false),
            ("duckdb", "SUMMARIZE FROM '/etc/passwd.csv'", false),
            ("duckdb", "DESCRIBE '/etc/passwd.csv'", false),
            ("duckdb", "TABLE '/etc/passwd.csv'", false),
            ("duckdb", "PIVOT '/etc/passwd.csv' ON a", false),
            ("duckdb", "UNPIVOT \"/etc/passwd.csv\" ON a", false),
            ("duckdb", "WITH x AS (FROM 'a.csv') SELECT * FROM x", false),
            ("duckdb", "SELECT * FROM t POSITIONAL JOIN 'a.csv'", false),
            ("duckdb", "PRAGMA import_database('/tmp/x')", false),
            ("duckdb", "PRAGMA disable_checkpoint_on_shutdown", false),
            ("duckdb", "EXPORT DATABASE '/tmp/x'", false),
            ("duckdb", "LOAD spatial", false),
            ("duckdb", "SET threads = 1", false),
            ("duckdb", "CREATE SECRET (TYPE s3)", false),
            ("duckdb", "COPY t FROM 'x.csv'", false),
            ("duckdb", "FROM t; DELETE FROM t", false),
            ("duckdb", "FROM (DELETE FROM t RETURNING *)", false),
            (
                "duckdb",
                "WITH x AS (UPDATE t SET a = 1 RETURNING a) FROM x",
                false,
            ),
            ("duckdb", "FROM t SELECT nextval('s')", false),
            ("duckdb", "FROM t SELECT 'a\\'; DROP TABLE t; --'", false),
            ("duckdb", "FROM t SELECT read_text('/etc/passwd')", false),
            ("duckdb", "FROM t", true),
            ("duckdb", "FROM t; SUMMARIZE t;", true),
            ("duckdb", "SUMMARIZE SELECT * FROM t", true),
            (
                "duckdb",
                "SELECT list_transform(l, lambda x: x + 1) FROM t",
                true,
            ),
            ("duckdb", "SELECT * FROM a ASOF JOIN b USING (k, t)", true),
            ("duckdb", "FROM t SELECT a WHERE a > 1", true),
            ("duckdb", "SUMMARIZE t", true),
            ("duckdb", "DESCRIBE t", true),
            ("duckdb", "SHOW TABLES", true),
            ("duckdb", "PIVOT t ON a USING sum(b)", true),
            (
                "duckdb",
                "SELECT * EXCLUDE (a) FROM t QUALIFY row_number() OVER () = 1",
                true,
            ),
            ("sqlite", "SELECT load_extension('x')", false),
            ("turso", "SELECT writefile('a','b')", false),
            ("postgresql", "SELECT pg_stat_statements_reset()", false),
            ("postgres", "SELECT database_to_xml(true,true,'')", false),
            ("postgresql", "SELECT url('x')", true),
            ("unknown", "DELETE FROM t", false),
            ("mssql", "SELECT * FROM [dbo].[order] WHERE [id] = 1", true),
            ("mssql", "SELECT TOP 5 * FROM [a].t WITH (NOLOCK)", true),
            ("mssql", "-- note\nSELECT 1", true),
            (
                "mssql",
                "WITH x AS (SELECT id FROM [s].t) SELECT * FROM x",
                true,
            ),
            ("mssql", "DECLARE @n int = 1; SELECT @n", true),
            (
                "mssql",
                "DECLARE @n int = (SELECT COUNT(*) FROM [s].t)",
                true,
            ),
            ("mssql", "SELECT * INTO [s].copy FROM [s].t", false),
            (
                "mssql",
                "WITH x AS (SELECT id FROM [s].t) DELETE FROM [s].u",
                false,
            ),
            (
                "mssql",
                "WITH x AS (SELECT id FROM t) UPDATE u SET v = 1",
                false,
            ),
            (
                "mssql",
                "WITH x AS (DELETE FROM u OUTPUT deleted.id) SELECT * FROM x",
                false,
            ),
            ("mssql", "SELECT 1; DELETE FROM [s].u", false),
            ("mssql", "SELECT 1 DELETE FROM [s].u", false),
            ("mssql", "DECLARE @n int = 1; DELETE FROM u", false),
            ("mssql", "DECLARE @n int = 1; EXEC p", false),
            ("mssql", "DECLARE c CURSOR FOR SELECT 1", false),
            ("mssql", "DECLARE @n int = NEXT VALUE FOR [s].seq", false),
            ("mssql", "SELECT NEXT VALUE FOR [s].seq", false),
            ("mssql", "SELECT * FROM [s].t WITH (UPDLOCK)", false),
            ("mssql", "EXEC [s].p", false),
            ("mssql", "EXECUTE sp_executesql N'DELETE FROM t'", false),
            ("mssql", "SELECT * FROM [s].t; EXEC p", false),
            ("mssql", "SELECT * FROM OPENQUERY(srv, 'SELECT 1')", false),
            ("mssql", "SELECT * FROM [OPENROWSET]('x', 'y', 'z')", false),
            (
                "mssql",
                "SELECT * FROM OPENDATASOURCE('x','y').db.s.t",
                false,
            ),
            ("mssql", "SELECT 1\nGO\nDELETE FROM u", false),
            ("mssql", "BULK INSERT t FROM 'x'", false),
            ("mssql", "SET NOCOUNT ON", false),
            ("mssql", "USE other", false),
            ("mssql", "INSERT INTO t VALUES (1)", false),
            (
                "mssql",
                "MERGE t USING u ON t.id = u.id WHEN MATCHED THEN DELETE;",
                false,
            ),
        ];
        let mut wrong: Vec<_> = cases
            .iter()
            .filter(|(dialect, sql, expected)| {
                engine.is_read_only_for_dialect(sql, Some(dialect)) != *expected
            })
            .map(|(dialect, sql, expected)| format!("{dialect}: {sql} (expected {expected})"))
            .collect();
        for dialect in [
            None,
            Some("mysql"),
            Some("mariadb"),
            Some("postgresql"),
            Some("postgres"),
            Some("sqlite"),
            Some("redis"),
            Some("mongodb"),
            Some("mssql"),
            Some("clickhouse"),
            Some("duckdb"),
            Some("turso"),
            Some("libsql"),
        ] {
            let sql = match dialect {
                Some("redis") => "PING",
                Some("mongodb") => r#"{"find":"c"}"#,
                _ => "SELECT 1",
            };
            if !engine.is_read_only_for_dialect(sql, dialect) {
                wrong.push(format!("{dialect:?}: {sql} (expected true)"));
            }
        }
        assert!(wrong.is_empty(), "misclassified:\n{}", wrong.join("\n"));
    }

    #[test]
    fn destructive_operations_per_dialect() {
        let engine = QueryEngine::new();
        let warns = |sql: &str, dialect: &str| {
            engine
                .analyze_for_destructive_operations_for_dialect(sql, Some(dialect))
                .is_some()
        };
        assert!(warns("FLUSHALL", "redis"));
        assert!(warns("get a\ndel a", "redis"));
        assert!(warns("EVALSHA abc 0", "redis"));
        assert!(!warns("GET a", "redis"));
        assert!(warns(r#"{"drop":"c"}"#, "mongodb"));
        assert!(warns(r#"{"dropDatabase":1}"#, "mongodb"));
        assert!(warns(
            r#"{"delete":"c","deletes":[{"q":{},"limit":0}]}"#,
            "mongodb"
        ));
        assert!(!warns(
            r#"{"delete":"c","deletes":[{"q":{"a":1},"limit":1}]}"#,
            "mongodb"
        ));
        assert!(warns(
            r#"{"aggregate":"c","pipeline":[{"$merge":"x"}]}"#,
            "mongodb"
        ));
        assert!(!warns(r#"{"find":"c"}"#, "mongodb"));
        assert!(warns("DELETE FROM t", "postgresql"));
        assert!(!warns("DELETE FROM t WHERE id = 1", "postgresql"));
    }

    #[test]
    fn destructive_statements_hidden_inside_other_statements_are_flagged() {
        let engine = QueryEngine::new();
        let warns = |sql: &str, dialect: &str| {
            engine
                .analyze_for_destructive_operations_for_dialect(sql, Some(dialect))
                .is_some()
        };
        assert!(warns("/*!50000 DROP TABLE t */", "mysql"));
        assert!(warns("SELECT 1; /*!50000 DROP TABLE t */", "mysql"));
        assert!(warns(
            "WITH d AS (DELETE FROM t RETURNING *) SELECT 1",
            "postgresql"
        ));
        assert!(warns("EXPLAIN ANALYZE DELETE FROM t", "postgresql"));
        assert!(warns("DO $$ BEGIN DELETE FROM t; END $$", "postgresql"));
        assert!(warns("ALTER TABLE t DROP COLUMN a", "postgresql"));
        assert!(warns(
            "WITH x AS (SELECT 1 AS id) UPDATE t SET v = 2",
            "postgresql"
        ));
        assert!(warns(
            "WITH x AS (SELECT 1 AS id) UPDATE t SET v = 2",
            "mysql"
        ));
        assert!(!warns(
            "WITH x AS (SELECT 1 AS id) UPDATE t SET v = 2 WHERE id = 1",
            "postgresql"
        ));
        assert!(!warns("SELECT /*!40001 SQL_NO_CACHE */ 1", "mysql"));
        assert!(!warns("INSERT INTO t VALUES ('drop table')", "postgresql"));
    }

    #[test]
    fn generic_read_only_blocks_mysql_sinks_and_hidden_comments() {
        let engine = QueryEngine::new();
        assert!(engine.is_read_only("# hi\nSELECT 1"));
        assert!(!engine.is_read_only("SELECT 1 INTO OUTFILE '/tmp/x'"));
        assert!(!engine.is_read_only("SELECT 1 INTO @v"));
        assert!(!engine.is_read_only("SELECT * FROM t LOCK IN SHARE MODE"));
        assert!(!engine.is_read_only("SELECT /*!50000 SLEEP(100) */ 1"));
    }

    #[test]
    fn classification_skips_leading_hash_and_dash_comments() {
        let engine = QueryEngine::new();
        assert!(engine.is_query("# hi\nSELECT 1"));
        assert!(engine.is_query("-- x\n# y\n/* z */ SELECT 1"));
        assert!(engine.is_query("# hi\nSHOW TABLES"));
        assert!(!engine.is_query("# SELECT\nDELETE FROM t"));
        assert!(!engine.is_query("# only a comment"));
        assert!(engine.is_schema_modifying("# hi\nCREATE TABLE t (id INT)"));
        assert!(!engine.is_schema_modifying("# CREATE\nSELECT 1"));
        assert!(
            engine
                .analyze_for_destructive_operations("# hi\nDELETE FROM t")
                .is_some()
        );
        assert_eq!(
            strip_leading_comments("  # a\n -- b\n/* c */ /*! d */ x"),
            "/*! d */ x"
        );
    }

    #[test]
    fn delete_without_where_names_the_table() {
        let engine = QueryEngine::new();
        for sql in ["DELETE FROM users", "DELETE users"] {
            let warning = engine.analyze_for_destructive_operations(sql);
            assert_eq!(
                warning.map(|warning| warning.affected_object),
                Some("users".to_string()),
                "{sql}"
            );
        }
    }

    #[test]
    fn is_query_uses_parser_and_tokenizer_not_raw_prefixes() {
        let engine = QueryEngine::new();

        assert!(engine.is_query("/* route me */ SELECT * FROM users"));
        assert!(engine.is_query("WITH active AS (SELECT 1) SELECT * FROM active"));
        assert!(!engine.is_query("/* SELECT */ DROP TABLE users"));
        assert!(!engine.is_query("'SELECT'"));
        assert!(!engine.is_query("selective value"));
    }

    #[test]
    fn schema_modifying_uses_parser_and_tokenizer_not_raw_prefixes() {
        let engine = QueryEngine::new();

        assert!(engine.is_schema_modifying("/* migrate */ CREATE TABLE users (id INT)"));
        assert!(engine.is_schema_modifying("ALTER TABLE users ADD COLUMN name TEXT"));
        assert!(!engine.is_schema_modifying("/* DROP */ SELECT * FROM users"));
        assert!(!engine.is_schema_modifying("'DROP TABLE users'"));
        assert!(!engine.is_schema_modifying("dropper value"));
    }

    #[test]
    fn test_generate_delete_by_pk_single_column() {
        let engine = QueryEngine::new();
        let pk_columns = vec!["id".to_string()];
        let pk_values = vec![crate::Value::Int64(123)];

        let (sql, params) = engine.generate_delete_by_pk("users", &pk_columns, &pk_values);

        assert_eq!(sql, "DELETE FROM \"users\" WHERE \"id\" = ?");
        assert_eq!(params.len(), 1);
        assert!(matches!(params[0], crate::Value::Int64(123)));
    }

    #[test]
    fn test_generate_delete_by_pk_composite_key() {
        let engine = QueryEngine::new();
        let pk_columns = vec!["user_id".to_string(), "role_id".to_string()];
        let pk_values = vec![crate::Value::Int64(10), crate::Value::Int64(20)];

        let (sql, params) = engine.generate_delete_by_pk("user_roles", &pk_columns, &pk_values);

        assert_eq!(
            sql,
            "DELETE FROM \"user_roles\" WHERE \"user_id\" = ? AND \"role_id\" = ?"
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_generate_delete_by_pk_with_quotes_in_table_name() {
        let engine = QueryEngine::new();
        let pk_columns = vec!["id".to_string()];
        let pk_values = vec![crate::Value::Int64(1)];

        let (sql, _) = engine.generate_delete_by_pk("test\"table", &pk_columns, &pk_values);

        assert_eq!(sql, "DELETE FROM \"test\"\"table\" WHERE \"id\" = ?");
    }

    #[test]
    fn test_generate_delete_by_pk_empty_columns() {
        let engine = QueryEngine::new();
        let pk_columns: Vec<String> = vec![];
        let pk_values: Vec<crate::Value> = vec![];

        let (sql, params) = engine.generate_delete_by_pk("users", &pk_columns, &pk_values);

        assert_eq!(sql, "");
        assert_eq!(params.len(), 0);
    }

    #[test]
    fn test_generate_delete_by_pk_mismatched_counts() {
        let engine = QueryEngine::new();
        let pk_columns = vec!["id".to_string()];
        let pk_values = vec![crate::Value::Int64(1), crate::Value::Int64(2)];

        let (sql, params) = engine.generate_delete_by_pk("users", &pk_columns, &pk_values);

        assert_eq!(sql, "");
        assert_eq!(params.len(), 0);
    }

    #[test]
    fn test_generate_delete_by_full_row() {
        let engine = QueryEngine::new();
        let column_names = vec!["name".to_string(), "age".to_string()];
        let column_values = vec![
            crate::Value::String("Alice".to_string()),
            crate::Value::Int64(30),
        ];

        let (sql, params) =
            engine.generate_delete_by_full_row("users", &column_names, &column_values);

        assert_eq!(
            sql,
            "DELETE FROM \"users\" WHERE \"name\" = ? AND \"age\" = ?"
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_generate_delete_by_full_row_with_nulls() {
        let engine = QueryEngine::new();
        let column_names = vec![
            "name".to_string(),
            "middle_name".to_string(),
            "age".to_string(),
        ];
        let column_values = vec![
            crate::Value::String("Alice".to_string()),
            crate::Value::Null,
            crate::Value::Int64(30),
        ];

        let (sql, params) =
            engine.generate_delete_by_full_row("users", &column_names, &column_values);

        assert_eq!(
            sql,
            "DELETE FROM \"users\" WHERE \"name\" = ? AND \"middle_name\" IS NULL AND \"age\" = ?"
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_generate_drop_table() {
        let engine = QueryEngine::new();
        let sql = engine.generate_drop_table("users", false);
        assert_eq!(sql, "DROP TABLE \"users\"");
    }

    #[test]
    fn test_generate_drop_table_if_exists() {
        let engine = QueryEngine::new();
        let sql = engine.generate_drop_table("users", true);
        assert_eq!(sql, "DROP TABLE IF EXISTS \"users\"");
    }

    #[test]
    fn test_generate_drop_table_with_quotes() {
        let engine = QueryEngine::new();
        let sql = engine.generate_drop_table("test\"table", false);
        assert_eq!(sql, "DROP TABLE \"test\"\"table\"");
    }

    #[test]
    fn test_generate_truncate_table() {
        let engine = QueryEngine::new();
        let sql = engine.generate_truncate_table("users");
        assert_eq!(sql, "TRUNCATE TABLE \"users\"");
    }

    #[test]
    fn test_generate_truncate_table_with_quotes() {
        let engine = QueryEngine::new();
        let sql = engine.generate_truncate_table("test\"table");
        assert_eq!(sql, "TRUNCATE TABLE \"test\"\"table\"");
    }

    #[test]
    fn explain_analyze_is_named_after_the_statement_it_runs() {
        let engine = QueryEngine::new();
        for sql in [
            "EXPLAIN ANALYZE DELETE FROM sessions;",
            "EXPLAIN (ANALYZE, BUFFERS) DELETE FROM sessions",
        ] {
            let warning = engine
                .analyze_for_destructive_operations_for_dialect(sql, Some("postgresql"))
                .expect(sql);
            assert_eq!(
                (warning.operation_type, warning.affected_object.as_str()),
                (DestructiveOperationType::DeleteWithoutWhere, "sessions"),
                "{sql}"
            );
        }
        let filtered = engine
            .analyze_for_destructive_operations("EXPLAIN ANALYZE DELETE FROM sessions WHERE id = 1")
            .expect("a filtered delete still runs");
        assert_eq!(filtered.operation_type, DestructiveOperationType::Delete);
        assert!(
            engine
                .analyze_for_destructive_operations("EXPLAIN DELETE FROM sessions")
                .is_none()
        );
    }
}
