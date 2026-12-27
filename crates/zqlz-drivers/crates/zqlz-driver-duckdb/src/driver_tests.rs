//! Unit tests for DuckDB driver

use super::*;
use std::sync::Arc;
use zqlz_core::{
    Connection, ConnectionConfig, DatabaseDriver, HighlightQueryLanguage,
    ParameterPlaceholderCapability, TreeSitterGrammar, Value,
    syntax_driver_capabilities_from_bundle,
};

#[test]
fn test_duckdb_driver_id() {
    let driver = DuckDbDriver::new();
    assert_eq!(driver.id(), "duckdb");
}

#[test]
fn test_duckdb_driver_name() {
    let driver = DuckDbDriver::new();
    assert_eq!(driver.name(), "duckdb");
    assert_eq!(driver.display_name(), "DuckDB");
}

#[test]
fn test_duckdb_default_port() {
    let driver = DuckDbDriver::new();
    // DuckDB is file-based, no network port
    assert_eq!(driver.default_port(), None);
}

#[test]
fn test_duckdb_capabilities() {
    let driver = DuckDbDriver::new();
    let caps = driver.capabilities();

    assert!(caps.supports_transactions);
    assert!(!caps.supports_savepoints); // Not implemented by DuckDB
    assert!(caps.supports_prepared_statements);
    assert!(caps.supports_multiple_statements);
    assert!(caps.supports_returning);
    assert!(caps.supports_upsert);
    assert!(caps.supports_window_functions);
    assert!(caps.supports_cte);
    assert!(caps.supports_json);
    assert!(caps.supports_schemas);
    assert!(caps.supports_multiple_databases); // ATTACH
    assert!(caps.supports_explain);
    assert!(caps.supports_foreign_keys);
    assert!(caps.supports_views);
    assert!(!caps.supports_stored_procedures); // DuckDB doesn't support stored procedures
    assert!(caps.supports_triggers); // Since DuckDB 2.0
    assert!(!caps.supports_ssl); // File-based
    assert_eq!(caps.max_identifier_length, None);
}

#[test]
fn test_duckdb_dialect_info() {
    let driver = DuckDbDriver::new();
    let dialect = driver.dialect_info();

    assert_eq!(dialect.id.as_ref(), "duckdb");
    assert_eq!(dialect.display_name.as_ref(), "DuckDB SQL");
    assert_eq!(dialect.identifier_quote, '"');
    assert_eq!(dialect.string_quote, '\'');
    assert!(!dialect.case_sensitive_identifiers);
    assert_eq!(dialect.statement_terminator, ';');
}

#[test]
fn duckdb_dialect_bundle_owns_editor_syntax_capabilities() {
    let driver = DuckDbDriver::new();
    let bundle = driver
        .dialect_bundle()
        .expect("DuckDB driver should expose dialect bundle");
    let capabilities = syntax_driver_capabilities_from_bundle(bundle);

    assert_eq!(capabilities.profile, "duckdb");
    assert_eq!(capabilities.tree_sitter_grammar, TreeSitterGrammar::Sql);
    assert_eq!(
        capabilities.highlight_query_language,
        HighlightQueryLanguage::PostgreSql
    );
    assert_eq!(
        capabilities.parameter_placeholders,
        ParameterPlaceholderCapability::sql(true)
    );
    assert!(capabilities.sql_overlays);
    assert!(!capabilities.dollar_quoted_strings);
    assert!(!capabilities.command_syntax);
    assert!(!capabilities.document_syntax);
}

#[test]
fn test_duckdb_keywords() {
    let driver = DuckDbDriver::new();
    let dialect = driver.dialect_info();

    let keyword_names: Vec<&str> = dialect.keyword_names().collect();

    // Standard SQL keywords
    assert!(keyword_names.contains(&"SELECT"));
    assert!(keyword_names.contains(&"FROM"));
    assert!(keyword_names.contains(&"WHERE"));
    assert!(keyword_names.contains(&"JOIN"));

    // DuckDB specific keywords
    assert!(keyword_names.contains(&"PIVOT")); // DuckDB pivot
    assert!(keyword_names.contains(&"UNPIVOT")); // DuckDB unpivot
    assert!(keyword_names.contains(&"SUMMARIZE")); // DuckDB statistics
    assert!(keyword_names.contains(&"ATTACH")); // DuckDB attach database
    assert!(keyword_names.contains(&"PRAGMA")); // DuckDB configuration
    assert!(keyword_names.contains(&"INSTALL")); // DuckDB extension install
    assert!(keyword_names.contains(&"SAMPLE")); // DuckDB sampling
    assert!(keyword_names.contains(&"QUALIFY")); // Window function filtering
}

#[test]
fn test_duckdb_functions() {
    let driver = DuckDbDriver::new();
    let dialect = driver.dialect_info();

    let function_names: Vec<&str> = dialect.function_names().collect();

    // Standard SQL functions
    assert!(function_names.contains(&"COUNT"));
    assert!(function_names.contains(&"SUM"));
    assert!(function_names.contains(&"AVG"));
    assert!(function_names.contains(&"MIN"));
    assert!(function_names.contains(&"MAX"));

    // Window functions
    assert!(function_names.contains(&"ROW_NUMBER"));
    assert!(function_names.contains(&"RANK"));
    assert!(function_names.contains(&"LAG"));
    assert!(function_names.contains(&"LEAD"));

    // DuckDB specific aggregate functions
    assert!(function_names.contains(&"FIRST"));
    assert!(function_names.contains(&"LAST"));
    assert!(function_names.contains(&"MEDIAN"));
    assert!(function_names.contains(&"MODE"));
    assert!(function_names.contains(&"APPROX_COUNT_DISTINCT"));
    assert!(function_names.contains(&"LIST"));
    assert!(function_names.contains(&"HISTOGRAM"));

    // DuckDB table functions
    assert!(function_names.contains(&"READ_CSV"));
    assert!(function_names.contains(&"READ_PARQUET"));
    assert!(function_names.contains(&"READ_JSON"));

    // JSON functions
    assert!(function_names.contains(&"JSON_EXTRACT"));
    assert!(function_names.contains(&"JSON_KEYS"));

    // List functions
    assert!(function_names.contains(&"UNNEST"));
    assert!(function_names.contains(&"LIST_VALUE"));
}

#[test]
fn test_duckdb_data_types() {
    let driver = DuckDbDriver::new();
    let dialect = driver.dialect_info();

    let type_names: Vec<&str> = dialect.data_type_names().collect();

    // Integer types
    assert!(type_names.contains(&"INTEGER"));
    assert!(type_names.contains(&"BIGINT"));
    assert!(type_names.contains(&"HUGEINT")); // DuckDB 128-bit integer
    assert!(type_names.contains(&"UTINYINT")); // DuckDB unsigned types
    assert!(type_names.contains(&"UBIGINT"));

    // String types
    assert!(type_names.contains(&"VARCHAR"));
    assert!(type_names.contains(&"TEXT"));
    assert!(type_names.contains(&"STRING")); // DuckDB alias

    // Date/time types
    assert!(type_names.contains(&"TIMESTAMP"));
    assert!(type_names.contains(&"TIMESTAMPTZ"));
    assert!(type_names.contains(&"INTERVAL"));

    // Complex types (DuckDB specific)
    assert!(type_names.contains(&"LIST"));
    assert!(type_names.contains(&"STRUCT"));
    assert!(type_names.contains(&"MAP"));
    assert!(type_names.contains(&"UNION"));

    // JSON
    assert!(type_names.contains(&"JSON"));

    // UUID
    assert!(type_names.contains(&"UUID"));
}

#[test]
fn test_duckdb_explain_config() {
    let driver = DuckDbDriver::new();
    let dialect = driver.dialect_info();
    let explain = &dialect.explain_config;

    assert!(explain.explain_format.contains("EXPLAIN"));
    assert!(explain.query_plan_format.is_some());
    assert!(explain.analyze_format.is_some());

    let formatted = explain.format_explain("SELECT 1");
    assert!(formatted.contains("SELECT 1"));
    assert!(formatted.contains("EXPLAIN"));
}

#[test]
fn test_duckdb_connection_string() {
    let driver = DuckDbDriver::new();

    let mut config = ConnectionConfig::new("duckdb", "Test Connection");
    config.database = Some("/path/to/test.duckdb".to_string());

    let conn_str = driver.build_connection_string(&config);
    assert_eq!(conn_str, "/path/to/test.duckdb");
}

#[test]
fn test_duckdb_memory_connection_string() {
    let driver = DuckDbDriver::new();

    let config = ConnectionConfig::new("duckdb", "Memory Database");
    // No database path means in-memory

    let conn_str = driver.build_connection_string(&config);
    assert_eq!(conn_str, ":memory:");
}

#[test]
fn test_duckdb_connection_string_from_path_param() {
    let driver = DuckDbDriver::new();

    let config = ConnectionConfig::new("duckdb", "Test Connection")
        .with_param("path", "/data/analytics.duckdb");

    let conn_str = driver.build_connection_string(&config);
    assert_eq!(conn_str, "/data/analytics.duckdb");
}

#[test]
fn test_duckdb_aggregate_functions() {
    let driver = DuckDbDriver::new();
    let dialect = driver.dialect_info();

    assert!(dialect.is_aggregate_function("COUNT"));
    assert!(dialect.is_aggregate_function("SUM"));
    assert!(dialect.is_aggregate_function("AVG"));
    assert!(dialect.is_aggregate_function("MIN"));
    assert!(dialect.is_aggregate_function("MAX"));
    assert!(dialect.is_aggregate_function("STRING_AGG"));
    assert!(dialect.is_aggregate_function("FIRST")); // DuckDB specific
    assert!(dialect.is_aggregate_function("LAST")); // DuckDB specific
    assert!(dialect.is_aggregate_function("MEDIAN")); // DuckDB specific
    assert!(dialect.is_aggregate_function("LIST")); // DuckDB specific
    assert!(!dialect.is_aggregate_function("LENGTH"));
    assert!(!dialect.is_aggregate_function("NOW"));
}

#[test]
fn test_duckdb_version() {
    let driver = DuckDbDriver::new();
    assert_eq!(driver.version(), env!("CARGO_PKG_VERSION"));
}

#[test]
fn test_duckdb_icon_name() {
    let driver = DuckDbDriver::new();
    assert_eq!(driver.icon_name(), "duckdb");
}

#[test]
fn test_duckdb_connection_string_help() {
    let driver = DuckDbDriver::new();
    let help = driver.connection_string_help();
    assert!(help.contains("memory"));
    assert!(help.contains(".duckdb"));
}

#[test]
fn test_duckdb_connection_is_memory() {
    let conn = DuckDbConnection::new(
        duckdb::Connection::open_in_memory().unwrap(),
        ":memory:".to_string(),
    );
    assert!(conn.is_memory());
    assert_eq!(conn.path(), ":memory:");
}

#[test]
fn test_duckdb_connection_not_memory() {
    // Create a temp file path (don't actually open it)
    let conn = DuckDbConnection::new(
        duckdb::Connection::open_in_memory().unwrap(),
        "/tmp/test.duckdb".to_string(),
    );
    assert!(!conn.is_memory());
    assert_eq!(conn.path(), "/tmp/test.duckdb");
}

#[test]
fn test_duckdb_default_driver() {
    let driver = DuckDbDriver;
    assert_eq!(driver.id(), "duckdb");
}

#[tokio::test]
async fn test_duckdb_connect_memory() {
    let driver = DuckDbDriver::new();
    let config = ConnectionConfig::new("duckdb", "Memory Test");

    let result = driver.connect(&config).await;
    assert!(result.is_ok(), "Should connect to in-memory database");
}

#[tokio::test]
async fn test_duckdb_test_connection() {
    let driver = DuckDbDriver::new();
    let config = ConnectionConfig::new("duckdb", "Test Connection");

    let result = driver.test_connection(&config).await;
    assert!(result.is_ok(), "Should test connection successfully");
}

#[tokio::test]
async fn test_duckdb_execute_query() {
    let driver = DuckDbDriver::new();
    let config = ConnectionConfig::new("duckdb", "Test");

    let conn = driver.connect(&config).await.unwrap();

    // Create a table
    let result = conn
        .execute("CREATE TABLE test_table (id INTEGER, name VARCHAR)", &[])
        .await;
    assert!(result.is_ok());

    // Insert a row
    let result = conn
        .execute("INSERT INTO test_table VALUES (1, 'test')", &[])
        .await;
    assert!(result.is_ok());
    assert_eq!(result.unwrap().affected_rows, 1);

    // Query the table
    let result = conn.query("SELECT * FROM test_table", &[]).await;
    assert!(result.is_ok());

    let query_result = result.unwrap();
    assert_eq!(query_result.columns.len(), 2);
    assert_eq!(query_result.columns[0].name, "id");
    assert_eq!(query_result.columns[1].name, "name");
}

#[tokio::test]
async fn test_duckdb_reads_temporal_and_nested_values_by_type() {
    use zqlz_core::Value;

    let driver = DuckDbDriver::new();
    let conn = driver
        .connect(&ConnectionConfig::new("duckdb", "Test"))
        .await
        .unwrap();
    let result = conn
        .query(
            "SELECT TIMESTAMP '2026-04-01 08:30:00' AS ts,
                    TIMESTAMPTZ '2026-04-01 08:30:00+00' AS tstz,
                    DATE '2026-04-01' AS d,
                    12.50::DECIMAL(12, 2) AS amount,
                    INTERVAL 30 DAY AS trial,
                    {'city': 'London', 'n': 3} AS address,
                    ['vip', 'beta'] AS tags,
                    MAP {'theme': 'dark'} AS prefs",
            &[],
        )
        .await
        .unwrap();
    let row = &result.rows[0].values;
    let at = chrono::NaiveDate::from_ymd_opt(2026, 4, 1)
        .unwrap()
        .and_hms_opt(8, 30, 0)
        .unwrap();
    assert_eq!(row[0], Value::DateTime(at));
    assert_eq!(row[1], Value::DateTimeUtc(at.and_utc()));
    assert_eq!(row[2], Value::Date(at.date()));
    assert_eq!(row[3], Value::Decimal("12.50".to_string()));
    assert_eq!(row[4], Value::String("30 days".to_string()));
    assert_eq!(
        row[5],
        Value::Json(serde_json::json!({"city": "London", "n": 3}))
    );
    assert_eq!(
        row[6],
        Value::Array(vec![
            Value::String("vip".into()),
            Value::String("beta".into())
        ])
    );
    assert_eq!(row[7], Value::Json(serde_json::json!({"theme": "dark"})));
}

async fn memory_with_rows() -> Arc<dyn Connection> {
    let connection = DuckDbDriver::new()
        .connect(&ConnectionConfig::new("duckdb", "Transactions"))
        .await
        .expect("connect");
    for statement in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, note VARCHAR)",
        "INSERT INTO t VALUES (1, NULL)",
    ] {
        connection.execute(statement, &[]).await.expect(statement);
    }
    connection
}

async fn row_count(connection: &Arc<dyn Connection>) -> Option<i64> {
    let result = connection
        .query("SELECT count(*) FROM t", &[])
        .await
        .expect("count");
    result
        .rows
        .first()
        .and_then(|row| row.get(0))
        .and_then(Value::as_i64)
}

#[tokio::test]
async fn transactions_commit_and_roll_back_writes_made_on_the_connection() {
    let connection = memory_with_rows().await;

    let transaction = connection.begin_transaction().await.expect("begin");
    connection
        .execute("INSERT INTO t VALUES (2, 'b')", &[])
        .await
        .expect("insert");
    transaction.rollback().await.expect("rollback");
    assert_eq!(row_count(&connection).await, Some(1));

    let transaction = connection.begin_transaction().await.expect("begin");
    connection
        .execute("INSERT INTO t VALUES (2, 'b')", &[])
        .await
        .expect("insert");
    transaction.commit().await.expect("commit");
    assert_eq!(row_count(&connection).await, Some(2));

    let abandoned = connection.begin_transaction().await.expect("begin");
    connection
        .execute("INSERT INTO t VALUES (3, 'c')", &[])
        .await
        .expect("insert");
    drop(abandoned);
    assert_eq!(row_count(&connection).await, Some(2));
}

#[tokio::test]
async fn update_cell_matches_null_identifying_values_with_is_null() {
    let connection = memory_with_rows().await;
    let affected = connection
        .update_cell(zqlz_core::CellUpdateRequest {
            table_name: "t".to_string(),
            column_name: "note".to_string(),
            column_type: Some("VARCHAR".to_string()),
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

/// The first row of `sql` on `connection`.
async fn first_row(connection: &Arc<dyn Connection>, sql: &str) -> Vec<Value> {
    let result = connection.query(sql, &[]).await.expect(sql);
    result.rows.into_iter().next().expect("a row").values
}

async fn memory() -> Arc<dyn Connection> {
    DuckDbDriver::new()
        .connect(&ConnectionConfig::new("duckdb", "Test"))
        .await
        .expect("connect")
}

#[tokio::test]
async fn every_type_of_the_engine_can_be_read() {
    let connection = memory().await;
    // DuckDB's own table with a column of each type, holding its extremes and a null.
    let result = connection
        .query("SELECT * FROM test_all_types()", &[])
        .await
        .expect("all types");
    assert_eq!(result.rows.len(), 3);
    for (column, value) in result.columns.iter().zip(&result.rows[2].values) {
        assert!(value.is_null(), "{} should be null", column.name);
    }
    for (column, value) in result.columns.iter().zip(&result.rows[0].values) {
        assert!(!value.is_null(), "{} should have a value", column.name);
    }
}

#[tokio::test]
async fn values_without_a_rust_type_read_as_duckdb_writes_them() {
    let connection = memory().await;
    let row = first_row(
        &connection,
        "SELECT '10110'::BIT AS bits,
                170141183460469231731687303715884105727::HUGEINT AS huge,
                340282366920938463463374607431768211455::UHUGEINT AS uhuge,
                12345678901234567890123456789012345678901234567890::BIGNUM AS big,
                union_value(n := 5) AS choice,
                [1, 2, 3]::INTEGER[3] AS fixed,
                'infinity'::TIMESTAMP AS never,
                TIME '10:20:30' AS t,
                '{\"a\": [1, 2]}'::JSON AS j,
                'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID AS u,
                INTERVAL '1 year 2 months 3 days 04:05:06.5' AS i,
                '\\xAA'::BLOB AS b,
                {'a': 1}::VARIANT AS v",
    )
    .await;
    assert_eq!(row[0], Value::String("10110".into()));
    assert_eq!(
        row[1].to_string(),
        "170141183460469231731687303715884105727"
    );
    assert_eq!(
        row[2].to_string(),
        "340282366920938463463374607431768211455"
    );
    assert_eq!(
        row[3].to_string(),
        "12345678901234567890123456789012345678901234567890"
    );
    assert_eq!(row[6], Value::String("infinity".into()));
    // Kept as written: parsing it would reorder keys and round large numbers.
    assert_eq!(row[8], Value::String(r#"{"a": [1, 2]}"#.into()));
    assert!(matches!(row[9], Value::Uuid(_)), "{:?}", row[9]);
    assert_eq!(
        row[10],
        Value::String("1 year 2 months 3 days 04:05:06.5".into())
    );
    assert_eq!(row[11], Value::Bytes(vec![0xAA]));
    for (index, value) in row.iter().enumerate() {
        assert!(!value.is_null(), "column {index} is null");
    }
}

#[tokio::test]
async fn statements_with_parameters_bind_and_describe() {
    let connection = memory().await;
    connection
        .execute("CREATE TABLE p (id INTEGER, tags VARCHAR[], bits BIT)", &[])
        .await
        .expect("create");
    let result = connection
        .query(
            "INSERT INTO p VALUES (?, ['a'], '101'::BIT) RETURNING *",
            &[Value::Int64(7)],
        )
        .await
        .expect("returning");
    assert_eq!(
        result.rows.len(),
        1,
        "a converted column must not run twice"
    );
    assert_eq!(result.columns[2].name, "bits");
    assert_eq!(result.rows[0].values[0].to_string(), "7");
    assert_eq!(result.rows[0].values[2], Value::String("101".into()));
    let count = first_row(&connection, "SELECT count(*) FROM p").await;
    assert_eq!(count[0].as_i64(), Some(1));
}

#[tokio::test]
async fn cancel_stops_a_running_query() {
    let connection = memory().await;
    let handle = connection.cancel_handle().expect("cancel handle");
    let running = {
        let connection = connection.clone();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(connection.query(
                    "SELECT sum(a.range * b.range) FROM range(10000000) a, range(1000000) b",
                    &[],
                ))
        })
    };
    // Pressed until it lands, since the query may not have started at the first press.
    while !running.is_finished() {
        handle.cancel();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let error = running.join().expect("thread").expect_err("cancelled");
    assert!(
        matches!(error, zqlz_core::ZqlzError::Cancelled),
        "{error:?}"
    );
    // The connection still works.
    first_row(&connection, "SELECT 1").await;
}

#[tokio::test]
async fn options_open_encrypted_files_and_attach_others() {
    let folder = std::env::temp_dir().join(format!("zqlz-duckdb-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&folder).expect("folder");
    let path = |name: &str| folder.join(name).display().to_string();
    let config = |name: &str, params: &[(&str, &str)]| {
        params.iter().fold(
            ConnectionConfig::new("duckdb", "Options").with_param("path", path(name)),
            |config, (key, value)| config.with_param(key, *value),
        )
    };
    let driver = DuckDbDriver::new();

    let secret = driver
        .connect(&config("secret.duckdb", &[("encryption_key", "pass")]))
        .await
        .expect("create encrypted");
    let twice = driver
        .connect(&config("secret.duckdb", &[("encryption_key", "pass")]))
        .await
        .expect("second connection");
    assert!(
        driver
            .connect(&config("secret.duckdb", &[("encryption_key", "wrong")]))
            .await
            .is_err()
    );
    secret
        .execute("CREATE TABLE t AS SELECT 42 AS a", &[])
        .await
        .expect("write");
    assert_eq!(
        first_row(&twice, "SELECT a FROM t").await[0].as_i64(),
        Some(42)
    );
    drop((secret, twice));

    assert!(
        driver.connect(&config("secret.duckdb", &[])).await.is_err(),
        "an encrypted file must not open without its key"
    );

    let main_config = config(
        "main.duckdb",
        &[
            ("attach", &format!("extra={}", path("extra.duckdb"))),
            ("threads", "2"),
            ("memory_limit", "500MB"),
            (
                "init_commands",
                "CREATE TABLE IF NOT EXISTS seeded (a INTEGER); SET VARIABLE x = 5",
            ),
        ],
    );
    let main = driver
        .connect(&main_config)
        .await
        .expect("open with options");
    assert_eq!(
        first_row(&main, "SELECT current_setting('threads'), getvariable('x')").await[1].as_i64(),
        Some(5)
    );
    main.execute("CREATE TABLE extra.main.e (id INTEGER)", &[])
        .await
        .expect("write to attached");
    let tables: Vec<String> = main
        .as_schema_introspection()
        .expect("introspection")
        .list_tables(None)
        .await
        .expect("tables")
        .into_iter()
        .map(|table| table.name)
        .collect();
    assert_eq!(tables, ["seeded", "extra.main.e"]);

    let again = driver.connect(&main_config).await.expect("open again");
    first_row(&again, "SELECT count(*) FROM extra.main.e").await;

    drop((main, again));
    std::fs::remove_dir_all(&folder).expect("clean up");
}

#[tokio::test]
async fn cells_of_nested_types_are_edited_by_type() {
    let connection = memory().await;
    connection
        .execute(
            "CREATE TABLE n (id INTEGER PRIMARY KEY, l INTEGER[], s STRUCT(a INTEGER, b VARCHAR),
                             m MAP(VARCHAR, INTEGER), j JSON, d DECIMAL(10, 2), i INTERVAL, b BIT,
                             v VARIANT)",
            &[],
        )
        .await
        .expect("create");
    connection
        .execute("INSERT INTO n (id) VALUES (1)", &[])
        .await
        .expect("insert");
    for (column, data_type, value, expected) in [
        (
            "l",
            "INTEGER[]",
            Value::Json(serde_json::json!([1, 2])),
            "[1, 2]",
        ),
        (
            "s",
            "STRUCT(a INTEGER, b VARCHAR)",
            Value::Json(serde_json::json!({"a": 1, "b": "x"})),
            "{'a': 1, 'b': x}",
        ),
        (
            "m",
            "MAP(VARCHAR, INTEGER)",
            Value::Json(serde_json::json!({"k": 9})),
            "{k=9}",
        ),
        (
            "j",
            "JSON",
            Value::Json(serde_json::json!({"k": [1]})),
            "{\"k\":[1]}",
        ),
        ("d", "DECIMAL(10,2)", Value::String("12.50".into()), "12.50"),
        ("i", "INTERVAL", Value::String("3 days".into()), "3 days"),
        ("b", "BIT", Value::String("1010".into()), "1010"),
        (
            "v",
            "VARIANT",
            Value::Json(serde_json::json!({"a": 1})),
            "{'a': 1}",
        ),
    ] {
        let affected = connection
            .update_cell(zqlz_core::CellUpdateRequest {
                table_name: "n".to_string(),
                column_name: column.to_string(),
                column_type: Some(data_type.to_string()),
                row_column_types: Vec::new(),
                new_value: Some(value),
                row_identifier: zqlz_core::RowIdentifier::PrimaryKey(vec![(
                    "id".to_string(),
                    Value::Int64(1),
                )]),
            })
            .await
            .unwrap_or_else(|error| panic!("{column}: {error}"));
        assert_eq!(affected, 1, "{column}");
        let text = first_row(&connection, &format!("SELECT {column}::VARCHAR FROM n")).await;
        assert_eq!(text[0], Value::String(expected.into()), "{column}");
    }
}

#[test]
fn completions_match_the_functions_of_the_bundled_engine() {
    let connection = duckdb::Connection::open_in_memory().expect("open");
    let mut statement = connection
        .prepare(
            "SELECT DISTINCT upper(function_name) FROM duckdb_functions()
             WHERE internal AND regexp_matches(function_name, '^[a-zA-Z][a-zA-Z_0-9]*$')
               AND NOT regexp_matches(function_name, '^(icu_)?collate_|^test_|^python_|^arrow_scan|^pandas_scan')",
        )
        .expect("prepare");
    let engine: std::collections::BTreeSet<String> = statement
        .query_map([], |row| row.get(0))
        .expect("query")
        .collect::<duckdb::Result<_>>()
        .expect("names");
    let dialect = duckdb_dialect();
    let offered: std::collections::BTreeSet<String> = dialect
        .function_names()
        .map(str::to_ascii_uppercase)
        .collect();
    let missing: Vec<_> = engine.difference(&offered).collect();
    assert!(missing.is_empty(), "not offered: {missing:?}");
}

#[tokio::test]
async fn a_plan_with_measurements_is_parsed() {
    let connection = memory().await;
    connection
        .execute("CREATE TABLE t AS SELECT range AS id FROM range(1000)", &[])
        .await
        .expect("create");
    let config = connection.explain_config();
    let sql =
        "SELECT a.id, count(*) FROM t a JOIN t b ON a.id = b.id WHERE a.id > 10 GROUP BY a.id";
    for format in [
        config.query_plan_format.as_ref().expect("plan format"),
        config.analyze_format.as_ref().expect("analyze format"),
    ] {
        let result = connection
            .query(&format.replace("{sql}", sql), &[])
            .await
            .expect("explain");
        parse_duckdb_explain_result(&result)
            .unwrap_or_else(|| panic!("no plan in {:?}", result.rows));
    }
}

#[tokio::test]
async fn connections_to_one_file_share_its_database() {
    let folder = std::env::temp_dir().join(format!("zqlz-duckdb-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&folder).expect("folder");
    let config = ConnectionConfig::new("duckdb", "Shared")
        .with_param("path", folder.join("shared.duckdb").display().to_string());
    let driver = DuckDbDriver::new();
    let first = driver.connect(&config).await.expect("first");
    let second = driver.connect(&config).await.expect("second");
    for (writer, reader, id) in [(&first, &second, 1), (&second, &first, 2)] {
        writer
            .execute("CREATE TABLE IF NOT EXISTS t (id INTEGER)", &[])
            .await
            .expect("create");
        writer
            .execute(&format!("INSERT INTO t VALUES ({id})"), &[])
            .await
            .expect("insert");
        assert_eq!(row_count(reader).await, Some(id));
    }

    // An agent's session sees the same rows but cannot change them, whatever it sends.
    let agent = driver
        .connect(
            &config
                .clone()
                .with_param(zqlz_core::READ_ONLY_SESSION_PARAM, "true"),
        )
        .await
        .expect("read-only session");
    assert_eq!(row_count(&agent).await, Some(2));
    let transaction = agent.begin_transaction().await.expect("begin");
    for write in [
        "DELETE FROM t",
        "COMMIT; DELETE FROM t",
        "/* */ rollback; DELETE FROM t",
        "WITH gone AS (DELETE FROM t RETURNING id) SELECT * FROM gone",
        "EXPLAIN ANALYZE DELETE FROM t",
        "SELECT 1; DROP TABLE t",
        "PREPARE gone AS DELETE FROM t; EXECUTE gone",
    ] {
        assert!(agent.query(write, &[]).await.is_err(), "{write}");
    }
    transaction.rollback().await.expect("rollback");
    for write in ["DELETE FROM t", "SELECT 1; COMMIT; DELETE FROM t"] {
        assert!(agent.execute(write, &[]).await.is_err(), "{write}");
    }
    assert_eq!(row_count(&first).await, Some(2));

    // Attaching the open file elsewhere would open it a second time.
    let attaching = ConnectionConfig::new("duckdb", "Attaching")
        .with_param("attach", folder.join("shared.duckdb").display().to_string());
    assert!(driver.connect(&attaching).await.is_err());

    drop((first, second, agent));
    let alone = ConnectionConfig::new("duckdb", "Read only")
        .with_param("path", folder.join("shared.duckdb").display().to_string())
        .with_param("access_mode", "read_only");
    let reader = driver.connect(&alone).await.expect("read-only file");
    assert_eq!(row_count(&reader).await, Some(2));
    assert!(reader.execute("DELETE FROM t", &[]).await.is_err());
    drop(reader);
    std::fs::remove_dir_all(&folder).expect("clean up");
}
