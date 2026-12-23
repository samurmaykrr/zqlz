//! Live SQL Server tests: introspection, transactions, identifier quoting and statement
//! classification. Gated on `ZQLZ_IT_MSSQL_URL` (`mssql://user:pass@host:port/scratch_db`); a
//! missing variable skips unless `ZQLZ_IT_REQUIRED` names `mssql`. The scratch database is created
//! when absent, and every object lives in a `zit_*` schema the test drops.

use std::sync::Arc;

use zqlz_core::{
    AgentAccess, Connection, ConnectionConfig, DatabaseDriver, QueryEngine, SqlDecision,
    sql_decision,
};
use zqlz_driver_mssql::MssqlDriver;

fn config_from_url(url: &str, database: Option<&str>) -> ConnectionConfig {
    let parsed = url::Url::parse(url).expect("valid ZQLZ_IT_MSSQL_URL");
    let mut config = ConnectionConfig::new("mssql", "mssql");
    config.host = parsed.host_str().unwrap_or("127.0.0.1").to_string();
    config.port = parsed.port().unwrap_or(1433);
    config.database = database.map(str::to_string);
    config.username = Some(parsed.username().to_string());
    config.password = parsed.password().map(str::to_string);
    config
        .params
        .insert("trust_certificate".to_string(), "true".to_string());
    config
}

async fn connect() -> Option<Arc<dyn Connection>> {
    let Ok(url) = std::env::var("ZQLZ_IT_MSSQL_URL") else {
        let required = std::env::var("ZQLZ_IT_REQUIRED")
            .is_ok_and(|value| value.split(',').any(|entry| entry.trim() == "mssql"));
        assert!(
            !required,
            "mssql is required by ZQLZ_IT_REQUIRED but ZQLZ_IT_MSSQL_URL is not set"
        );
        eprintln!("skipping mssql test: ZQLZ_IT_MSSQL_URL is not set");
        return None;
    };
    let database = url::Url::parse(&url)
        .expect("valid ZQLZ_IT_MSSQL_URL")
        .path()
        .trim_start_matches('/')
        .to_string();
    let driver = MssqlDriver::new();
    let master = driver
        .connect(&config_from_url(&url, Some("master")))
        .await
        .expect("connect to master");
    let quoted = database.replace(']', "]]");
    master
        .execute(
            &format!(
                "IF DB_ID(N'{name}') IS NULL BEGIN TRY CREATE DATABASE [{quoted}] END TRY \
                 BEGIN CATCH IF ERROR_NUMBER() <> 1801 THROW; END CATCH",
                name = database.replace('\'', "''")
            ),
            &[],
        )
        .await
        .expect("create the scratch database");
    Some(
        driver
            .connect(&config_from_url(&url, Some(&database)))
            .await
            .expect("connect to the scratch database"),
    )
}

async fn execute(connection: &dyn Connection, sql: &str) {
    connection
        .execute(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

async fn scalar(connection: &dyn Connection, sql: &str) -> String {
    let result = connection
        .query(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    result.rows[0].values[0].to_string()
}

/// A fresh schema; `drop_schema` removes it with everything in it.
async fn scratch_schema(connection: &dyn Connection, label: &str) -> String {
    let schema = format!(
        "zit_{label}_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    );
    execute(connection, &format!("CREATE SCHEMA [{schema}]")).await;
    schema
}

async fn drop_schema(connection: &dyn Connection, schema: &str) {
    let drops = format!(
        "DECLARE @sql nvarchar(max) = N''; \
         SELECT @sql += N'DROP ' + CASE o.type WHEN 'V' THEN N'VIEW' WHEN 'P' THEN N'PROCEDURE' \
           WHEN 'U' THEN N'TABLE' ELSE N'FUNCTION' END + N' ' + QUOTENAME(s.name) + N'.' + QUOTENAME(o.name) + N'; ' \
         FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id \
         WHERE s.name = N'{schema}' AND o.type IN ('V', 'P', 'FN', 'IF', 'TF') ORDER BY o.type; \
         SELECT @sql += N'ALTER TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N' DROP CONSTRAINT ' + QUOTENAME(f.name) + N'; ' \
         FROM sys.foreign_keys f JOIN sys.tables t ON t.object_id = f.parent_object_id JOIN sys.schemas s ON s.schema_id = t.schema_id \
         WHERE s.name = N'{schema}'; \
         SELECT @sql += N'DROP TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N'; ' \
         FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = N'{schema}'; \
         EXEC sp_executesql @sql; DROP SCHEMA [{schema}];"
    );
    execute(connection, &drops).await;
}

#[tokio::test]
async fn introspects_tables_columns_keys_indexes_views_and_routines() {
    let Some(connection) = connect().await else {
        return;
    };
    let schema = scratch_schema(connection.as_ref(), "intro").await;
    for statement in [
        format!(
            "CREATE TABLE [{schema}].customers (id int IDENTITY(1,1) PRIMARY KEY, email nvarchar(200) NOT NULL CONSTRAINT uq_email UNIQUE, note nvarchar(max) NULL)"
        ),
        format!(
            "CREATE TABLE [{schema}].orders (id bigint NOT NULL, line int NOT NULL, customer_id int NOT NULL REFERENCES [{schema}].customers(id), total decimal(12,2) NOT NULL DEFAULT 0, CONSTRAINT pk_orders PRIMARY KEY (id, line))"
        ),
        format!(
            "CREATE INDEX ix_orders_customer ON [{schema}].orders (customer_id) INCLUDE (total)"
        ),
        format!(
            "CREATE VIEW [{schema}].big_orders AS SELECT id, total FROM [{schema}].orders WHERE total > 100"
        ),
        format!("CREATE PROCEDURE [{schema}].touch @id int AS BEGIN SELECT @id AS id END"),
        format!(
            "CREATE FUNCTION [{schema}].twice (@value int) RETURNS int AS BEGIN RETURN @value * 2 END"
        ),
    ] {
        execute(connection.as_ref(), &statement).await;
    }

    let introspection = connection.as_schema_introspection().expect("introspection");
    let schemas = introspection.list_schemas().await.expect("list schemas");
    assert!(
        schemas.iter().any(|candidate| candidate.name == schema),
        "{schemas:?}"
    );

    let mut tables: Vec<String> = introspection
        .list_tables(Some(&schema))
        .await
        .expect("list tables")
        .into_iter()
        .map(|table| table.name)
        .collect();
    tables.sort();
    assert_eq!(tables, ["customers", "orders"]);

    let columns = introspection
        .get_columns(Some(&schema), "customers")
        .await
        .expect("columns");
    let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    assert_eq!(names, ["id", "email", "note"]);
    assert!(columns[0].is_auto_increment, "{:?}", columns[0]);
    assert!(!columns[1].nullable && columns[2].nullable);

    let primary_key = introspection
        .get_primary_key(Some(&schema), "orders")
        .await
        .expect("primary key")
        .expect("orders has a primary key");
    assert_eq!(primary_key.columns, ["id", "line"]);

    let indexes = introspection
        .get_indexes(Some(&schema), "orders")
        .await
        .expect("indexes");
    let customer_index = indexes
        .iter()
        .find(|index| index.name == "ix_orders_customer")
        .unwrap_or_else(|| panic!("{indexes:?}"));
    assert_eq!(customer_index.columns, ["customer_id"]);
    let unique = introspection
        .get_indexes(Some(&schema), "customers")
        .await
        .expect("customer indexes");
    assert!(
        unique
            .iter()
            .any(|index| index.is_unique && index.columns == ["email"]),
        "{unique:?}"
    );

    let foreign_keys = introspection
        .get_foreign_keys(Some(&schema), "orders")
        .await
        .expect("foreign keys");
    assert_eq!(foreign_keys.len(), 1, "{foreign_keys:?}");
    assert_eq!(foreign_keys[0].referenced_table, "customers");

    let views = introspection
        .list_views(Some(&schema))
        .await
        .expect("views");
    assert_eq!(views.len(), 1, "{views:?}");
    assert_eq!(views[0].name, "big_orders");
    let procedures = introspection
        .list_procedures(Some(&schema))
        .await
        .expect("procedures");
    assert_eq!(
        procedures
            .iter()
            .map(|procedure| procedure.name.as_str())
            .collect::<Vec<_>>(),
        ["touch"]
    );
    let functions = introspection
        .list_functions(Some(&schema))
        .await
        .expect("functions");
    assert_eq!(
        functions
            .iter()
            .map(|function| function.name.as_str())
            .collect::<Vec<_>>(),
        ["twice"]
    );

    let table = introspection
        .get_table(Some(&schema), "orders")
        .await
        .expect("table details");
    assert_eq!(table.columns.len(), 4);

    drop_schema(connection.as_ref(), &schema).await;
}

async fn count(connection: &dyn Connection, table: &str) -> i64 {
    scalar(connection, &format!("SELECT COUNT(*) FROM {table}"))
        .await
        .parse()
        .expect("a count")
}

#[tokio::test]
async fn transactions_commit_roll_back_and_refuse_nesting() {
    let Some(connection) = connect().await else {
        return;
    };
    let connection = connection.as_ref();
    let schema = scratch_schema(connection, "tx").await;
    let table = format!("[{schema}].items");
    execute(
        connection,
        &format!("CREATE TABLE {table} (id int PRIMARY KEY)"),
    )
    .await;

    let transaction = connection.begin_transaction().await.expect("begin");
    transaction
        .execute(&format!("INSERT INTO {table} VALUES (1)"), &[])
        .await
        .expect("insert");
    let nested = connection.begin_transaction().await;
    assert!(
        nested.is_err(),
        "a second begin while one is open was accepted"
    );
    transaction.commit().await.expect("commit");
    assert_eq!(count(connection, &table).await, 1);
    assert_eq!(scalar(connection, "SELECT @@TRANCOUNT").await, "0");

    let transaction = connection.begin_transaction().await.expect("begin");
    transaction
        .execute(&format!("INSERT INTO {table} VALUES (2)"), &[])
        .await
        .expect("insert");
    transaction.rollback().await.expect("rollback");
    assert_eq!(count(connection, &table).await, 1);

    let transaction = connection.begin_transaction().await.expect("begin");
    transaction
        .execute(&format!("INSERT INTO {table} VALUES (3)"), &[])
        .await
        .expect("insert");
    drop(transaction);
    assert_eq!(
        scalar(connection, "SELECT @@TRANCOUNT").await,
        "0",
        "the dropped transaction is still open"
    );
    assert_eq!(count(connection, &table).await, 1);

    // A statement error leaves an SQL Server transaction open and usable.
    let transaction = connection.begin_transaction().await.expect("begin");
    transaction
        .execute(&format!("INSERT INTO {table} VALUES (4)"), &[])
        .await
        .expect("insert");
    let duplicate = transaction
        .execute(&format!("INSERT INTO {table} VALUES (4)"), &[])
        .await;
    assert!(duplicate.is_err());
    transaction
        .commit()
        .await
        .expect("commit after a statement error");
    assert_eq!(count(connection, &table).await, 2);

    // An error that dooms the transaction is reported as itself, not as the server's follow-up
    // "uncommittable transaction"; the commit then refuses and says nothing was committed.
    let transaction = connection.begin_transaction().await.expect("begin");
    transaction
        .execute(&format!("INSERT INTO {table} VALUES (5)"), &[])
        .await
        .expect("insert");
    let message = transaction
        .execute(
            "SET XACT_ABORT ON; BEGIN TRY SELECT CONVERT(int, 'x') END TRY BEGIN CATCH THROW END CATCH",
            &[],
        )
        .await
        .expect_err("the conversion error was swallowed")
        .to_string();
    assert!(message.contains("Conversion failed"), "{message}");
    assert!(!message.contains("Uncommittable"), "{message}");
    let message = transaction
        .commit()
        .await
        .expect_err("a doomed transaction committed")
        .to_string();
    assert!(message.contains("nothing was committed"), "{message}");
    assert_eq!(scalar(connection, "SELECT @@TRANCOUNT").await, "0");
    assert_eq!(count(connection, &table).await, 2);

    // The same when the server rolls the transaction back on its own.
    let transaction = connection.begin_transaction().await.expect("begin");
    transaction
        .execute(&format!("INSERT INTO {table} VALUES (6)"), &[])
        .await
        .expect("insert");
    let message = transaction
        .execute(
            &format!("SET XACT_ABORT ON; INSERT INTO {table} VALUES (6)"),
            &[],
        )
        .await
        .expect_err("a duplicate key was accepted")
        .to_string();
    assert!(message.contains("PRIMARY KEY"), "{message}");
    let message = transaction
        .commit()
        .await
        .expect_err("a transaction the server rolled back committed")
        .to_string();
    assert!(message.contains("nothing was committed"), "{message}");
    assert_eq!(count(connection, &table).await, 2);

    drop_schema(connection, &schema).await;
}

/// A transaction the user opened in an editor (`BEGIN TRANSACTION` as its own statement) stays
/// open on the session, and the app's own `begin_transaction` refuses to nest inside it.
#[tokio::test]
async fn user_transaction_from_an_editor_spans_statements() {
    let Some(connection) = connect().await else {
        return;
    };
    let connection = connection.as_ref();
    let schema = scratch_schema(connection, "usertx").await;
    let table = format!("[{schema}].items");
    execute(
        connection,
        &format!("CREATE TABLE {table} (id int PRIMARY KEY)"),
    )
    .await;

    execute(connection, "BEGIN TRANSACTION").await;
    execute(connection, &format!("INSERT INTO {table} VALUES (1)")).await;
    assert_eq!(scalar(connection, "SELECT @@TRANCOUNT").await, "1");
    assert!(connection.begin_transaction().await.is_err());
    execute(connection, "ROLLBACK TRANSACTION").await;
    assert_eq!(count(connection, &table).await, 0);

    execute(connection, "CREATE TABLE #zit_scratch (id int)").await;
    execute(connection, "INSERT INTO #zit_scratch VALUES (1)").await;
    assert_eq!(
        count(connection, "#zit_scratch").await,
        1,
        "a temp table did not outlive its statement"
    );
    execute(connection, "DROP TABLE #zit_scratch").await;

    drop_schema(connection, &schema).await;
}

#[tokio::test]
async fn identifiers_with_brackets_spaces_and_reserved_words_round_trip() {
    let Some(connection) = connect().await else {
        return;
    };
    let connection = connection.as_ref();
    let schema = scratch_schema(connection, "quote").await;
    let table = "order]s table";
    let quoted_table = format!(
        "{}.{}",
        connection.quote_identifier(&schema),
        connection.quote_identifier(table)
    );
    assert_eq!(connection.quote_identifier(table), "[order]]s table]");
    execute(
        connection,
        &format!(
            "CREATE TABLE {quoted_table} ({} int PRIMARY KEY, {} nvarchar(20), {} int)",
            connection.quote_identifier("select"),
            connection.quote_identifier("we]ird col"),
            connection.quote_identifier("Order"),
        ),
    )
    .await;
    execute(
        connection,
        &format!("INSERT INTO {quoted_table} VALUES (1, N'a', 2)"),
    )
    .await;

    let introspection = connection.as_schema_introspection().expect("introspection");
    let tables = introspection
        .list_tables(Some(&schema))
        .await
        .expect("tables");
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].name, table);
    let columns: Vec<String> = introspection
        .get_columns(Some(&schema), table)
        .await
        .expect("columns")
        .into_iter()
        .map(|column| column.name)
        .collect();
    assert_eq!(columns, ["select", "we]ird col", "Order"]);
    let primary_key = introspection
        .get_primary_key(Some(&schema), table)
        .await
        .expect("primary key")
        .expect("has a key");
    assert_eq!(primary_key.columns, ["select"]);

    let affected = connection
        .update_cell(zqlz_core::CellUpdateRequest {
            table_name: format!("{schema}.{table}"),
            column_name: "we]ird col".to_string(),
            column_type: Some("nvarchar(20)".to_string()),
            row_column_types: Vec::new(),
            new_value: Some(zqlz_core::Value::String("b".to_string())),
            row_identifier: zqlz_core::RowIdentifier::PrimaryKey(vec![(
                "select".to_string(),
                zqlz_core::Value::Int32(1),
            )]),
        })
        .await
        .expect("update through quoted names");
    assert_eq!(affected, 1);
    assert_eq!(
        scalar(
            connection,
            &format!("SELECT [we]]ird col] FROM {quoted_table}")
        )
        .await,
        "b"
    );

    // Row counts of DML sent without parameters, behind a comment or a CTE.
    let counted = connection
        .execute(
            &format!("-- touch\nWITH x AS (SELECT 1 AS one) UPDATE {quoted_table} SET [Order] = 3"),
            &[],
        )
        .await
        .expect("counted update");
    assert_eq!(counted.affected_rows, 1);

    drop_schema(connection, &schema).await;
}

/// What the agent gate decides for T-SQL it sees. Each statement is first run on the server
/// (inside a transaction that is rolled back) to prove it is valid T-SQL.
#[tokio::test]
async fn statement_classification_on_the_mssql_dialect() {
    let Some(connection) = connect().await else {
        return;
    };
    let connection = connection.as_ref();
    let schema = scratch_schema(connection, "classify").await;
    for statement in [
        format!("CREATE TABLE [{schema}].t (id int PRIMARY KEY, v int)"),
        format!("CREATE TABLE [{schema}].u (id int PRIMARY KEY, v int)"),
        format!("CREATE PROCEDURE [{schema}].p AS SELECT 1 AS one"),
        format!("INSERT INTO [{schema}].u VALUES (1, 1)"),
    ] {
        execute(connection, &statement).await;
    }
    // (sql, read-only, destructive)
    let cases = [
        ("SELECT * FROM s.t", true, false),
        ("SELECT TOP 5 * FROM s.t WITH (NOLOCK)", true, false),
        ("SELECT * INTO s.copy FROM s.t", false, false),
        ("EXEC s.p", false, false),
        ("EXECUTE s.p", false, false),
        ("TRUNCATE TABLE s.u", false, true),
        ("DELETE FROM s.u", false, true),
        ("DELETE TOP (1) FROM s.u", false, true),
        ("UPDATE s.u SET v = 2", false, true),
        ("UPDATE s.u SET v = 2 WHERE id = 1", false, false),
        (
            "MERGE s.t AS target USING s.u AS source ON target.id = source.id \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (source.id, source.v);",
            false,
            false,
        ),
        (
            "MERGE s.t AS target USING s.u AS source ON target.id = source.id \
             WHEN MATCHED THEN DELETE;",
            false,
            true,
        ),
        ("DROP TABLE s.u", false, true),
        (
            "WITH x AS (SELECT id FROM s.t) SELECT * FROM x",
            true,
            false,
        ),
        ("SELECT 1; DELETE FROM s.u", false, true),
        ("DECLARE @n int = 1; SELECT @n", true, false),
    ]
    .map(|(sql, read_only, destructive)| {
        (
            sql.replace("s.", &format!("[{schema}].")),
            read_only,
            destructive,
        )
    });

    let engine = QueryEngine::new();
    let mut failures = Vec::new();
    for (sql, read_only, destructive) in &cases {
        let transaction = connection.begin_transaction().await.expect("begin");
        if let Err(error) = transaction.execute(sql, &[]).await {
            failures.push(format!("server rejects {sql}: {error}"));
        }
        transaction.rollback().await.expect("rollback");
        let decision = sql_decision(AgentAccess::ReadOnly, Some("mssql"), sql);
        if (decision == SqlDecision::Run) != *read_only {
            failures.push(format!(
                "read-only={}, expected {read_only}: {sql}",
                decision == SqlDecision::Run
            ));
        }
        let flagged = engine
            .analyze_for_destructive_operations_for_dialect(sql, Some("mssql"))
            .is_some();
        if flagged != *destructive {
            failures.push(format!(
                "destructive={flagged}, expected {destructive}: {sql}"
            ));
        }
    }
    // Not valid on every server (xp_cmdshell is off, BULK INSERT needs a file, GO is a client
    // separator), so only the classification is checked.
    for (sql, read_only) in [
        ("EXEC xp_cmdshell 'dir'", false),
        ("BULK INSERT s.t FROM '/tmp/zit.csv'", false),
        ("SELECT 1\nGO\nDELETE FROM s.u\nGO", false),
        (
            "SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;', 'SELECT 1')",
            false,
        ),
    ] {
        let decision = sql_decision(AgentAccess::ReadOnly, Some("mssql"), sql);
        if (decision == SqlDecision::Run) != read_only {
            failures.push(format!(
                "read-only={}, expected {read_only}: {sql}",
                decision == SqlDecision::Run
            ));
        }
    }
    drop_schema(connection, &schema).await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn dml_reports_its_row_count_under_session_nocount_on() {
    let Some(connection) = connect().await else {
        return;
    };
    let connection = connection.as_ref();
    let schema = scratch_schema(connection, "nocount").await;
    let table = format!("[{schema}].items");
    execute(
        connection,
        &format!("CREATE TABLE {table} (id int PRIMARY KEY, name nvarchar(20)); INSERT INTO {table} VALUES (1, N'a')"),
    )
    .await;
    execute(connection, "SET NOCOUNT ON").await;

    let plain = connection
        .execute(&format!("UPDATE {table} SET name = N'b' WHERE id = 1"), &[])
        .await
        .expect("update");
    assert_eq!(plain.affected_rows, 1);
    let bound = connection
        .execute(
            &format!("UPDATE {table} SET name = @P1 WHERE id = @P2"),
            &[
                zqlz_core::Value::String("c".to_string()),
                zqlz_core::Value::Int32(1),
            ],
        )
        .await
        .expect("bound update");
    assert_eq!(bound.affected_rows, 1);
    assert_eq!(scalar(connection, "SELECT @@OPTIONS & 512").await, "512");

    execute(connection, "SET NOCOUNT OFF").await;
    drop_schema(connection, &schema).await;
}
