use crate::{DuckDbConnection, forms, names, panel};
use zqlz_core::{
    Connection, DatabaseObject, ObjectFormDdlRequest, ObjectFormMode, ObjectFormSpecRequest,
    ObjectFormValue, ObjectType, ObjectsPanelObjectRef, SchemaIntrospection,
};

fn form_values(
    entries: &[(&str, ObjectFormValue)],
) -> std::collections::BTreeMap<String, ObjectFormValue> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_string(), value.clone()))
        .collect()
}

#[test]
fn duckdb_manifest_exposes_core_kinds_and_forms() {
    let manifest = panel::manifest();
    manifest.validate().expect("valid manifest");
    let kind_ids: Vec<&str> = manifest
        .object_kinds
        .iter()
        .map(|kind| kind.id.as_str())
        .collect();
    assert!(kind_ids.contains(&"schema"));
    assert!(kind_ids.contains(&"table"));
    assert!(kind_ids.contains(&"view"));
    assert!(kind_ids.contains(&"sequence"));
    assert!(
        manifest
            .toolbar_actions
            .iter()
            .any(|action| action.object_form.is_some())
    );
}

#[test]
fn duckdb_identifier_quoting_escapes_quotes() {
    assert_eq!(names::quote("a\"b"), "\"a\"\"b\"");
}

#[test]
fn duckdb_view_form_generates_qualified_view() {
    let ddl = forms::ddl(&ObjectFormDdlRequest {
        kind_id: "view".to_string(),
        mode: ObjectFormMode::Create,
        object_ref: None,
        values: form_values(&[
            ("schema", ObjectFormValue::String("main".to_string())),
            ("name", ObjectFormValue::String("active_orders".to_string())),
            (
                "query",
                ObjectFormValue::String("SELECT 1 AS id".to_string()),
            ),
        ]),
    })
    .expect("ddl");

    assert_eq!(
        ddl,
        vec!["CREATE VIEW \"main\".\"active_orders\" AS SELECT 1 AS id"]
    );
}

#[test]
fn duckdb_drop_form_requires_confirmation() {
    let error = forms::ddl(&ObjectFormDdlRequest {
        kind_id: "view".to_string(),
        mode: ObjectFormMode::Drop,
        object_ref: None,
        values: form_values(&[
            ("schema", ObjectFormValue::String("main".to_string())),
            ("name", ObjectFormValue::String("active_orders".to_string())),
        ]),
    })
    .expect_err("confirmation required");

    assert!(error.to_string().contains("Drop confirmation"));
}

#[tokio::test]
async fn duckdb_satisfies_schema_contract_in_memory() {
    use zqlz_core::ForeignKeyAction;
    use zqlz_schema_engine::contract::{ContractExpectations, run_schema_contract};

    let raw = duckdb::Connection::open_in_memory().expect("open in-memory duckdb");
    raw.execute_batch(
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE orders (
            id BIGINT PRIMARY KEY,
            customer_id BIGINT NOT NULL REFERENCES customers(id),
            total BIGINT
         );
         CREATE VIEW active_orders AS SELECT * FROM orders WHERE total > 0;",
    )
    .expect("seed duckdb schema");

    let connection = DuckDbConnection::new(raw, ":memory:".to_string());
    let introspection = connection
        .as_schema_introspection()
        .expect("duckdb exposes schema introspection");

    let expectations = ContractExpectations {
        schema: Some("main".to_string()),
        tables: vec!["customers".to_string(), "orders".to_string()],
        expect_table_ddl: true,
    };
    run_schema_contract(introspection, &expectations)
        .await
        .expect("duckdb should satisfy the schema contract");

    let orders = introspection
        .get_table(Some("main"), "orders")
        .await
        .expect("get_table orders");
    let id = orders
        .columns
        .iter()
        .find(|column| column.name == "id")
        .expect("id column");
    assert!(id.is_primary_key, "orders.id should be flagged primary key");

    let customer_id = orders
        .columns
        .iter()
        .find(|column| column.name == "customer_id")
        .expect("customer_id column");
    assert!(
        customer_id.foreign_key.is_some(),
        "customer_id should carry a backfilled foreign key reference"
    );

    let fk = orders.foreign_keys.first().expect("one foreign key");
    assert_eq!(fk.columns, vec!["customer_id".to_string()]);
    assert_eq!(fk.referenced_table, "customers");
    assert_eq!(fk.referenced_columns, vec!["id".to_string()]);
    assert_eq!(fk.on_delete, ForeignKeyAction::NoAction);
}

#[tokio::test]
async fn duckdb_unscoped_listing_covers_every_user_schema() {
    let raw = duckdb::Connection::open_in_memory().expect("open in-memory duckdb");
    raw.execute_batch(
        "CREATE TABLE orders (id BIGINT);
         CREATE SCHEMA lab;
         CREATE TABLE lab.customers (id BIGINT);
         CREATE VIEW lab.active_customers AS SELECT * FROM lab.customers;",
    )
    .expect("seed duckdb schemas");
    let connection = DuckDbConnection::new(raw, ":memory:".to_string());
    let introspection = connection.as_schema_introspection().expect("introspection");

    let tables: Vec<String> = introspection
        .list_tables(None)
        .await
        .expect("list tables")
        .into_iter()
        .map(|table| table.name)
        .collect();
    assert_eq!(tables, vec!["orders", "lab.customers"]);

    // Only user views: DuckDB's own catalog views (duckdb_columns, sqlite_master, ...) stay out.
    let views: Vec<String> = introspection
        .list_views(None)
        .await
        .expect("list views")
        .into_iter()
        .map(|view| view.name)
        .collect();
    assert_eq!(views, vec!["lab.active_customers"]);

    // A scoped listing keeps bare names.
    let scoped: Vec<String> = introspection
        .list_tables(Some("lab"))
        .await
        .expect("list lab tables")
        .into_iter()
        .map(|table| table.name)
        .collect();
    assert_eq!(scoped, vec!["customers"]);
}

/// A database with one of everything the panel lists.
async fn seeded() -> DuckDbConnection {
    let raw = duckdb::Connection::open_in_memory().expect("open");
    raw.execute_batch(
        "ATTACH ':memory:' AS sales;
         CREATE SCHEMA lab;
         CREATE SCHEMA lab.inner1;
         CREATE SEQUENCE order_ids START 100;
         CREATE TYPE mood AS ENUM ('sad', 'it''s, ok');
         CREATE TYPE point AS STRUCT(x INTEGER, y INTEGER);
         CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, feeling mood);
         CREATE TABLE orders (
            id INTEGER PRIMARY KEY DEFAULT nextval('order_ids'),
            customer_id INTEGER REFERENCES customers(id),
            price DECIMAL(10, 2) CHECK (price > 0),
            tax DECIMAL(10, 2) GENERATED ALWAYS AS (price * 0.2),
            place point
         );
         CREATE TABLE audit (id INTEGER);
         CREATE TABLE lab.inner1.orders (id INTEGER);
         CREATE TABLE sales.main.orders (id INTEGER, \"odd, name\" VARCHAR);
         CREATE INDEX by_customer ON orders (customer_id, (lower(price::VARCHAR)));
         CREATE VIEW cheap AS SELECT * FROM orders WHERE price < 5;
         CREATE MACRO add_up(a, b) AS a + b, (a, b, c) AS a + b + c;
         CREATE MACRO first_n(n) AS TABLE (SELECT * FROM orders LIMIT n);
         CREATE TRIGGER log_orders AFTER INSERT ON orders
            REFERENCING NEW TABLE AS fresh
            FOR EACH STATEMENT INSERT INTO audit SELECT id FROM fresh;
         COMMENT ON TABLE orders IS 'what they''ve bought';
         COMMENT ON COLUMN orders.price IS 'in euros';
         CREATE SECRET web (TYPE http, BEARER_TOKEN 'hidden');
         SET VARIABLE region = 'eu';
         PREPARE pick AS SELECT * FROM orders WHERE id = ?;",
    )
    .expect("seed");
    DuckDbConnection::new(raw, ":memory:".to_string())
}

async fn rows(connection: &DuckDbConnection, kind: &str) -> Vec<zqlz_core::ObjectsPanelRow> {
    connection
        .list_objects_panel_data_for_kind(None, kind)
        .await
        .unwrap_or_else(|error| panic!("{kind}: {error}"))
        .rows
}

#[tokio::test]
async fn every_kind_lists_its_objects() {
    let connection = seeded().await;
    for (kind, expected) in [
        (
            "table",
            &["audit", "customers", "orders", "orders", "orders"][..],
        ),
        ("view", &["cheap"]),
        ("function", &["add_up"]),
        ("table_macro", &["first_n"]),
        ("trigger", &["log_orders"]),
        ("sequence", &["order_ids"]),
        ("enum", &["mood"]),
        ("type", &["point"]),
        ("index", &["by_customer"]),
        ("schema", &["main", "lab", "lab.inner1", "sales.main"]),
        ("database", &["memory", "sales"]),
        ("secret", &["web"]),
        ("variable", &["region"]),
        ("prepared_statement", &["pick"]),
    ] {
        let names: Vec<String> = rows(&connection, kind)
            .await
            .into_iter()
            .map(|row| row.name)
            .collect();
        assert_eq!(names, expected, "{kind}");
    }
    // The rest list what the engine has, and must at least not fail.
    for kind in panel::manifest().object_kinds {
        rows(&connection, &kind.id).await;
    }
    let scoped = connection
        .list_objects_panel_data_for_kind(Some("sales.main"), "table")
        .await
        .expect("scoped");
    assert_eq!(scoped.rows.len(), 1);
    assert_eq!(scoped.rows[0].object_schema(), Some("sales.main"));
}

#[tokio::test]
async fn every_action_with_a_form_has_one() {
    let connection = seeded().await;
    let manifest = panel::manifest();
    let mut forms_seen = 0;
    for kind in &manifest.object_kinds {
        let row = rows(&connection, &kind.id).await.into_iter().next();
        for action in &kind.row_actions {
            let Some(form) = &action.object_form else {
                continue;
            };
            forms_seen += 1;
            let request = ObjectFormSpecRequest {
                kind_id: form.kind_id.clone(),
                mode: form.mode,
                object_ref: row.as_ref().and_then(|row| row.object_ref.clone()),
            };
            let spec = connection.object_form_spec(&request).await.expect("spec");
            assert!(spec.is_some(), "{} / {}", kind.id, action.id);
        }
    }
    for action in &manifest.toolbar_actions {
        if let Some(form) = &action.object_form {
            forms_seen += 1;
            let request = ObjectFormSpecRequest {
                kind_id: form.kind_id.clone(),
                mode: form.mode,
                object_ref: None,
            };
            let spec = connection.object_form_spec(&request).await.expect("spec");
            assert!(spec.is_some(), "toolbar {}", action.id);
        }
    }
    assert!(forms_seen > 40, "{forms_seen}");
}

/// Opens a form as the app does, fills some answers in over its defaults, and runs the SQL.
async fn submit(
    connection: &DuckDbConnection,
    kind: &str,
    mode: ObjectFormMode,
    object: Option<ObjectsPanelObjectRef>,
    answers: &[(&str, ObjectFormValue)],
) -> Vec<String> {
    let spec = connection
        .object_form_spec(&ObjectFormSpecRequest {
            kind_id: kind.to_string(),
            mode,
            object_ref: object.clone(),
        })
        .await
        .expect("spec")
        .expect("a form");
    let mut values: std::collections::BTreeMap<String, ObjectFormValue> = spec
        .sections
        .into_iter()
        .flat_map(|section| section.fields)
        .map(|field| (field.id, field.default_value))
        .collect();
    for (id, answer) in answers {
        assert!(
            values.insert((*id).to_string(), answer.clone()).is_some(),
            "{kind} has no field {id}"
        );
    }
    let statements = forms::ddl(&ObjectFormDdlRequest {
        kind_id: kind.to_string(),
        mode,
        object_ref: object,
        values,
    })
    .unwrap_or_else(|error| panic!("{kind} {mode:?}: {error}"));
    for statement in &statements {
        connection
            .execute(statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    statements
}

fn s(text: &str) -> ObjectFormValue {
    ObjectFormValue::String(text.to_string())
}

fn list(items: &[&str]) -> ObjectFormValue {
    ObjectFormValue::StringList(items.iter().map(ToString::to_string).collect())
}

fn pairs(items: &[(&str, &str)]) -> ObjectFormValue {
    ObjectFormValue::KeyValueList(
        items
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    )
}

const YES: ObjectFormValue = ObjectFormValue::Bool(true);

fn object(kind: &str, schema: &str, name: &str) -> Option<ObjectsPanelObjectRef> {
    Some(ObjectsPanelObjectRef::new(kind, name).with_schema_option(Some(schema.to_string())))
}

#[tokio::test]
async fn create_forms_run_against_the_engine() {
    use ObjectFormMode::{Create, Drop, Edit};
    let connection = seeded().await;
    let c = &connection;

    submit(c, "schema", Create, None, &[("name", s("a.b"))]).await;
    submit(
        c,
        "schema",
        Create,
        object("schema", "", "lab"),
        &[("name", s("deep"))],
    )
    .await;
    submit(
        c,
        "schema",
        Create,
        None,
        &[("name", s("eu")), ("parent", s("sales"))],
    )
    .await;
    let schemas: Vec<String> = rows(c, "schema")
        .await
        .into_iter()
        .map(|row| row.name)
        .collect();
    for schema in ["\"a.b\"", "lab.deep", "sales.eu"] {
        assert!(schemas.iter().any(|found| found == schema), "{schemas:?}");
    }

    submit(
        c,
        "table",
        Create,
        None,
        &[
            ("schema", s("\"a.b\"")),
            ("name", s("we\"ird")),
            (
                "columns",
                pairs(&[
                    ("id", "INTEGER"),
                    ("e", "FLOAT[3]"),
                    ("body", "VARCHAR DEFAULT 'x'"),
                ]),
            ),
            ("primary_key", list(&["id"])),
            ("constraints", list(&["CHECK (id > 0)"])),
            ("comment", s("it's new")),
        ],
    )
    .await;
    submit(
        c,
        "table",
        Create,
        None,
        &[
            ("name", s("numbers")),
            ("query", s("SELECT range::INTEGER AS n FROM range(5);")),
            ("primary_key", list(&["n"])),
        ],
    )
    .await;
    submit(
        c,
        "view",
        Create,
        None,
        &[
            ("name", s("doubles")),
            ("columns", list(&["twice"])),
            ("query", s("SELECT n * 2 FROM numbers")),
            ("temporary", YES),
            ("comment", s("temporary")),
        ],
    )
    .await;
    submit(
        c,
        "function",
        Create,
        None,
        &[
            ("name", s("scale")),
            ("parameters", list(&["n", "factor := 10"])),
            ("body", s("n * factor")),
            ("overloads", s("(a, b, c) AS a")),
            ("comment", s("times ten")),
        ],
    )
    .await;
    submit(
        c,
        "table_macro",
        Create,
        None,
        &[
            ("name", s("top")),
            ("parameters", list(&["n INTEGER"])),
            ("body", s("SELECT * FROM numbers LIMIT n")),
            ("overloads", s("(a, b) AS TABLE (SELECT a, b)")),
            ("comment", s("some")),
        ],
    )
    .await;
    let edited = submit(
        c,
        "table_macro",
        Edit,
        object("table_macro", "main", "top"),
        &[],
    )
    .await;
    assert!(edited[0].contains("AS TABLE"), "{edited:?}");
    submit(
        c,
        "function",
        Edit,
        object("function", "main", "add_up"),
        &[],
    )
    .await;
    submit(
        c,
        "trigger",
        Create,
        object("table", "main", "numbers"),
        &[
            ("name", s("on_numbers")),
            ("event", s("UPDATE")),
            ("old_table", s("before")),
            ("new_table", s("after")),
            ("body", s("INSERT INTO audit SELECT n FROM after")),
        ],
    )
    .await;
    submit(
        c,
        "trigger",
        Create,
        None,
        &[
            ("table", s("main.customers")),
            ("name", s("renamed")),
            ("event", s("UPDATE")),
            ("columns", list(&["name"])),
            ("body", s("INSERT INTO audit VALUES (1)")),
        ],
    )
    .await;
    submit(
        c,
        "sequence",
        Create,
        None,
        &[
            ("name", s("down")),
            ("increment", s("-2")),
            ("min_value", s("-100")),
            ("max_value", s("50")),
            ("start", s("50")),
            ("cycle", YES),
            ("comment", s("backwards")),
        ],
    )
    .await;
    submit(
        c,
        "sequence",
        Edit,
        object("sequence", "main", "down"),
        &[("table", s("main.numbers"))],
    )
    .await;
    submit(
        c,
        "enum",
        Create,
        None,
        &[
            ("name", s("size")),
            ("labels", list(&["S", "it's"])),
            ("comment", s("sizes")),
        ],
    )
    .await;
    submit(
        c,
        "enum",
        Create,
        None,
        &[
            ("name", s("digits")),
            ("query", s("SELECT n::VARCHAR FROM numbers")),
        ],
    )
    .await;
    for (name, kind) in [("pair", "STRUCT"), ("either", "UNION")] {
        submit(
            c,
            "type",
            Create,
            None,
            &[
                ("name", s(name)),
                ("kind", s(kind)),
                ("fields", pairs(&[("a", "INTEGER"), ("b b", "VARCHAR")])),
            ],
        )
        .await;
    }
    submit(
        c,
        "type",
        Create,
        None,
        &[
            ("name", s("money")),
            ("kind", s("ALIAS")),
            ("definition", s("DECIMAL(18, 4)")),
        ],
    )
    .await;
    submit(
        c,
        "index",
        Create,
        object("table", "\"a.b\"", "we\"ird"),
        &[
            ("name", s("ix")),
            ("columns", list(&["id", "lower(body)"])),
            ("unique", YES),
            ("comment", s("fast")),
        ],
    )
    .await;

    // Columns.
    // Not `numbers`: DuckDB refuses to alter a table that has a trigger or an index.
    c.execute(
        "CREATE TABLE plain AS SELECT 1 AS n; CREATE TABLE spare (id INTEGER)",
        &[],
    )
    .await
    .expect("create");
    let plain = || object("table", "main", "plain");
    submit(
        c,
        "column",
        Create,
        plain(),
        &[
            ("name", s("label")),
            ("type", s("VARCHAR")),
            ("default", s("'none'")),
            ("not_null", YES),
            ("comment", s("a label")),
        ],
    )
    .await;
    submit(
        c,
        "column",
        Create,
        plain(),
        &[("name", s("place")), ("type", s("STRUCT(x INTEGER)"))],
    )
    .await;
    submit(
        c,
        "column",
        Create,
        plain(),
        &[
            ("name", s("y")),
            ("type", s("INTEGER")),
            ("inside", s("place")),
        ],
    )
    .await;
    submit(
        c,
        "column",
        Edit,
        plain(),
        &[
            ("column", s("place")),
            ("field", s("y")),
            ("new_name", s("z")),
        ],
    )
    .await;
    submit(
        c,
        "column",
        Drop,
        plain(),
        &[("column", s("place")), ("field", s("z")), ("confirm", YES)],
    )
    .await;
    submit(
        c,
        "comment",
        Edit,
        plain(),
        &[("column", s("label")), ("text", s("it's a label"))],
    )
    .await;
    submit(c, "analyze", Edit, plain(), &[("columns", list(&["n"]))]).await;

    let spare = || object("table", "main", "spare");
    submit(
        c,
        "column",
        Edit,
        spare(),
        &[
            ("column", s("id")),
            ("type", s("BIGINT")),
            ("using", s("id + 1")),
            ("default_action", s("set")),
            ("default", s("1 + 1")),
            ("nullable", s("no")),
            ("new_name", s("order_id")),
        ],
    )
    .await;
    submit(
        c,
        "primary_key",
        Create,
        spare(),
        &[("columns", list(&["order_id"]))],
    )
    .await;

    // Every kind that takes a comment, kept as it was found.
    for (kind, name) in [
        ("table", "orders"),
        ("view", "cheap"),
        ("function", "add_up"),
        ("table_macro", "first_n"),
        ("sequence", "order_ids"),
        ("enum", "mood"),
        ("type", "point"),
        ("index", "by_customer"),
    ] {
        submit(
            c,
            "comment",
            Edit,
            object(kind, "main", name),
            &[("text", s("n'oted"))],
        )
        .await;
        let again = submit(c, "comment", Edit, object(kind, "main", name), &[]).await;
        assert!(again[0].ends_with("IS 'n''oted'"), "{again:?}");
    }

    // Everything can be dropped again.
    for (kind, schema, name) in [
        ("trigger", "main", "on_numbers"),
        ("index", "\"a.b\"", "ix"),
        ("function", "main", "scale"),
        ("table_macro", "main", "top"),
        ("enum", "main", "size"),
        ("type", "main", "pair"),
        ("view", "temp.main", "doubles"),
        ("table", "main", "numbers"),
        ("sequence", "main", "order_ids"),
        ("schema", "", "\"a.b\""),
        ("schema", "", "lab"),
        ("schema", "", "sales.eu"),
    ] {
        let mut target = object(kind, schema, name);
        if kind == "trigger" {
            target = target.map(|target| target.with_signature_option(Some("numbers".into())));
        }
        let mut answers = vec![("confirm", YES)];
        if !matches!(kind, "trigger" | "function" | "table_macro") {
            answers.push(("cascade", YES));
        }
        let form = if kind == "enum" { "type" } else { kind };
        submit(c, form, Drop, target, &answers).await;
        assert!(
            !rows(c, kind)
                .await
                .iter()
                .any(|row| row.name == name && row.object_schema().unwrap_or("") == schema),
            "{kind} {name} is still there"
        );
    }
}

#[tokio::test]
async fn database_forms_run_against_the_engine() {
    use ObjectFormMode::{Create, Drop, Edit};
    let connection = seeded().await;
    let c = &connection;
    let folder = std::env::temp_dir().join(format!("zqlz-duckdb-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&folder).expect("folder");
    let path = |name: &str| s(&folder.join(name).display().to_string());
    // The form installs this too, but another test may be installing it at the same moment.
    let installer = duckdb::Connection::open_in_memory().expect("open");
    crate::driver::load_extension(&installer, "httpfs", "").expect("httpfs");

    submit(
        c,
        "database",
        Create,
        None,
        &[
            ("path", path("other.duckdb")),
            ("name", s("other")),
            ("type", s("duckdb")),
            ("encryption_key", s("it's secret")),
            ("storage_version", s("v1.4.0")),
            ("options", pairs(&[("ROW_GROUP_SIZE", "4096")])),
        ],
    )
    .await;
    submit(
        c,
        "copy_to",
        Create,
        object("table", "main", "orders"),
        &[
            ("path", path("orders.parquet")),
            ("compression", s("zstd")),
            ("options", pairs(&[("ROW_GROUP_SIZE", "1000")])),
        ],
    )
    .await;
    submit(
        c,
        "copy_to",
        Create,
        None,
        &[
            ("query", s("SELECT 1 AS id, 'x' AS name;")),
            ("path", path("one.csv")),
            ("format", s("csv")),
            ("options", pairs(&[("HEADER", "true"), ("DELIMITER", ";")])),
        ],
    )
    .await;
    submit(
        c,
        "copy_to",
        Create,
        None,
        &[
            ("query", s("SELECT 1 AS id, 'x' AS name")),
            ("path", path("split")),
            ("partition_by", list(&["name"])),
            ("existing", s("OVERWRITE_OR_IGNORE")),
        ],
    )
    .await;
    submit(
        c,
        "import_file",
        Create,
        None,
        &[
            ("path", path("one.csv")),
            ("name", s("imported")),
            ("format", s("read_csv")),
            ("options", pairs(&[("delim", ";"), ("header", "true")])),
        ],
    )
    .await;
    submit(
        c,
        "import_file",
        Create,
        None,
        &[
            ("path", path("one.csv")),
            ("name", s("live")),
            ("as", s("VIEW")),
        ],
    )
    .await;
    submit(
        c,
        "primary_key",
        Create,
        object("table", "main", "imported"),
        &[("columns", list(&["id"]))],
    )
    .await;
    submit(
        c,
        "copy_from",
        Create,
        object("table", "main", "imported"),
        &[("path", path("one.csv")), ("conflict", s("REPLACE"))],
    )
    .await;
    let count = connection
        .query("SELECT count(*) FROM imported", &[])
        .await
        .expect("count");
    assert_eq!(count.rows[0].values[0].as_i64(), Some(1));

    submit(
        c,
        "copy_database",
        Create,
        None,
        &[("from", s("sales")), ("to", s("other"))],
    )
    .await;
    submit(
        c,
        "export_database",
        Create,
        None,
        &[
            ("database", s("sales")),
            ("path", path("export")),
            ("compression", s("zstd")),
        ],
    )
    .await;
    submit(
        c,
        "checkpoint",
        Edit,
        object("database", "", "other"),
        &[("force", YES), ("vacuum", YES)],
    )
    .await;
    submit(c, "database", Edit, object("database", "", "other"), &[]).await;
    // Names the app renders still mean the database the connection was opened on.
    let orders = connection.render_table_reference("customers");
    connection
        .query(&format!("SELECT * FROM {orders}"), &[])
        .await
        .expect("the home database's table");
    submit(c, "database", Edit, object("database", "", "memory"), &[]).await;
    submit(
        c,
        "database",
        Drop,
        object("database", "", "other"),
        &[("confirm", YES)],
    )
    .await;

    submit(
        c,
        "secret",
        Create,
        None,
        &[
            ("name", s("api")),
            ("type", s("http")),
            ("token", s("t'oken")),
            ("scope", list(&["https://example.com"])),
            (
                "options",
                pairs(&[("EXTRA_HTTP_HEADERS", "MAP {'a': 'b'}")]),
            ),
        ],
    )
    .await;
    let secret = rows(c, "secret")
        .await
        .into_iter()
        .find(|row| row.name == "api");
    submit(
        c,
        "secret",
        Drop,
        secret.and_then(|row| row.object_ref),
        &[("confirm", YES)],
    )
    .await;

    for (name, value) in [
        ("threads", "2"),
        ("allowed_configs", "['threads']"),
        ("preserve_insertion_order", "false"),
    ] {
        submit(
            c,
            "setting",
            Edit,
            object("setting", "", name),
            &[("value", s(value))],
        )
        .await;
    }
    submit(
        c,
        "setting_reset",
        Edit,
        object("setting", "", "threads"),
        &[],
    )
    .await;
    submit(
        c,
        "variable",
        Create,
        None,
        &[
            ("name", s("latest")),
            ("value", s("(SELECT max(id) FROM orders)")),
        ],
    )
    .await;
    submit(
        c,
        "variable",
        Drop,
        object("variable", "", "latest"),
        &[("confirm", YES)],
    )
    .await;
    submit(
        c,
        "prepared_statement",
        Drop,
        object("prepared_statement", "", "pick"),
        &[("confirm", YES)],
    )
    .await;

    submit(
        c,
        "logging",
        Edit,
        None,
        &[("types", list(&["QueryLog"])), ("level", s("debug"))],
    )
    .await;
    connection.query("SELECT 4242", &[]).await.expect("logged");
    assert!(rows(c, "log_entry").await.iter().any(|row| {
        row.values
            .get("message")
            .is_some_and(|text| text.contains("4242"))
    }));
    for action in ["clear", "disable"] {
        submit(c, "logging", Edit, None, &[("action", s(action))]).await;
    }

    // Windows does not delete a file that is still open.
    drop(connection);
    std::fs::remove_dir_all(&folder).expect("clean up");
}

#[test]
fn forms_that_need_an_extension_load_it() {
    let ddl = |kind: &str, values: &[(&str, ObjectFormValue)]| {
        forms::ddl(&ObjectFormDdlRequest {
            kind_id: kind.to_string(),
            mode: ObjectFormMode::Create,
            object_ref: None,
            values: form_values(values),
        })
        .expect("ddl")
    };
    assert_eq!(
        ddl(
            "index",
            &[
                ("table", s("lab.docs")),
                ("name", s("near")),
                ("columns", list(&["embedding"])),
                ("method", s("HNSW")),
                ("metric", s("cosine")),
            ],
        ),
        [
            "INSTALL vss",
            "LOAD vss",
            "CREATE INDEX \"near\" ON \"lab\".\"docs\" USING HNSW (\"embedding\") \
             WITH (metric = 'cosine')",
        ]
    );
    assert_eq!(
        ddl(
            "fts_index",
            &[
                ("table", s("main.docs")),
                ("id_column", s("id")),
                ("stemmer", s("german")),
                ("lower", YES),
            ],
        ),
        [
            "PRAGMA create_fts_index('\"main\".\"docs\"', 'id', '*', stemmer='german', \
          strip_accents=0, lower=1, overwrite=0)"
        ]
    );
    assert_eq!(
        ddl(
            "extension",
            &[
                ("name", s("h3")),
                ("repository", s("community")),
                ("load", YES)
            ]
        ),
        ["INSTALL \"h3\" FROM \"community\"", "LOAD \"h3\""]
    );
}

#[tokio::test]
async fn definitions_build_the_same_objects_again() {
    let connection = seeded().await;
    let raw = duckdb::Connection::open_in_memory().expect("open");
    raw.execute_batch(
        "CREATE SCHEMA lab; CREATE SCHEMA lab.inner1; CREATE TABLE audit (id INTEGER);",
    )
    .expect("target");
    for (object_type, schema, name) in [
        (ObjectType::Type, "main", "mood"),
        (ObjectType::Type, "main", "point"),
        (ObjectType::Sequence, "main", "order_ids"),
        (ObjectType::Table, "main", "customers"),
        (ObjectType::Table, "main", "orders"),
        (ObjectType::Table, "lab.inner1", "orders"),
        (ObjectType::View, "main", "cheap"),
        (ObjectType::Function, "main", "add_up"),
        (ObjectType::Function, "main", "first_n"),
    ] {
        let ddl = connection
            .generate_ddl(&DatabaseObject {
                object_type,
                schema: Some(schema.to_string()),
                name: name.to_string(),
                signature: None,
            })
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        raw.execute_batch(&ddl)
            .unwrap_or_else(|error| panic!("{ddl}\n{error}"));
    }
    let copy = DuckDbConnection::new(raw, ":memory:".to_string());
    for kind in [
        "index",
        "trigger",
        "enum",
        "type",
        "function",
        "table_macro",
    ] {
        let names = |rows: Vec<zqlz_core::ObjectsPanelRow>| -> Vec<_> {
            rows.into_iter().map(|row| (row.name, row.values)).collect()
        };
        assert_eq!(
            names(rows(&copy, kind).await),
            names(rows(&connection, kind).await),
            "{kind}"
        );
    }
    let orders = copy.get_table(None, "orders").await.expect("orders");
    let comment = |name: &str| {
        orders
            .columns
            .iter()
            .find(|column| column.name == name)
            .and_then(|column| column.comment.clone())
    };
    assert_eq!(comment("price").as_deref(), Some("in euros"));
}

#[tokio::test]
async fn details_of_a_table_come_from_its_own_schema() {
    let connection = seeded().await;
    let orders = connection.get_table(None, "orders").await.expect("orders");
    let names: Vec<&str> = orders
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(names, ["id", "customer_id", "price", "tax", "place"]);
    assert!(orders.columns[0].is_auto_increment, "a sequence fills it");
    assert_eq!(orders.foreign_keys[0].referenced_table, "customers");
    assert_eq!(orders.triggers.len(), 1);
    assert_eq!(
        orders.indexes[0].columns,
        ["customer_id", "lower(CAST(price AS VARCHAR))"]
    );

    // Three databases and schemas have a table of this name.
    for (schema, name, columns) in [
        (Some("sales.main"), "orders", &["id", "odd, name"][..]),
        (None, "sales.main.orders", &["id", "odd, name"]),
        (Some("lab.inner1"), "orders", &["id"]),
        (None, "lab.inner1.orders", &["id"]),
    ] {
        let found: Vec<String> = connection
            .get_columns(schema, name)
            .await
            .expect("columns")
            .into_iter()
            .map(|column| column.name)
            .collect();
        assert_eq!(found, columns, "{schema:?} {name}");
    }

    let customers = connection
        .get_table(None, "customers")
        .await
        .expect("customers");
    assert_eq!(
        customers.columns[2].enum_values.as_deref(),
        Some(&["sad".to_string(), "it's, ok".to_string()][..])
    );

    let functions = connection
        .list_functions(Some("main"))
        .await
        .expect("functions");
    let overloads: Vec<usize> = functions
        .iter()
        .filter(|function| function.name == "add_up")
        .map(|function| function.parameters.len())
        .collect();
    assert_eq!(overloads, [2, 3]);

    let edges = connection
        .get_dependencies(&DatabaseObject {
            object_type: ObjectType::Table,
            schema: Some("main".to_string()),
            name: "orders".to_string(),
            signature: None,
        })
        .await
        .expect("dependencies");
    let text = format!("{edges:?}");
    for name in [
        "customers",
        "order_ids",
        "by_customer",
        "log_orders",
        "point",
    ] {
        assert!(text.contains(name), "{name} is not in {text}");
    }
}
