//! Runs every list and form against a real server. Gated on `CH_CONTRACT_INTEGRATION=1`, with
//! the same `CH_CONTRACT_{HOST,PORT,USER,PASSWORD}` as the schema contract test. The user needs
//! to be allowed to manage access.
//!
//! - `CH_CONTRACT_CLUSTER` names a cluster of this one server, to run every statement
//!   `ON CLUSTER` as well and to try replicated tables.
//! - `CH_CONTRACT_TLS_PORT` and `CH_CONTRACT_TLS_DIR` try TLS with the `ca.crt`, `client.crt` and
//!   `client.key` of that folder. The client certificate is of the user `zqlz_cert`.

use std::collections::BTreeMap;
use std::sync::Arc;

use zqlz_core::ObjectFormMode::{self, Create, Drop, Edit};
use zqlz_core::{
    Connection, ConnectionConfig, DatabaseDriver, DatabaseObject, ObjectFormDdlRequest,
    ObjectFormSpecRequest, ObjectFormValue, ObjectType, ObjectsPanelObjectRef, SchemaIntrospection,
    Value,
};
use zqlz_driver_clickhouse::ClickHouseDriver;

fn env(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn config(database: &str) -> Option<ConnectionConfig> {
    if std::env::var("CH_CONTRACT_INTEGRATION").as_deref() != Ok("1") {
        eprintln!("skipping; set CH_CONTRACT_INTEGRATION=1");
        return None;
    }
    let mut config = ConnectionConfig::new("clickhouse", "ClickHouse");
    config.host = env("CH_CONTRACT_HOST", "127.0.0.1");
    config.port = env("CH_CONTRACT_PORT", "58123").parse().expect("port");
    config.database = Some(database.to_string());
    config.username = Some(env("CH_CONTRACT_USER", "default"));
    config.password = Some(env("CH_CONTRACT_PASSWORD", "zqlz"));
    if let Ok(cluster) = std::env::var("CH_CONTRACT_CLUSTER") {
        config.params.insert("cluster".to_string(), cluster);
    }
    Some(config)
}

struct Server {
    connection: Arc<dyn Connection>,
    database: String,
    version: (u32, u32),
}

impl Server {
    /// Connected to a database of its own, so that tests can run at once.
    async fn open(name: &str) -> Option<Self> {
        let config = config("default")?;
        let driver = ClickHouseDriver::new();
        let first = driver.connect(&config).await.expect("connect");
        let database = format!("zqlz_{name}");
        for sql in [
            format!("DROP DATABASE IF EXISTS {database} SYNC"),
            format!("CREATE DATABASE {database}"),
        ] {
            first.execute(&sql, &[]).await.expect(&sql);
        }
        let connection = driver
            .connect(&ConnectionConfig {
                database: Some(database.clone()),
                ..config
            })
            .await
            .expect("connect");
        let result = connection
            .query("SELECT version()", &[])
            .await
            .expect("version");
        let version = result.rows[0].values[0].to_string();
        let mut parts = version.split('.').map(|part| part.parse().expect("number"));
        Some(Self {
            connection,
            database,
            version: (parts.next().expect("major"), parts.next().expect("minor")),
        })
    }

    fn schema(&self) -> &dyn SchemaIntrospection {
        self.connection
            .as_schema_introspection()
            .expect("introspection")
    }

    async fn run(&self, sql: &str) {
        if let Err(error) = self.connection.execute(sql, &[]).await {
            panic!("{sql}\n{error}");
        }
    }

    async fn value(&self, sql: &str) -> String {
        match self.connection.query(sql, &[]).await {
            Ok(result) => result.rows[0].values[0].to_string(),
            Err(error) => panic!("{sql}\n{error}"),
        }
    }

    fn object(&self, kind: &str, name: &str) -> ObjectsPanelObjectRef {
        ObjectsPanelObjectRef::new(kind, name).with_schema_option(Some(self.database.clone()))
    }

    fn part_of(&self, table: &str, kind: &str, name: &str) -> ObjectsPanelObjectRef {
        self.object(kind, name)
            .with_signature_option(Some(table.to_string()))
    }

    /// The row of the panel whose object has this name.
    async fn listed(&self, kind: &str, name: &str) -> ObjectsPanelObjectRef {
        let data = self
            .schema()
            .list_objects_panel_data_for_kind(Some(&self.database), kind)
            .await
            .expect(kind);
        data.rows
            .iter()
            .filter_map(|row| row.object_ref.clone())
            .find(|object| object.name == name)
            .unwrap_or_else(|| {
                let names: Vec<_> = data.rows.iter().map(|row| &row.name).collect();
                panic!("{kind} {name} is not among {names:?}")
            })
    }

    /// Opens a form, fills some of it in, and gives what it would run.
    async fn statements(
        &self,
        kind: &str,
        mode: ObjectFormMode,
        object: Option<ObjectsPanelObjectRef>,
        filled_in: &[(&str, &str)],
    ) -> Vec<String> {
        let spec = self
            .schema()
            .object_form_spec(&ObjectFormSpecRequest {
                kind_id: kind.to_string(),
                mode,
                object_ref: object.clone(),
            })
            .await
            .unwrap_or_else(|error| panic!("{mode:?} {kind}: {error}"))
            .unwrap_or_else(|| panic!("there is no form to {mode:?} {kind}"));
        let mut values: BTreeMap<String, ObjectFormValue> = BTreeMap::new();
        for field in spec.sections.iter().flat_map(|section| &section.fields) {
            let given = filled_in.iter().find(|(id, _)| *id == field.id);
            let value = match given {
                None if field.id == "confirm" => ObjectFormValue::Bool(true),
                None => field.default_value.clone(),
                Some((_, text)) => match field.kind {
                    zqlz_core::ObjectFormFieldKind::Checkbox => {
                        ObjectFormValue::Bool(*text == "true")
                    }
                    zqlz_core::ObjectFormFieldKind::StringList => {
                        ObjectFormValue::StringList(text.lines().map(ToString::to_string).collect())
                    }
                    zqlz_core::ObjectFormFieldKind::KeyValueList => ObjectFormValue::KeyValueList(
                        text.lines()
                            .filter_map(|line| line.split_once('='))
                            .map(|(name, value)| (name.to_string(), value.to_string()))
                            .collect(),
                    ),
                    _ => ObjectFormValue::String((*text).to_string()),
                },
            };
            values.insert(field.id.clone(), value);
        }
        for (id, _) in filled_in {
            assert!(
                values.contains_key(*id),
                "the form to {mode:?} {kind} has no {id}"
            );
        }
        self.schema()
            .generate_object_form_ddl(&ObjectFormDdlRequest {
                kind_id: kind.to_string(),
                mode,
                object_ref: object,
                values,
            })
            .await
            .unwrap_or_else(|error| panic!("{mode:?} {kind}: {error}"))
    }

    async fn submit(
        &self,
        kind: &str,
        mode: ObjectFormMode,
        object: Option<ObjectsPanelObjectRef>,
        filled_in: &[(&str, &str)],
    ) {
        for statement in self.statements(kind, mode, object, filled_in).await {
            println!("{statement};\n");
            self.run(&statement).await;
        }
    }
}

const EVENTS: &str = "CREATE TABLE events (id UInt64, at DateTime DEFAULT now(), kind LowCardinality(String), \
     price Decimal(10, 2), note Nullable(String) COMMENT 'free text', total Decimal(12, 2) MATERIALIZED price * 2, \
     label String ALIAS concat(kind, '!'), INDEX by_kind kind TYPE set(100) GRANULARITY 2, \
     PROJECTION by_price (SELECT kind, sum(price) GROUP BY kind), CONSTRAINT positive CHECK price >= 0) \
     ENGINE = MergeTree PARTITION BY kind ORDER BY id COMMENT 'What happened'";

async fn fill(server: &Server) {
    server.run(EVENTS).await;
    server
        .run("INSERT INTO events (id, kind, price) VALUES (1, 'a', 1.5), (2, 'a', 2), (3, 'b', 3), (4, 'c', 4)")
        .await;
    server
        .run("INSERT INTO events (id, kind, price) VALUES (5, 'a', 5)")
        .await;
}

#[tokio::test]
async fn every_kind_can_be_listed_and_its_forms_open() {
    let Some(server) = Server::open("lists").await else {
        return;
    };
    fill(&server).await;
    let database = &server.database;
    for sql in [
        "CREATE VIEW cheap AS SELECT id FROM events WHERE price < 2",
        "CREATE TABLE totals (kind String, price Decimal(38, 2)) ENGINE = SummingMergeTree ORDER BY kind",
        "CREATE MATERIALIZED VIEW to_totals TO totals AS SELECT kind, sum(price) AS price FROM events GROUP BY kind",
        &format!(
            "CREATE DICTIONARY kinds (id UInt64, kind String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'events' DB '{database}' USER 'default' PASSWORD '{}')) LAYOUT(FLAT()) LIFETIME(0)",
            env("CH_CONTRACT_PASSWORD", "zqlz")
        ),
        "ALTER TABLE events DETACH PARTITION 'c'",
        "CREATE TABLE gone (id UInt64) ENGINE = MergeTree ORDER BY id",
        "DROP TABLE gone",
        "CREATE FUNCTION IF NOT EXISTS zqlz_double AS x -> x * 2",
        "CREATE NAMED COLLECTION IF NOT EXISTS zqlz_lists AS host = 'h', port = 1",
        "CREATE USER IF NOT EXISTS zqlz_lists",
        "CREATE ROLE IF NOT EXISTS zqlz_lists_role",
        "GRANT SELECT(id) ON events TO zqlz_lists",
        "GRANT zqlz_lists_role TO zqlz_lists",
        "CREATE ROW POLICY IF NOT EXISTS zqlz_lists ON events USING id > 0 TO zqlz_lists",
        "CREATE QUOTA IF NOT EXISTS zqlz_lists FOR INTERVAL 1 hour MAX queries = 1000 TO zqlz_lists",
        "CREATE SETTINGS PROFILE IF NOT EXISTS zqlz_lists SETTINGS max_threads = 4",
        "ALTER TABLE events UPDATE note = 'x' WHERE id = 1 SETTINGS mutations_sync = 1",
        "SYSTEM FLUSH LOGS",
    ] {
        server.run(sql).await;
    }

    let schema = server.schema();
    let manifest = schema
        .list_objects_panel_manifest(None)
        .await
        .expect("manifest");
    manifest.validate().expect("valid");
    let mut failures = Vec::new();
    let mut empty = Vec::new();
    for kind in &manifest.object_kinds {
        let data = schema
            .list_objects_panel_data_for_kind(Some(database), &kind.id)
            .await
            .expect(&kind.id);
        let Some(row) = data.rows.first() else {
            empty.push(kind.id.as_str());
            continue;
        };
        // Some versions fail to list certificates when there are none.
        if row.name == "Metadata unavailable" && kind.id == "certificate" {
            continue;
        }
        if row.name == "Metadata unavailable" {
            failures.push(format!("{}: {:?}", kind.id, row.values));
            continue;
        }
        let mut identities: Vec<_> = data
            .rows
            .iter()
            .filter_map(|row| row.object_ref.as_ref())
            .map(|object| &object.identity_key)
            .collect();
        identities.sort();
        if let Some(twice) = identities.windows(2).find(|pair| pair[0] == pair[1]) {
            failures.push(format!("{} lists {} twice", kind.id, twice[0]));
        }
        for column in &kind.columns {
            assert!(
                row.values.contains_key(&column.id),
                "{} {}",
                kind.id,
                column.id
            );
        }
        for action in &kind.row_actions {
            let Some(form) = &action.object_form else {
                continue;
            };
            let Some(row) = data.rows.iter().find(|row| action.offered_for(&row.values)) else {
                continue;
            };
            let spec = schema
                .object_form_spec(&ObjectFormSpecRequest {
                    kind_id: form.kind_id.clone(),
                    mode: form.mode,
                    object_ref: row.object_ref.clone(),
                })
                .await;
            match spec {
                Ok(Some(_)) => {}
                Ok(None) => failures.push(format!("{} {} has no form", kind.id, action.id)),
                Err(error) => failures.push(format!("{} {}: {error}", kind.id, action.id)),
            }
        }
    }
    for action in &manifest.toolbar_actions {
        let Some(form) = &action.object_form else {
            continue;
        };
        let spec = schema
            .object_form_spec(&ObjectFormSpecRequest {
                kind_id: form.kind_id.clone(),
                mode: form.mode,
                object_ref: None,
            })
            .await;
        if !matches!(spec, Ok(Some(_))) {
            failures.push(format!("{}: {spec:?}", action.id));
        }
    }
    println!(
        "{} kinds, empty here: {}",
        manifest.object_kinds.len(),
        empty.join(", ")
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));

    for sql in [
        "DROP FUNCTION zqlz_double",
        "DROP NAMED COLLECTION zqlz_lists",
        "DROP ROW POLICY zqlz_lists ON events",
        "DROP QUOTA zqlz_lists",
        "DROP SETTINGS PROFILE zqlz_lists",
        "DROP USER zqlz_lists",
        "DROP ROLE zqlz_lists_role",
    ] {
        server.run(sql).await;
    }
    server.run(&format!("DROP DATABASE {database} SYNC")).await;
}

#[tokio::test]
async fn details_are_read_from_the_catalog() {
    let Some(server) = Server::open("details").await else {
        return;
    };
    fill(&server).await;
    server
        .run("CREATE VIEW cheap AS SELECT id FROM events WHERE price < 2")
        .await;
    server
        .run("CREATE MATERIALIZED VIEW copied ENGINE = MergeTree ORDER BY id AS SELECT id FROM events")
        .await;
    let schema = server.schema();
    let database = Some(server.database.as_str());

    let events = schema.get_table(database, "events").await.expect("details");
    assert!(events.primary_key.is_none(), "it does not tell rows apart");
    assert_eq!(events.info.comment.as_deref(), Some("What happened"));
    let column = |name: &str| {
        events
            .columns
            .iter()
            .find(|column| column.name == name)
            .expect("column")
    };
    assert!(column("id").is_primary_key);
    assert_eq!(column("at").default_value.as_deref(), Some("now()"));
    assert!(column("note").nullable);
    assert!(!column("kind").nullable);
    assert_eq!(
        (column("price").precision, column("price").scale),
        (Some(10), Some(2))
    );
    assert!(column("total").is_generated_stored);
    assert!(column("label").generation_expression.is_some());
    assert_eq!(events.indexes.len(), 1);
    assert_eq!(events.indexes[0].index_type, "set(100)");
    assert!(
        events
            .constraints
            .iter()
            .any(|constraint| constraint.name == "positive"),
        "{:?}",
        events.constraints
    );

    let views = schema.list_views(database).await.expect("views");
    assert_eq!(views.len(), 1, "a materialized view is listed on its own");
    let materialized = schema
        .list_materialized_views(database)
        .await
        .expect("views");
    assert_eq!(materialized.len(), 1);

    let object = |object_type, name: &str, table: Option<&str>| DatabaseObject {
        object_type,
        schema: Some(server.database.clone()),
        name: name.to_string(),
        signature: table.map(ToString::to_string),
    };
    for (object, expected) in [
        (object(ObjectType::Table, "events", None), "CREATE TABLE"),
        (object(ObjectType::View, "cheap", None), "CREATE VIEW"),
        (
            object(ObjectType::MaterializedView, "copied", None),
            "CREATE MATERIALIZED VIEW",
        ),
        (
            object(ObjectType::Database, &server.database, None),
            "CREATE DATABASE",
        ),
        (
            object(ObjectType::Index, "by_kind", Some("events")),
            "ADD INDEX `by_kind` kind TYPE set(100) GRANULARITY 2",
        ),
        (
            object(ObjectType::Constraint, "positive", Some("events")),
            "ADD CONSTRAINT `positive` CHECK price >= 0",
        ),
    ] {
        let ddl = schema.generate_ddl(&object).await.expect(expected);
        assert!(ddl.contains(expected), "{ddl}");
    }

    let dependencies = schema
        .get_dependencies(&object(ObjectType::Table, "events", None))
        .await
        .expect("dependencies");
    assert!(
        dependencies
            .iter()
            .any(|dependency| dependency.dependent.name == "copied"),
        "{dependencies:?}"
    );
    server
        .run(&format!("DROP DATABASE {} SYNC", server.database))
        .await;
}

#[tokio::test]
async fn cells_and_rows_change_one_at_a_time() {
    let Some(server) = Server::open("cells").await else {
        return;
    };
    fill(&server).await;
    server
        .run("INSERT INTO events (id, kind, price) VALUES (1, 'a', 1.5)")
        .await;
    let connection = &server.connection;
    let result = connection
        .query("SELECT id, kind, price, note FROM events WHERE id = 3", &[])
        .await
        .expect("row");
    let row = zqlz_core::RowIdentifier::FullRow(
        result
            .columns
            .iter()
            .map(|column| column.name.clone())
            .zip(result.rows[0].values.clone())
            .collect(),
    );
    let changed = connection
        .update_cell(zqlz_core::CellUpdateRequest {
            table_name: format!("{}.events", server.database),
            column_name: "price".to_string(),
            new_value: Some(Value::String("9.25".to_string())),
            row_identifier: row,
            column_type: Some("Decimal(10, 2)".to_string()),
            row_column_types: Vec::new(),
        })
        .await
        .expect("update");
    assert_eq!(changed, 1);
    assert_eq!(
        server.value("SELECT price FROM events WHERE id = 3").await,
        "9.25"
    );
    server
        .run(&format!("DROP DATABASE {} SYNC", server.database))
        .await;
}

#[tokio::test]
async fn sessions_keep_settings_and_temporary_tables() {
    let Some(server) = Server::open("session").await else {
        return;
    };
    server.run("SET max_threads = 3").await;
    assert_eq!(server.value("SELECT getSetting('max_threads')").await, "3");
    server
        .run("CREATE TEMPORARY TABLE kept AS SELECT 7 AS n")
        .await;
    assert_eq!(server.value("SELECT n FROM kept").await, "7");
    server.run("USE system").await;
    assert_eq!(server.value("SELECT currentDatabase()").await, "system");
    let error = server
        .connection
        .query(
            "SELECT throwIf(number = 3, 'too far') FROM numbers(10)",
            &[],
        )
        .await
        .expect_err("it throws");
    assert!(error.to_string().contains("too far"), "{error}");
    server
        .run(&format!("DROP DATABASE {} SYNC", server.database))
        .await;
}

#[tokio::test]
async fn table_forms_do_what_they_say() {
    let Some(server) = Server::open("tables").await else {
        return;
    };
    let database = server.database.as_str();
    // The next change would not wait for the one before.
    server.run("SET mutations_sync = 1").await;
    server
        .submit(
            "table",
            Create,
            None,
            &[
                ("database", database),
                ("name", "orders"),
                (
                    "columns",
                    "id UInt64,\nday Date,\nprice Decimal(10, 2),\nnote String",
                ),
                ("order_by", "id"),
                ("partition_by", "toYYYYMM(day)"),
                ("settings", "index_granularity=1024"),
                ("comment", "What was sold"),
            ],
        )
        .await;
    let orders = || Some(server.object("table", "orders"));
    let of_orders = |kind: &str, name: &str| Some(server.part_of("orders", kind, name));
    server
        .run("INSERT INTO orders VALUES (1, '2024-01-01', 1, 'a'), (2, '2024-02-01', 2, 'b')")
        .await;
    server
        .run("INSERT INTO orders VALUES (3, '2024-01-02', 3, 'c')")
        .await;

    // Columns.
    server
        .submit(
            "column",
            Create,
            None,
            &[
                ("database", database),
                ("table", "orders"),
                ("name", "tag"),
                ("type", "String"),
            ],
        )
        .await;
    server
        .submit(
            "column",
            Edit,
            of_orders("column", "tag"),
            &[
                ("name", "label"),
                ("type", "LowCardinality(String)"),
                ("default_kind", "DEFAULT"),
                ("default_expression", "'none'"),
                ("comment", "A label"),
                ("codec", "ZSTD(3)"),
            ],
        )
        .await;
    assert_eq!(
        server
            .value(&format!("SELECT concat(type, default_expression, comment, compression_codec) FROM system.columns WHERE database = '{database}' AND name = 'label'"))
            .await,
        "LowCardinality(String)'none'A labelCODEC(ZSTD(3))"
    );
    server
        .submit(
            "column_materialize",
            Edit,
            of_orders("column", "label"),
            &[],
        )
        .await;
    server
        .submit(
            "column_clear",
            Drop,
            of_orders("column", "label"),
            &[("partition", "202402")],
        )
        .await;
    server
        .submit("column", Drop, of_orders("column", "label"), &[])
        .await;

    // What speeds up reads, and what guards writes.
    server
        .submit(
            "index",
            Create,
            None,
            &[
                ("database", database),
                ("table", "orders"),
                ("name", "by_note"),
                ("expression", "note"),
                ("type", "bloom_filter"),
            ],
        )
        .await;
    server
        .submit(
            "index_materialize",
            Edit,
            of_orders("index", "by_note"),
            &[],
        )
        .await;
    server
        .submit(
            "index",
            Edit,
            of_orders("index", "by_note"),
            &[("granularity", "4")],
        )
        .await;
    assert_eq!(
        server
            .value(&format!(
                "SELECT granularity FROM system.data_skipping_indices WHERE database = '{database}'"
            ))
            .await,
        "4"
    );
    server
        .submit(
            "index_clear",
            Drop,
            of_orders("index", "by_note"),
            &[("partition", "202402")],
        )
        .await;
    server
        .submit("index", Drop, of_orders("index", "by_note"), &[])
        .await;
    server
        .submit(
            "projection",
            Create,
            None,
            &[
                ("database", database),
                ("table", "orders"),
                ("name", "by_day"),
                ("query", "SELECT day, sum(price) GROUP BY day"),
            ],
        )
        .await;
    server
        .submit(
            "projection_materialize",
            Edit,
            of_orders("projection", "by_day"),
            &[],
        )
        .await;
    server
        .submit(
            "projection_clear",
            Drop,
            of_orders("projection", "by_day"),
            &[("partition", "202402")],
        )
        .await;
    server
        .submit("projection", Drop, of_orders("projection", "by_day"), &[])
        .await;
    server
        .submit(
            "constraint",
            Create,
            None,
            &[
                ("database", database),
                ("table", "orders"),
                ("name", "not_free"),
                ("expression", "price > 0"),
            ],
        )
        .await;
    server
        .submit("constraint", Drop, of_orders("constraint", "not_free"), &[])
        .await;
    // Statistics were an experiment before.
    if server.version >= (25, 9) {
        server
            .submit(
                "statistics",
                Create,
                None,
                &[
                    ("database", database),
                    ("table", "orders"),
                    ("columns", "price"),
                ],
            )
            .await;
        server
            .submit(
                "statistics",
                Edit,
                of_orders("statistics", "price"),
                &[("types", "uniq")],
            )
            .await;
        server
            .submit(
                "statistics_materialize",
                Edit,
                of_orders("statistics", "price"),
                &[],
            )
            .await;
        server
            .submit(
                "statistics_clear",
                Drop,
                of_orders("statistics", "price"),
                &[],
            )
            .await;
        server
            .submit("statistics", Drop, of_orders("statistics", "price"), &[])
            .await;
    }

    // The table itself.
    server
        .submit(
            "table",
            Edit,
            orders(),
            &[("comment", "Sold"), ("ttl", "day + INTERVAL 30 YEAR")],
        )
        .await;
    server.submit("table", Edit, orders(), &[("ttl", "")]).await;
    server
        .submit("table_optimize", Edit, orders(), &[("final", "true")])
        .await;
    server
        .submit(
            "table_mutation",
            Edit,
            orders(),
            &[
                ("action", "Update rows"),
                ("assignments", "note = 'z'"),
                ("condition", "id = 1"),
                ("wait", "true"),
            ],
        )
        .await;
    assert_eq!(
        server.value("SELECT note FROM orders WHERE id = 1").await,
        "z"
    );
    server
        .submit(
            "table_copy",
            Edit,
            orders(),
            &[("content", "Structure and data (inserted again)")],
        )
        .await;
    assert_eq!(server.value("SELECT count() FROM orders_copy").await, "3");
    server
        .submit(
            "table_exchange",
            Edit,
            orders(),
            &[("other", "orders_copy")],
        )
        .await;
    server
        .submit(
            "table_command",
            Edit,
            orders(),
            &[("command", "Stop merges")],
        )
        .await;
    server
        .submit(
            "table_command",
            Edit,
            orders(),
            &[("command", "Start merges")],
        )
        .await;
    server
        .submit(
            "table_freeze",
            Edit,
            orders(),
            &[("backup_name", "zqlz_tables")],
        )
        .await;
    server
        .submit(
            "table_freeze",
            Edit,
            orders(),
            &[("action", "Unfreeze"), ("backup_name", "zqlz_tables")],
        )
        .await;

    // Partitions and parts.
    let january = server.listed("partition", "202401").await;
    assert_eq!(january.signature.as_deref(), Some("orders"));
    server
        .submit("partition_optimize", Edit, Some(january.clone()), &[])
        .await;
    server
        .submit(
            "partition_copy",
            Edit,
            Some(january.clone()),
            &[("target_table", "orders_copy")],
        )
        .await;
    server
        .submit(
            "partition_clear",
            Drop,
            Some(january.clone()),
            &[("target_name", "note")],
        )
        .await;
    server
        .submit(
            "partition_freeze",
            Edit,
            Some(january.clone()),
            &[("backup_name", "zqlz_part")],
        )
        .await;
    server
        .submit("partition_detach", Edit, Some(january.clone()), &[])
        .await;
    let detached = server
        .schema()
        .list_objects_panel_data_for_kind(Some(database), "detached_part")
        .await
        .expect("detached parts");
    for row in &detached.rows {
        server
            .submit("detached_part", Edit, row.object_ref.clone(), &[])
            .await;
    }
    assert_eq!(server.value("SELECT count() FROM orders").await, "3");
    let parts = server
        .schema()
        .list_objects_panel_data_for_kind(Some(database), "part")
        .await
        .expect("parts");
    let part = parts
        .rows
        .iter()
        .filter_map(|row| row.object_ref.clone())
        .find(|part| part.name.starts_with("202402") && part.signature.as_deref() == Some("orders"))
        .expect("a part of February");
    server.submit("part_detach", Edit, Some(part), &[]).await;
    let detached = server
        .schema()
        .list_objects_panel_data_for_kind(Some(database), "detached_part")
        .await
        .expect("detached parts");
    server
        .submit(
            "detached_part",
            Drop,
            detached.rows[0].object_ref.clone(),
            &[],
        )
        .await;
    server.submit("partition", Drop, Some(january), &[]).await;
    assert_eq!(server.value("SELECT count() FROM orders").await, "0");

    // Away, and back again.
    server
        .submit("table_detach", Edit, orders(), &[("permanently", "true")])
        .await;
    let detached = server.object("detached_table", "orders");
    server
        .submit("detached_table", Edit, Some(detached), &[])
        .await;
    server.submit("table_truncate", Drop, orders(), &[]).await;
    server.submit("table", Drop, orders(), &[]).await;
    let dropped = server.listed("dropped_table", "orders").await;
    server
        .submit("dropped_table", Edit, Some(dropped), &[])
        .await;
    server
        .run(&format!("DROP DATABASE IF EXISTS {database}_other SYNC"))
        .await;
    server
        .run(&format!("CREATE DATABASE {database}_other"))
        .await;
    server
        .submit(
            "table_move",
            Edit,
            orders(),
            &[("target_database", &format!("{database}_other"))],
        )
        .await;
    server
        .submit(
            "database",
            Edit,
            Some(ObjectsPanelObjectRef::new(
                "database",
                format!("{database}_other"),
            )),
            &[
                ("name", &format!("{database}_renamed")),
                (
                    "comment",
                    if server.version >= (25, 1) {
                        "Elsewhere"
                    } else {
                        ""
                    },
                ),
            ],
        )
        .await;
    server
        .submit(
            "database",
            Drop,
            Some(ObjectsPanelObjectRef::new(
                "database",
                format!("{database}_renamed"),
            )),
            &[("sync", "true")],
        )
        .await;
    server
        .submit(
            "database_truncate",
            Drop,
            Some(ObjectsPanelObjectRef::new("database", database)),
            &[],
        )
        .await;
    server
        .submit(
            "database",
            Drop,
            Some(ObjectsPanelObjectRef::new("database", database)),
            &[],
        )
        .await;
}

#[tokio::test]
async fn view_and_object_forms_do_what_they_say() {
    let Some(server) = Server::open("objects").await else {
        return;
    };
    fill(&server).await;
    let database = server.database.as_str();

    server
        .submit(
            "view",
            Create,
            None,
            &[
                ("database", database),
                ("name", "cheap"),
                ("query", "SELECT id, price FROM events WHERE price < 2"),
            ],
        )
        .await;
    let cheap = || Some(server.object("view", "cheap"));
    let definition =
        format!("CREATE OR REPLACE VIEW {database}.cheap AS SELECT id FROM {database}.events");
    server
        .submit("view", Edit, cheap(), &[("definition", &definition)])
        .await;
    assert_eq!(server.value("SELECT count() FROM cheap").await, "5");
    server
        .submit("view_rename", Edit, cheap(), &[("name", "all_events")])
        .await;
    server
        .submit("view", Drop, Some(server.object("view", "all_events")), &[])
        .await;

    server
        .submit(
            "materialized_view",
            Create,
            None,
            &[
                ("database", database),
                ("name", "totals"),
                (
                    "query",
                    "SELECT kind, sum(price) AS total FROM events GROUP BY kind",
                ),
                ("engine", "SummingMergeTree"),
                ("order_by", "kind"),
                ("populate", "true"),
            ],
        )
        .await;
    let totals = || Some(server.object("materialized_view", "totals"));
    server
        .submit(
            "materialized_view",
            Edit,
            totals(),
            &[("query", &format!("SELECT kind, sum(price) AS total FROM {database}.events WHERE price > 1 GROUP BY kind"))],
        )
        .await;
    server
        .submit("materialized_view", Drop, totals(), &[])
        .await;
    if server.version >= (24, 10) {
        server
            .submit(
                "materialized_view",
                Create,
                None,
                &[
                    ("database", database),
                    ("name", "nightly"),
                    (
                        "query",
                        "SELECT kind, count() AS n FROM events GROUP BY kind",
                    ),
                    ("engine", "MergeTree"),
                    ("order_by", "kind"),
                    ("refresh", "EVERY 1 DAY"),
                ],
            )
            .await;
        let nightly = server.listed("view_refresh", "nightly").await;
        server
            .submit(
                "view_refresh",
                Edit,
                Some(nightly.clone()),
                &[("command", "Refresh now")],
            )
            .await;
        server
            .submit(
                "view_refresh",
                Edit,
                Some(nightly),
                &[("command", "Stop refreshing")],
            )
            .await;
    }

    server
        .submit(
            "dictionary",
            Create,
            None,
            &[
                ("database", database),
                ("name", "kinds"),
                ("columns", "id UInt64,\nkind String DEFAULT '?'"),
                (
                    "source_parameters",
                    &format!(
                        "TABLE=events\nDB={database}\nUSER=default\nPASSWORD={}",
                        env("CH_CONTRACT_PASSWORD", "zqlz")
                    ),
                ),
                ("layout", "HASHED"),
                ("comment", "Kinds by ID"),
            ],
        )
        .await;
    assert_eq!(
        server
            .value(&format!(
                "SELECT dictGet('{database}.kinds', 'kind', toUInt64(3))"
            ))
            .await,
        "b"
    );
    let kinds = || Some(server.object("dictionary", "kinds"));
    server
        .submit("dictionary_command", Edit, kinds(), &[])
        .await;
    server
        .submit("dictionary_rename", Edit, kinds(), &[("name", "names")])
        .await;
    server
        .submit(
            "dictionary",
            Drop,
            Some(server.object("dictionary", "names")),
            &[],
        )
        .await;

    server
        .submit(
            "function",
            Create,
            None,
            &[
                ("name", "zqlz_plus"),
                ("arguments", "x, y"),
                ("expression", "x + y"),
            ],
        )
        .await;
    let plus = || Some(ObjectsPanelObjectRef::new("function", "zqlz_plus"));
    server
        .submit(
            "function",
            Edit,
            plus(),
            &[(
                "definition",
                "CREATE OR REPLACE FUNCTION zqlz_plus AS (x, y) -> x + y + 1",
            )],
        )
        .await;
    assert_eq!(server.value("SELECT zqlz_plus(1, 1)").await, "3");
    server.submit("function", Drop, plus(), &[]).await;

    server
        .submit(
            "named_collection",
            Create,
            None,
            &[
                ("name", "zqlz_objects"),
                ("values", "host=db\nport=1"),
                ("fixed", "host"),
            ],
        )
        .await;
    let collection = || {
        Some(ObjectsPanelObjectRef::new(
            "named_collection",
            "zqlz_objects",
        ))
    };
    server
        .submit(
            "named_collection",
            Edit,
            collection(),
            &[("values", "user=me"), ("deleted", "port")],
        )
        .await;
    server
        .submit("named_collection", Drop, collection(), &[])
        .await;

    if server.version >= (24, 11) {
        server
            .submit(
                "resource",
                Create,
                None,
                &[("name", "zqlz_reads"), ("operations", "READ ANY DISK")],
            )
            .await;
        server
            .submit("workload", Create, None, &[("name", "zqlz_all")])
            .await;
        server
            .submit(
                "workload",
                Create,
                None,
                &[
                    ("name", "zqlz_small"),
                    ("parent", "zqlz_all"),
                    ("settings", "weight = 3"),
                ],
            )
            .await;
        server
            .submit(
                "workload",
                Edit,
                Some(ObjectsPanelObjectRef::new("workload", "zqlz_small")),
                &[(
                    "definition",
                    "CREATE OR REPLACE WORKLOAD zqlz_small IN zqlz_all SETTINGS weight = 4",
                )],
            )
            .await;
        for (kind, name) in [
            ("workload", "zqlz_small"),
            ("workload", "zqlz_all"),
            ("resource", "zqlz_reads"),
        ] {
            server
                .submit(
                    kind,
                    Drop,
                    Some(ObjectsPanelObjectRef::new(kind, name)),
                    &[],
                )
                .await;
        }
    }
    if server.version >= (27, 1) {
        server
            .submit(
                "handler",
                Create,
                None,
                &[
                    ("name", "zqlz_one"),
                    ("url", "/zqlz_one"),
                    ("query", "SELECT 1"),
                ],
            )
            .await;
        server
            .submit(
                "handler",
                Edit,
                Some(ObjectsPanelObjectRef::new("handler", "zqlz_one")),
                &[(
                    "definition",
                    "CREATE HANDLER zqlz_one URL '/zqlz_one' AS SELECT 2",
                )],
            )
            .await;
        server
            .submit(
                "handler",
                Drop,
                Some(ObjectsPanelObjectRef::new("handler", "zqlz_one")),
                &[],
            )
            .await;
    }

    server
        .submit(
            "setting",
            Edit,
            Some(ObjectsPanelObjectRef::new("setting", "max_threads")),
            &[("value", "2")],
        )
        .await;
    assert_eq!(server.value("SELECT getSetting('max_threads')").await, "2");
    server
        .submit(
            "system_command",
            Create,
            None,
            &[("command", "DROP MARK CACHE")],
        )
        .await;
    server.run(&format!("DROP DATABASE {database} SYNC")).await;
}

#[tokio::test]
async fn access_forms_do_what_they_say() {
    let Some(server) = Server::open("access").await else {
        return;
    };
    fill(&server).await;
    let database = server.database.as_str();
    for sql in [
        "DROP USER IF EXISTS zqlz_ann, zqlz_anna",
        "DROP ROLE IF EXISTS zqlz_reader",
        "DROP QUOTA IF EXISTS zqlz_quota",
        "DROP SETTINGS PROFILE IF EXISTS zqlz_profile",
    ] {
        server.run(sql).await;
    }
    let named = |kind: &str, name: &str| Some(ObjectsPanelObjectRef::new(kind, name));
    server
        .submit(
            "role",
            Create,
            None,
            &[
                ("name", "zqlz_reader"),
                ("settings", "max_threads = 4 MAX 8"),
            ],
        )
        .await;
    server
        .submit(
            "user",
            Create,
            None,
            &[
                ("name", "zqlz_ann"),
                ("password", "se'cret"),
                ("host_kind", "IP"),
                ("hosts", "127.0.0.1\n::1"),
                ("roles", "zqlz_reader"),
                ("default_database", database),
                ("valid_until", "2099-01-01"),
                ("settings", "max_memory_usage = 1000000000"),
            ],
        )
        .await;
    // Before, a user's settings could only be replaced together.
    let changes_settings = server.version >= (25, 1);
    server
        .submit(
            "user",
            Edit,
            named("user", "zqlz_ann"),
            &[
                ("name", "zqlz_anna"),
                ("auth_method", "sha256_password"),
                ("password", "other"),
                ("host_kind", "ANY"),
                ("default_roles", "zqlz_reader"),
                ("default_database", ""),
                (
                    "settings",
                    if changes_settings {
                        "max_threads = 2"
                    } else {
                        ""
                    },
                ),
            ],
        )
        .await;
    server
        .submit(
            "role",
            Edit,
            named("role", "zqlz_reader"),
            &[(
                "definition",
                "ALTER ROLE zqlz_reader SETTINGS max_threads = 5",
            )],
        )
        .await;
    server
        .submit(
            "grant",
            Create,
            None,
            &[
                ("privileges", "SELECT(id, price)"),
                ("on", &format!("{database}.events")),
                ("to", "zqlz_reader"),
            ],
        )
        .await;
    server
        .submit(
            "grant_to",
            Edit,
            named("user", "zqlz_anna"),
            &[
                ("privileges", "SHOW TABLES"),
                ("on", &format!("{database}.*")),
            ],
        )
        .await;
    server
        .submit(
            "role_grant",
            Create,
            None,
            &[
                ("roles", "zqlz_reader"),
                ("to", "zqlz_anna"),
                ("admin_option", "true"),
            ],
        )
        .await;
    let grants = server
        .schema()
        .list_objects_panel_data_for_kind(None, "grant")
        .await
        .expect("grants");
    let revoked: Vec<_> = grants
        .rows
        .iter()
        .filter_map(|row| row.object_ref.clone())
        .filter(|grant| {
            matches!(
                grant.signature.as_deref(),
                Some("zqlz_reader" | "zqlz_anna")
            )
        })
        .collect();
    assert_eq!(revoked.len(), 3, "{revoked:?}");
    for grant in revoked {
        server.submit("grant", Drop, Some(grant), &[]).await;
    }
    assert_eq!(
        server.value("SELECT count() FROM system.grants WHERE user_name = 'zqlz_anna' OR role_name = 'zqlz_reader'").await,
        "0"
    );

    server
        .submit(
            "row_policy",
            Create,
            None,
            &[
                ("name", "zqlz_own"),
                ("database", database),
                ("table", "events"),
                ("using", "id = 1"),
                ("to", "zqlz_anna"),
            ],
        )
        .await;
    let own = server.listed("row_policy", "zqlz_own").await;
    server
        .submit(
            "row_policy",
            Edit,
            Some(own.clone()),
            &[("definition", &format!("ALTER ROW POLICY zqlz_own ON {database}.events FOR SELECT USING id = 2 TO zqlz_anna"))],
        )
        .await;
    server.submit("row_policy", Drop, Some(own), &[]).await;
    server
        .submit(
            "row_policy",
            Create,
            None,
            &[
                ("name", "zqlz_every"),
                ("database", database),
                ("table", "*"),
                ("using", "1"),
                ("to", "ALL"),
            ],
        )
        .await;
    let every = server.listed("row_policy", "zqlz_every").await;
    server.submit("row_policy", Drop, Some(every), &[]).await;

    server
        .submit(
            "settings_profile",
            Create,
            None,
            &[
                ("name", "zqlz_profile"),
                ("settings", "max_threads = 3\nmax_memory_usage = 1 CONST"),
                ("to", "zqlz_anna"),
            ],
        )
        .await;
    server
        .submit(
            "settings_profile",
            Edit,
            named("settings_profile", "zqlz_profile"),
            &[(
                "definition",
                "ALTER SETTINGS PROFILE zqlz_profile SETTINGS max_threads = 1",
            )],
        )
        .await;
    server
        .submit(
            "quota",
            Create,
            None,
            &[
                ("name", "zqlz_quota"),
                ("keyed_by", "user_name"),
                (
                    "limits",
                    "1 hour MAX queries = 100, errors = 10\n1 day TRACKING ONLY",
                ),
                ("to", "zqlz_anna"),
            ],
        )
        .await;
    server
        .submit(
            "quota",
            Edit,
            named("quota", "zqlz_quota"),
            &[(
                "definition",
                "ALTER QUOTA zqlz_quota FOR INTERVAL 1 hour MAX queries = 5",
            )],
        )
        .await;
    let role_grants = server
        .schema()
        .list_objects_panel_data_for_kind(None, "role_grant")
        .await
        .expect("role grants");
    let reader = role_grants
        .rows
        .iter()
        .filter_map(|row| row.object_ref.clone())
        .find(|grant| grant.signature.as_deref() == Some("zqlz_anna"))
        .expect("a role grant");
    server.submit("role_grant", Drop, Some(reader), &[]).await;
    for (kind, name) in [
        ("quota", "zqlz_quota"),
        ("settings_profile", "zqlz_profile"),
        ("user", "zqlz_anna"),
        ("role", "zqlz_reader"),
    ] {
        server.submit(kind, Drop, named(kind, name), &[]).await;
    }
    server.run(&format!("DROP DATABASE {database} SYNC")).await;
}

#[tokio::test]
async fn a_running_query_can_be_stopped() {
    let Some(server) = Server::open("cancel").await else {
        return;
    };
    let connection = server.connection.clone();
    let query = tokio::spawn(async move {
        connection
            .query(
                "SELECT count() FROM numbers(10000000000000) WHERE sipHash64(number) = 1",
                &[],
            )
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(server.connection.is_busy());
    let processes = server
        .schema()
        .list_objects_panel_data_for_kind(None, "process")
        .await
        .expect("the catalog is read while the query runs");
    assert!(
        processes
            .rows
            .iter()
            .any(|row| row.values["query"].contains("sipHash64"))
    );
    server
        .connection
        .cancel_handle()
        .expect("something to cancel")
        .cancel();
    let stopped = tokio::time::timeout(std::time::Duration::from_secs(10), query)
        .await
        .expect("it stops")
        .expect("no panic");
    assert!(stopped.is_err());
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(
        server.value("SELECT count() FROM system.processes WHERE query LIKE '%sipHash64%' AND query NOT LIKE '%system.processes%'").await,
        "0"
    );
    assert_eq!(server.value("SELECT 1").await, "1");
    server
        .run(&format!("DROP DATABASE {} SYNC", server.database))
        .await;
}

#[tokio::test]
async fn backups_can_be_made_and_restored() {
    let Some(server) = Server::open("backup").await else {
        return;
    };
    // The kind of backup that needs no folder on the server is newer. It stays in the session,
    // which only one host of a cluster has.
    if server.version < (25, 1) {
        return;
    }
    fill(&server).await;
    let database = server.database.as_str();
    server
        .submit(
            "table_backup",
            Edit,
            Some(server.object("table", "events")),
            &[
                ("destination", "Memory('zqlz')"),
                ("cluster", ""),
                ("async", "false"),
            ],
        )
        .await;
    server
        .submit(
            "restore",
            Create,
            None,
            &[
                ("name", &format!("{database}.events")),
                ("new_name", &format!("{database}.again")),
                ("destination", "Memory('zqlz')"),
                ("cluster", ""),
                ("async", "false"),
            ],
        )
        .await;
    assert_eq!(server.value("SELECT count() FROM again").await, "5");
    server.run(&format!("DROP DATABASE {database} SYNC")).await;
}

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Every type comes back as it was, and can be written to a cell again.
#[tokio::test]
async fn values_of_every_type_can_be_edited() {
    let Some(server) = Server::open("types").await else {
        return;
    };
    let columns = [
        ("i8", "Int8", "-128", "127"),
        ("u64", "UInt64", "18446744073709551615", "3"),
        (
            "i256",
            "Int256",
            "-57896044618658097711785492504343953926634992332820282019728792003956564819968",
            "1",
        ),
        ("f64", "Float64", "0.1", "2.5"),
        (
            "dec",
            "Decimal(38, 10)",
            "12345678901234567890.0123456789",
            "1.5",
        ),
        ("flag", "Bool", "true", "false"),
        ("day", "Date", "'2024-02-29'", "2024-03-01"),
        (
            "at",
            "DateTime64(6, 'UTC')",
            "'2024-02-29 12:34:56.123456'",
            "2024-03-01 00:00:00.5",
        ),
        ("text", "String", "'it''s \\\\ `odd`'", "x'y\\z"),
        ("maybe", "Nullable(String)", "NULL", "now set"),
        ("low", "LowCardinality(Nullable(String))", "'a'", "b"),
        (
            "id",
            "UUID",
            "'61f0c404-5cb3-11e7-907b-a6006ad3dba0'",
            "61f0c404-5cb3-11e7-907b-a6006ad3dba1",
        ),
        ("v4", "IPv4", "'10.0.0.1'", "10.0.0.2"),
        ("v6", "IPv6", "'::1'", "::2"),
        ("choice", "Enum8('new' = 1, 'done' = 2)", "'new'", "done"),
        ("list", "Array(Nullable(Int32))", "[1, NULL]", "[3,4]"),
        ("pairs", "Map(String, UInt8)", "map('k', 1)", "{'k':2}"),
        ("tup", "Tuple(a UInt8, b String)", "(1, 'x')", "(2,'y')"),
        ("place", "Point", "(1, 2)", "(3,4)"),
    ];
    let definitions: Vec<_> = columns
        .iter()
        .map(|(name, data_type, ..)| format!("{name} {data_type}"))
        .collect();
    let values: Vec<_> = columns.iter().map(|(_, _, value, _)| *value).collect();
    server
        .run(&format!(
            "CREATE TABLE every (k UInt8, {}) ENGINE = MergeTree ORDER BY k",
            definitions.join(", ")
        ))
        .await;
    server
        .run(&format!(
            "INSERT INTO every SELECT 1, {}",
            values.join(", ")
        ))
        .await;
    // A copy of the row, which must stay as it is where the server can tell them apart.
    let copies = if server.version >= (25, 8) { 2 } else { 1 };
    if copies > 1 {
        server.run("INSERT INTO every SELECT * FROM every").await;
    }
    for (column, data_type, _, new_value) in columns {
        let result = server
            .connection
            .query("SELECT * FROM every ORDER BY ALL LIMIT 1", &[])
            .await
            .expect("row");
        let row = result
            .columns
            .iter()
            .map(|column| column.name.clone())
            .zip(result.rows[0].values.clone())
            .collect();
        let changed = server
            .connection
            .update_cell(zqlz_core::CellUpdateRequest {
                table_name: format!("{}.every", server.database),
                column_name: column.to_string(),
                column_type: Some(data_type.to_string()),
                row_column_types: Vec::new(),
                new_value: Some(Value::String(new_value.to_string())),
                row_identifier: zqlz_core::RowIdentifier::FullRow(row),
            })
            .await
            .unwrap_or_else(|error| panic!("{column}: {error}"));
        assert_eq!(changed, 1, "{column}");
        let text = quoted(new_value);
        // A map is the one type that text cannot be cast to.
        let expected = if data_type.starts_with("Map") {
            text
        } else {
            format!("toString(CAST({text}, {}))", quoted(data_type))
        };
        let written = server
            .value(&format!(
                "SELECT count() FROM every WHERE toString({column}) = {expected}"
            ))
            .await;
        assert_eq!(written, "1", "{column} of one row is {new_value}");
        server
            .run("TRUNCATE TABLE every SETTINGS mutations_sync = 1")
            .await;
        for _ in 0..copies {
            server
                .run(&format!(
                    "INSERT INTO every SELECT 1, {}",
                    values.join(", ")
                ))
                .await;
        }
    }
    server
        .run(&format!("DROP DATABASE {} SYNC", server.database))
        .await;
}

/// As the app deletes a row that has no key.
#[tokio::test]
async fn one_of_several_equal_rows_can_be_deleted() {
    let Some(server) = Server::open("copies").await else {
        return;
    };
    server
        .run("CREATE TABLE copies (k UInt8, v String) ENGINE = MergeTree ORDER BY k")
        .await;
    for _ in 0..3 {
        server.run("INSERT INTO copies VALUES (1, 'a')").await;
    }
    server.run("INSERT INTO copies VALUES (2, 'b')").await;
    let table = format!("{}.copies", server.database);
    let delete = async |key: i64, text: &str| {
        let condition = "k = ? AND v = ?";
        let scope = server.connection.single_row_dml_scope(&table, condition);
        let (condition, suffix) = scope.apply(condition);
        server
            .connection
            .execute(
                &format!("DELETE FROM {table} WHERE {condition}{suffix}"),
                &[Value::Int64(key), Value::String(text.to_string())],
            )
            .await
    };
    let deleted = delete(1, "a").await;
    if server.version >= (25, 8) {
        deleted.expect("one of three");
        assert_eq!(
            server.value("SELECT count() FROM copies WHERE k = 1").await,
            "2"
        );
    } else {
        let error = deleted.expect_err("cannot choose");
        assert!(error.to_string().contains("exactly the same"), "{error}");
        assert_eq!(
            server.value("SELECT count() FROM copies WHERE k = 1").await,
            "3"
        );
    }
    delete(2, "b").await.expect("the only one");
    assert_eq!(
        server.value("SELECT count() FROM copies WHERE k = 2").await,
        "0"
    );
    server
        .run(&format!("DROP DATABASE {} SYNC", server.database))
        .await;
}

#[tokio::test]
async fn replicated_tables_and_databases_can_be_controlled() {
    if std::env::var("CH_CONTRACT_CLUSTER").is_err() {
        return;
    }
    let Some(server) = Server::open("replicated").await else {
        return;
    };
    let database = server.database.as_str();
    server
        .run(&format!("CREATE TABLE orders (id UInt64) ENGINE = ReplicatedMergeTree('/zqlz/{database}/orders', '{{replica}}') ORDER BY id"))
        .await;
    server.run("INSERT INTO orders VALUES (1), (2)").await;
    let orders = server.listed("replica", "orders").await;
    for command in [
        "SYNC REPLICA",
        "RESTART REPLICA",
        "STOP FETCHES",
        "START FETCHES",
    ] {
        server
            .submit(
                "replica_command",
                Edit,
                Some(orders.clone()),
                &[("command", command)],
            )
            .await;
    }
    let forget = server
        .statements("replica_drop", Drop, Some(orders), &[("replica", "lost")])
        .await;
    assert_eq!(
        forget,
        [format!(
            "SYSTEM DROP REPLICA 'lost' FROM TABLE `{database}`.`orders`"
        )]
    );

    let cluster = env("CH_CONTRACT_CLUSTER", "");
    server
        .run(&format!("CREATE TABLE everywhere AS orders ENGINE = Distributed({cluster}, {database}, orders, id)"))
        .await;
    assert_eq!(server.value("SELECT sum(id) FROM everywhere").await, "3");

    let replicated = format!("{database}_shared");
    server
        .run(&format!("DROP DATABASE IF EXISTS {replicated} SYNC"))
        .await;
    server
        .run(&format!("CREATE DATABASE {replicated} ENGINE = Replicated('/zqlz/{replicated}', '{{shard}}', '{{replica}}')"))
        .await;
    let listed = server
        .schema()
        .list_objects_panel_data_for_kind(None, "database_replica")
        .await
        .expect("replicated databases");
    // Listed since version 25.8.
    if let Some(row) = listed.rows.iter().find(|row| row.name == replicated) {
        server
            .submit(
                "database_replica_command",
                Edit,
                row.object_ref.clone(),
                &[("command", "SYNC DATABASE REPLICA")],
            )
            .await;
    }
    for name in [&replicated, &server.database] {
        server.run(&format!("DROP DATABASE {name} SYNC")).await;
    }
}

#[tokio::test]
async fn tls_checks_the_server_and_can_sign_in() {
    let (Some(plain), Ok(port), Ok(folder)) = (
        config("default"),
        std::env::var("CH_CONTRACT_TLS_PORT"),
        std::env::var("CH_CONTRACT_TLS_DIR"),
    ) else {
        return;
    };
    let port = port.parse().expect("port");
    let connect = async |host: &str, params: &[(&str, &str)]| {
        let mut config = ConnectionConfig {
            host: host.to_string(),
            port,
            ..plain.clone()
        };
        for (name, value) in params {
            let value = value.replace("{dir}", &folder);
            config.params.insert((*name).to_string(), value);
        }
        if params.iter().any(|(name, _)| *name == "auth_method") {
            config.username = Some("zqlz_cert".to_string());
            config.password = None;
        }
        let connection = ClickHouseDriver::new().connect(&config).await?;
        let result = connection.query("SELECT currentUser()", &[]).await?;
        Ok::<_, zqlz_core::ZqlzError>(result.rows[0].values[0].to_string())
    };
    let ca = ("ssl_ca_cert", "{dir}/ca.crt");
    assert_eq!(
        connect("localhost", &[("ssl_mode", "verify-full"), ca])
            .await
            .expect("verified"),
        "default"
    );
    // The certificate is for `localhost`.
    connect("127.0.0.1", &[("ssl_mode", "verify-full"), ca])
        .await
        .expect_err("another name");
    connect("127.0.0.1", &[("ssl_mode", "verify-ca"), ca])
        .await
        .expect("the name does not matter");
    connect("localhost", &[("ssl_mode", "verify-full")])
        .await
        .expect_err("nobody vouches for it");
    connect("localhost", &[("ssl_mode", "require")])
        .await
        .expect("encrypted is enough");
    let user = connect(
        "localhost",
        &[
            ("ssl_mode", "verify-full"),
            ca,
            ("auth_method", "certificate"),
            ("ssl_client_cert", "{dir}/client.crt"),
            ("ssl_client_key", "{dir}/client.key"),
        ],
    )
    .await
    .expect("signed in with the certificate");
    assert_eq!(user, "zqlz_cert");
}
