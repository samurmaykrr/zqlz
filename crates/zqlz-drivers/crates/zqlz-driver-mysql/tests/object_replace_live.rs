//! Live open → save round trips through the shared replace engine. Gated on
//! `ZQLZ_OBJECT_REPLACE_LIVE=1`; `MYSQL_OBJECT_REPLACE_PORTS` lists the MySQL and MariaDB
//! servers to run against (root / `zqlz`, database `zqlz`).

use std::sync::Arc;

use zqlz_core::{
    Connection, ConnectionConfig, DatabaseDriver, DatabaseObject, ObjectType,
    apply_object_definition, replayable_object_ddl,
};
use zqlz_driver_mysql::MySqlDriver;

async fn connect(port: u16) -> Arc<dyn Connection> {
    let mut config = ConnectionConfig::new_mysql("127.0.0.1", port, "zqlz", "root");
    config.password = Some("zqlz".to_string());
    MySqlDriver::new()
        .connect(&config)
        .await
        .expect("connect to mysql")
}

async fn exec(connection: &Arc<dyn Connection>, sql: &str) {
    connection
        .execute(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("exec failed ({sql}): {error}"));
}

async fn scalar(connection: &Arc<dyn Connection>, sql: &str) -> String {
    let result = connection.query(sql, &[]).await.expect("query");
    result
        .rows
        .first()
        .and_then(|row| row.get(0))
        .map(|value| value.to_string())
        .unwrap_or_default()
}

fn object(object_type: ObjectType, name: &str) -> DatabaseObject {
    DatabaseObject {
        object_type,
        schema: Some("zqlz".to_string()),
        name: name.to_string(),
        signature: None,
    }
}

/// What the editor shows when the object is opened.
async fn opened_definition(connection: &Arc<dyn Connection>, object: &DatabaseObject) -> String {
    let ddl = connection
        .as_schema_introspection()
        .expect("introspection")
        .generate_ddl(object)
        .await
        .expect("generate ddl");
    replayable_object_ddl(connection.as_ref(), object, &ddl)
}

async fn round_trip(port: u16) {
    let connection = connect(port).await;
    for statement in [
        "DROP FUNCTION IF EXISTS answer",
        "DROP PROCEDURE IF EXISTS touch_items",
        "DROP VIEW IF EXISTS item_view",
        "DROP TABLE IF EXISTS items",
        "DROP EVENT IF EXISTS nightly",
        "CREATE TABLE items (id INT PRIMARY KEY, total INT)",
        "CREATE FUNCTION answer() RETURNS INT DETERMINISTIC NO SQL RETURN 1",
        "CREATE PROCEDURE touch_items() SELECT 1",
        "CREATE VIEW item_view AS SELECT 1 AS version",
        "CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW SET NEW.total = 1",
        "CREATE EVENT nightly ON SCHEDULE EVERY 1 DAY DO SELECT 1",
        "CREATE INDEX items_total ON items (total)",
    ] {
        exec(&connection, statement).await;
    }

    // Saving what was opened, unchanged, succeeds for every kind.
    for (object_type, name) in [
        (ObjectType::Function, "answer"),
        (ObjectType::Procedure, "touch_items"),
        (ObjectType::View, "item_view"),
        (ObjectType::Trigger, "items_bi"),
        (ObjectType::Event, "nightly"),
    ] {
        let object = object(object_type, name);
        let definition = opened_definition(&connection, &object).await;
        apply_object_definition(&connection, &object, &definition)
            .await
            .unwrap_or_else(|error| panic!("unchanged save of {name} failed on {port}: {error}"));
    }

    // An edit replaces the function; a broken edit leaves it working.
    let function = object(ObjectType::Function, "answer");
    apply_object_definition(
        &connection,
        &function,
        "CREATE FUNCTION answer() RETURNS INT DETERMINISTIC NO SQL RETURN 2",
    )
    .await
    .expect("edited save");
    assert_eq!(scalar(&connection, "SELECT answer()").await, "2");

    let broken = apply_object_definition(
        &connection,
        &function,
        "CREATE FUNCTION answer() RETURNS INT DETERMINISTIC NO SQL RETURNN 3",
    )
    .await;
    assert!(broken.is_err(), "broken save should fail on {port}");
    assert_eq!(scalar(&connection, "SELECT answer()").await, "2");

    // Indexes are dropped `ON` their table, which the objects panel passes as the signature.
    let index = DatabaseObject {
        signature: Some("items".to_string()),
        ..object(ObjectType::Index, "items_total")
    };
    let definition = opened_definition(&connection, &index).await;
    apply_object_definition(&connection, &index, &definition)
        .await
        .unwrap_or_else(|error| panic!("unchanged index save failed on {port}: {error}"));
    let index_columns = "SELECT COUNT(*) FROM information_schema.statistics \
        WHERE table_schema = 'zqlz' AND table_name = 'items' AND index_name = 'items_total'";
    apply_object_definition(
        &connection,
        &index,
        "CREATE INDEX items_total ON items (total, id)",
    )
    .await
    .expect("edited index save");
    assert_eq!(scalar(&connection, index_columns).await, "2");

    let broken = apply_object_definition(
        &connection,
        &index,
        "CREATE INDEX items_total ON items (missing_column)",
    )
    .await;
    assert!(broken.is_err(), "broken index save should fail on {port}");
    assert_eq!(scalar(&connection, index_columns).await, "2");
}

#[tokio::test]
async fn mysql_family_objects_save_back_unchanged() {
    if std::env::var("ZQLZ_OBJECT_REPLACE_LIVE").ok().as_deref() != Some("1") {
        return;
    }
    let ports = std::env::var("MYSQL_OBJECT_REPLACE_PORTS").unwrap_or_else(|_| "3306".to_string());
    for port in ports.split(',') {
        round_trip(port.trim().parse().expect("port")).await;
    }
}
