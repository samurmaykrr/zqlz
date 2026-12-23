//! Saving an existing view or trigger goes through the shared replace engine: an edited
//! definition replaces the object, and a broken one leaves the original in place.

use std::sync::Arc;

use zqlz_core::{Connection, DatabaseObject, ObjectType, apply_object_definition};
use zqlz_driver_sqlite::SqliteConnection;

async fn connection() -> Arc<dyn Connection> {
    let connection = SqliteConnection::open(":memory:").expect("open in-memory sqlite");
    for statement in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, total INTEGER)",
        "CREATE TABLE audit (note TEXT)",
        "CREATE VIEW item_totals AS SELECT 1 AS version",
        "CREATE TRIGGER items_ai AFTER INSERT ON items BEGIN INSERT INTO audit VALUES ('v1'); END",
    ] {
        connection
            .execute(statement, &[])
            .await
            .unwrap_or_else(|error| panic!("seed failed ({statement}): {error}"));
    }
    Arc::new(connection)
}

fn object(object_type: ObjectType, name: &str) -> DatabaseObject {
    DatabaseObject {
        object_type,
        schema: None,
        name: name.to_string(),
        signature: None,
    }
}

async fn first_value(connection: &Arc<dyn Connection>, sql: &str) -> String {
    let result = connection.query(sql, &[]).await.expect("query");
    result
        .rows
        .first()
        .and_then(|row| row.get(0))
        .map(|value| value.to_string())
        .unwrap_or_default()
}

#[tokio::test]
async fn view_save_replaces_and_survives_a_broken_definition() {
    let connection = connection().await;
    let view = object(ObjectType::View, "item_totals");

    apply_object_definition(
        &connection,
        &view,
        "CREATE VIEW item_totals AS SELECT 2 AS version",
    )
    .await
    .expect("replace view");
    assert_eq!(
        first_value(&connection, "SELECT version FROM item_totals").await,
        "2"
    );

    let broken = apply_object_definition(
        &connection,
        &view,
        "CREATE VIEW item_totals AS SELEC 3 AS version",
    )
    .await;
    assert!(broken.is_err());
    assert_eq!(
        first_value(&connection, "SELECT version FROM item_totals").await,
        "2"
    );
}

#[tokio::test]
async fn trigger_save_replaces_and_survives_a_broken_definition() {
    let connection = connection().await;
    let trigger = object(ObjectType::Trigger, "items_ai");

    apply_object_definition(
        &connection,
        &trigger,
        "CREATE TRIGGER items_ai AFTER INSERT ON items BEGIN INSERT INTO audit VALUES ('v2'); END",
    )
    .await
    .expect("replace trigger");

    let broken = apply_object_definition(
        &connection,
        &trigger,
        "CREATE TRIGGER items_ai AFTER INSERT ON missing_table BEGIN SELECT 1; END",
    )
    .await;
    assert!(broken.is_err());

    connection
        .execute("INSERT INTO items (total) VALUES (1)", &[])
        .await
        .expect("insert");
    assert_eq!(
        first_value(&connection, "SELECT note FROM audit").await,
        "v2"
    );
}

#[tokio::test]
async fn saving_creates_an_object_that_does_not_exist_yet() {
    let connection = connection().await;
    apply_object_definition(
        &connection,
        &object(ObjectType::View, "fresh_view"),
        "CREATE VIEW fresh_view AS SELECT 7 AS answer",
    )
    .await
    .expect("create view");
    assert_eq!(
        first_value(&connection, "SELECT answer FROM fresh_view").await,
        "7"
    );
}

#[tokio::test]
async fn statement_lists_apply_as_one_unit() {
    let connection = connection().await;
    let result = zqlz_core::execute_statements_atomically(
        &connection,
        &[
            "CREATE TABLE half_applied (id INTEGER)".to_string(),
            "CREATE TABLE broken (".to_string(),
        ],
    )
    .await;
    assert!(result.is_err());
    assert_eq!(
        first_value(
            &connection,
            "SELECT count(*) FROM sqlite_master WHERE name = 'half_applied'"
        )
        .await,
        "0"
    );
}

#[tokio::test]
async fn index_save_replaces_and_survives_a_broken_definition() {
    let connection = connection().await;
    connection
        .execute("CREATE INDEX items_total ON items (total)", &[])
        .await
        .expect("seed index");
    let index = object(ObjectType::Index, "items_total");
    let index_sql = "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'items_total'";

    apply_object_definition(
        &connection,
        &index,
        "CREATE INDEX items_total ON items (total, id)",
    )
    .await
    .expect("replace index");
    assert!(first_value(&connection, index_sql).await.contains("(total, id)"));

    let broken = apply_object_definition(
        &connection,
        &index,
        "CREATE INDEX items_total ON items (missing_column)",
    )
    .await;
    assert!(broken.is_err());
    assert!(first_value(&connection, index_sql).await.contains("(total, id)"));
}
