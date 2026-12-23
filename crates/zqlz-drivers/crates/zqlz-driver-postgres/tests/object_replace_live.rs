//! Live open → save round trips through the shared replace engine. Gated on
//! `ZQLZ_OBJECT_REPLACE_LIVE=1`; connects to `PG_OBJECT_REPLACE_PORT` (user, password and
//! database `zqlz`).

use std::sync::Arc;

use zqlz_core::{
    Connection, ConnectionConfig, DatabaseDriver, DatabaseObject, ObjectType,
    apply_object_definition, replayable_object_ddl,
};
use zqlz_driver_postgres::PostgresDriver;

async fn connect() -> Arc<dyn Connection> {
    let port: u16 = std::env::var("PG_OBJECT_REPLACE_PORT")
        .unwrap_or_else(|_| "5432".to_string())
        .parse()
        .expect("port");
    let mut config = ConnectionConfig::new_postgres("127.0.0.1", port, "zqlz", "zqlz");
    config.password = Some("zqlz".to_string());
    PostgresDriver::new()
        .connect(&config)
        .await
        .expect("connect to postgres")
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

fn object(object_type: ObjectType, name: &str, signature: Option<&str>) -> DatabaseObject {
    DatabaseObject {
        object_type,
        schema: Some("app".to_string()),
        name: name.to_string(),
        signature: signature.map(str::to_string),
    }
}

async fn opened_definition(connection: &Arc<dyn Connection>, object: &DatabaseObject) -> String {
    let ddl = connection
        .as_schema_introspection()
        .expect("introspection")
        .generate_ddl(object)
        .await
        .expect("generate ddl");
    replayable_object_ddl(connection.as_ref(), object, &ddl)
}

#[tokio::test]
async fn postgres_objects_save_back_unchanged() {
    if std::env::var("ZQLZ_OBJECT_REPLACE_LIVE").ok().as_deref() != Some("1") {
        return;
    }
    let connection = connect().await;
    for statement in [
        "DROP SCHEMA IF EXISTS app CASCADE",
        "CREATE SCHEMA app",
        "CREATE TABLE app.items (id int PRIMARY KEY, total int)",
        "CREATE FUNCTION app.answer() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
        "CREATE PROCEDURE app.touch() LANGUAGE sql AS $$ SELECT 1 $$",
        "CREATE FUNCTION app.set_total() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.total := 1; RETURN NEW; END $$",
        "CREATE TRIGGER items_bi BEFORE INSERT ON app.items FOR EACH ROW EXECUTE FUNCTION app.set_total()",
        "CREATE CONSTRAINT TRIGGER items_check AFTER INSERT ON app.items FOR EACH ROW EXECUTE FUNCTION app.set_total()",
        "CREATE VIEW app.item_view AS SELECT 1 AS version",
        "CREATE MATERIALIZED VIEW app.item_totals AS SELECT 1 AS version",
        "CREATE VIEW app.guarded WITH (security_barrier = true) AS SELECT id FROM app.items WHERE id > 0 WITH LOCAL CHECK OPTION",
        "CREATE INDEX items_total ON app.items (total)",
        "CREATE TYPE app.mood AS ENUM ('sad', 'ok')",
        "CREATE DOMAIN app.positive AS int CHECK (VALUE > 0)",
        "CREATE TYPE app.status AS ENUM ('open')",
        "CREATE TABLE app.tickets (status app.status)",
    ] {
        exec(&connection, statement).await;
    }

    for object in [
        object(ObjectType::Function, "answer", None),
        object(ObjectType::Procedure, "touch", None),
        object(ObjectType::Trigger, "items_bi", Some("items")),
        object(ObjectType::Trigger, "items_check", Some("items")),
        object(ObjectType::View, "item_view", None),
        object(ObjectType::MaterializedView, "item_totals", None),
        // The view editor opens materialized views as views.
        object(ObjectType::View, "item_totals", None),
        object(ObjectType::View, "guarded", None),
        object(ObjectType::Index, "items_total", None),
        object(ObjectType::Type, "mood", None),
        object(ObjectType::Type, "positive", None),
    ] {
        let definition = opened_definition(&connection, &object).await;
        apply_object_definition(&connection, &object, &definition)
            .await
            .unwrap_or_else(|error| panic!("unchanged save of {} failed: {error}", object.name));
    }

    let materialized_view = object(ObjectType::MaterializedView, "item_totals", None);
    apply_object_definition(
        &connection,
        &materialized_view,
        "CREATE MATERIALIZED VIEW app.item_totals AS SELECT 2 AS version",
    )
    .await
    .expect("edited materialized view save");
    assert_eq!(
        scalar(&connection, "SELECT version FROM app.item_totals").await,
        "2"
    );

    let broken = apply_object_definition(
        &connection,
        &materialized_view,
        "CREATE MATERIALIZED VIEW app.item_totals AS SELEC 3",
    )
    .await;
    assert!(broken.is_err());
    assert_eq!(
        scalar(&connection, "SELECT version FROM app.item_totals").await,
        "2"
    );

    assert_eq!(
        scalar(
            &connection,
            "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = 'guarded'",
        )
        .await,
        "security_barrier=true,check_option=local"
    );

    apply_object_definition(
        &connection,
        &object(ObjectType::Type, "mood", None),
        "CREATE TYPE app.mood AS ENUM ('sad', 'ok', 'happy')",
    )
    .await
    .expect("edited enum save");
    assert_eq!(
        scalar(&connection, "SELECT count(*) FROM unnest(enum_range(NULL::app.mood))").await,
        "3"
    );

    // A type a column uses can't be dropped; the save fails and the type is untouched.
    let blocked = apply_object_definition(
        &connection,
        &object(ObjectType::Type, "status", None),
        "CREATE TYPE app.status AS ENUM ('open', 'closed')",
    )
    .await;
    assert!(blocked.is_err());
    assert_eq!(
        scalar(&connection, "SELECT count(*) FROM unnest(enum_range(NULL::app.status))").await,
        "1"
    );
}
