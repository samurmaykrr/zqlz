//! Live check that triggers are reported as they are defined. Gated on
//! `ZQLZ_TRIGGERS_LIVE=1`; connects to `PG_TRIGGERS_PORT` (user, password and
//! database `zqlz`).

use std::sync::Arc;

use zqlz_core::{
    Connection, ConnectionConfig, DatabaseDriver,
    TriggerEvent::{self, Delete, Insert, Truncate, Update},
    TriggerForEach::{self, Row, Statement},
    TriggerInfo,
    TriggerTiming::{self, After, Before, InsteadOf},
};
use zqlz_driver_postgres::PostgresDriver;

const SCHEMA: &str = "trigger_live";

type Expected = (
    &'static str,
    &'static str,
    TriggerTiming,
    &'static [TriggerEvent],
    TriggerForEach,
    bool,
);

/// Ordered by trigger name, as `list_triggers` returns them.
const EXPECTED: &[Expected] = &[
    ("t01", "items", Before, &[Insert], Row, true),
    ("t02", "items", After, &[Insert, Delete, Update], Row, true),
    ("t03", "items", Before, &[Update], Statement, true),
    ("t04", "items", After, &[Truncate], Statement, true),
    ("t05", "items", Before, &[Delete], Row, false),
    ("t06", "items", After, &[Update], Row, true),
    ("t07", "items", After, &[Insert], Row, true),
    ("t08", "items", After, &[Delete], Statement, true),
    ("t09", "items_view", InsteadOf, &[Insert, Update], Row, true),
];

async fn connect() -> Arc<dyn Connection> {
    let port: u16 = std::env::var("PG_TRIGGERS_PORT")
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

fn assert_triggers(source: &str, triggers: &[TriggerInfo], name_prefix: &str, table: Option<&str>) {
    let expected: Vec<_> = EXPECTED
        .iter()
        .filter(|(_, expected_table, ..)| table.is_none_or(|table| table == *expected_table))
        .map(|(name, table, timing, events, for_each, enabled)| {
            (
                format!("{name_prefix}{name}"),
                table.to_string(),
                *timing,
                events.to_vec(),
                *for_each,
                *enabled,
            )
        })
        .collect();
    let actual: Vec<_> = triggers
        .iter()
        .filter(|trigger| trigger.schema.as_deref() == Some(SCHEMA))
        .map(|trigger| {
            (
                trigger.name.clone(),
                trigger.table_name.clone(),
                trigger.timing,
                trigger.events.clone(),
                trigger.for_each,
                trigger.enabled,
            )
        })
        .collect();
    assert_eq!(actual, expected, "{source}");
}

#[tokio::test]
async fn postgres_triggers_are_reported_as_defined() {
    if std::env::var("ZQLZ_TRIGGERS_LIVE").ok().as_deref() != Some("1") {
        eprintln!("skipping; set ZQLZ_TRIGGERS_LIVE=1");
        return;
    }
    let connection = connect().await;
    for statement in [
        "DROP SCHEMA IF EXISTS trigger_live CASCADE",
        "CREATE SCHEMA trigger_live",
        "CREATE TABLE trigger_live.items (id int, total int)",
        "CREATE VIEW trigger_live.items_view AS SELECT id, total FROM trigger_live.items",
        "CREATE FUNCTION trigger_live.noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        "CREATE TRIGGER t01 BEFORE INSERT ON trigger_live.items FOR EACH ROW EXECUTE FUNCTION trigger_live.noop()",
        "CREATE TRIGGER t02 AFTER INSERT OR UPDATE OR DELETE ON trigger_live.items FOR EACH ROW EXECUTE FUNCTION trigger_live.noop()",
        "CREATE TRIGGER t03 BEFORE UPDATE OF total ON trigger_live.items FOR EACH STATEMENT EXECUTE FUNCTION trigger_live.noop()",
        "CREATE TRIGGER t04 AFTER TRUNCATE ON trigger_live.items FOR EACH STATEMENT EXECUTE FUNCTION trigger_live.noop()",
        "CREATE TRIGGER t05 BEFORE DELETE ON trigger_live.items FOR EACH ROW EXECUTE FUNCTION trigger_live.noop()",
        "CREATE CONSTRAINT TRIGGER t06 AFTER UPDATE ON trigger_live.items DEFERRABLE FOR EACH ROW EXECUTE FUNCTION trigger_live.noop()",
        "CREATE TRIGGER t07 AFTER INSERT ON trigger_live.items FOR EACH ROW WHEN (NEW.id > 0) EXECUTE FUNCTION trigger_live.noop()",
        "CREATE TRIGGER t08 AFTER DELETE ON trigger_live.items FOR EACH STATEMENT EXECUTE FUNCTION trigger_live.noop()",
        "CREATE TRIGGER t09 INSTEAD OF INSERT OR UPDATE ON trigger_live.items_view FOR EACH ROW EXECUTE FUNCTION trigger_live.noop()",
        "ALTER TABLE trigger_live.items DISABLE TRIGGER t05",
        "ALTER TABLE trigger_live.items ENABLE REPLICA TRIGGER t07",
        "ALTER TABLE trigger_live.items ENABLE ALWAYS TRIGGER t08",
    ] {
        exec(&connection, statement).await;
    }

    let introspection = connection
        .as_schema_introspection()
        .expect("postgres exposes schema introspection");

    let in_schema = introspection.list_triggers(Some(SCHEMA), None).await;
    assert_triggers("one schema", &in_schema.expect("list"), "", None);

    let everywhere = introspection.list_triggers(None, None).await;
    assert_triggers(
        "all schemas",
        &everywhere.expect("list"),
        "trigger_live.",
        None,
    );

    for table in ["items", "items_view"] {
        let on_table = introspection.list_triggers(Some(SCHEMA), Some(table)).await;
        assert_triggers("one table", &on_table.expect("list"), "", Some(table));

        let details = introspection.get_table(Some(SCHEMA), table).await;
        let triggers = details.expect("get_table").triggers;
        assert_triggers("table details", &triggers, "", Some(table));
    }

    exec(&connection, "DROP SCHEMA trigger_live CASCADE").await;
}
