//! Text bound to a fixed-width binary type must be parsed or refused, never sent as raw bytes
//! (the server would read `20260102` as a binary timestamp). Runs against `ZQLZ_IT_POSTGRES_URL`
//! and skips without it.

use std::sync::Arc;

use zqlz_core::{Connection, ConnectionConfig, DatabaseDriver, Value};
use zqlz_driver_postgres::PostgresDriver;

async fn connect() -> Option<Arc<dyn Connection>> {
    let url = std::env::var("ZQLZ_IT_POSTGRES_URL").ok()?;
    let rest = url.strip_prefix("postgres://")?;
    let (credentials, location) = rest.split_once('@')?;
    let (user, password) = credentials.split_once(':')?;
    let (host_port, database) = location.split_once('/')?;
    let (host, port) = host_port.split_once(':')?;
    let mut config = ConnectionConfig::new_postgres(host, port.parse().ok()?, database, user);
    config.password = Some(password.to_string());
    PostgresDriver::new().connect(&config).await.ok()
}

async fn bind_text(connection: &Arc<dyn Connection>, column_type: &str, text: &str) -> String {
    bind_value(connection, column_type, Value::String(text.to_string())).await
}

async fn bind_value(connection: &Arc<dyn Connection>, column_type: &str, value: Value) -> String {
    connection
        .execute("DROP TABLE IF EXISTS text_params_live", &[])
        .await
        .expect("drop");
    connection
        .execute(
            &format!("CREATE TABLE text_params_live (value {column_type})"),
            &[],
        )
        .await
        .expect("create");
    let outcome = connection
        .execute(
            "INSERT INTO text_params_live (value) VALUES ($1)",
            &[value],
        )
        .await;
    let stored = match outcome {
        Err(error) => format!("ERR {error}"),
        Ok(_) => connection
            .query("SELECT value::text FROM text_params_live", &[])
            .await
            .expect("select")
            .rows
            .first()
            .and_then(|row| row.get(0))
            .map(|value| value.to_string())
            .unwrap_or_default(),
    };
    connection
        .execute("DROP TABLE IF EXISTS text_params_live", &[])
        .await
        .expect("drop");
    stored
}

#[tokio::test]
async fn unparsable_text_is_refused_instead_of_stored_as_binary_garbage() {
    let Some(connection) = connect().await else {
        eprintln!("skipping: ZQLZ_IT_POSTGRES_URL is not set");
        return;
    };
    for (column_type, text) in [
        ("timestamp", "20260102"),
        ("timestamptz", "20260102"),
        ("date", "2026"),
        ("date", "03/04/2026"),
        ("timestamptz[]", "{20260102}"),
        ("inet[]", "{nonsense}"),
    ] {
        let stored = bind_text(&connection, column_type, text).await;
        assert!(
            stored.contains("is not a valid"),
            "{column_type} <- {text:?}: {stored}"
        );
    }
    for (column_type, text, expected) in [
        ("oid", "1234", "1234"),
        ("money", "12345678", "$12,345,678.00"),
        ("time", "3:04 PM", "15:04:00"),
        ("timetz", "03:04:05+02", "03:04:05+02"),
        ("interval", "1 day 02:00:00", "1 day 02:00:00"),
        ("inet", "10.0.0.1/24", "10.0.0.1/24"),
        ("macaddr", "08:00:2b:01:02:03", "08:00:2b:01:02:03"),
        ("int4range", "[1,5)", "[1,5)"),
        ("point", "(1,2)", "(1,2)"),
        ("tsvector", "'a':1", "'a':1"),
        ("jsonb", r#"{"a": 1}"#, r#"{"a": 1}"#),
        ("xml", "<a/>", "<a/>"),
        ("\"char\"", "x", "x"),
        ("bytea", "ab", "\\x6162"),
        ("bytea", "\\xDEADbeef", "\\xdeadbeef"),
        ("bytea", "a\\001", "\\x6101"),
        ("bytea[]", r#"{"\\xdead"}"#, r#"{"\\xdead"}"#),
    ] {
        assert_eq!(bind_text(&connection, column_type, text).await, expected, "{column_type}");
    }
    assert!(bind_text(&connection, "interval", "nonsense").await.starts_with("ERR"));
    for (column_type, text, expected) in [
        ("timestamptz", "2026-01-02 03:04:05 UTC", "2026-01-02 03:04:05+00"),
        ("timestamptz", "2026-01-02 03:04:05+00", "2026-01-02 03:04:05+00"),
        ("timestamp", "2026-01-02T03:04:05", "2026-01-02 03:04:05"),
        ("timestamp", "2026-01-02", "2026-01-02 00:00:00"),
        ("date", "2026-01-02", "2026-01-02"),
    ] {
        // Only the date and clock are compared: the session zone decides the offset suffix.
        let stored = bind_text(&connection, column_type, text).await;
        assert!(
            stored.starts_with(&expected[..expected.len().min(19)]),
            "{column_type} <- {text:?}: {stored}"
        );
    }
    money_decimals_and_named_zone_timestamps_reach_the_server(&connection).await;
}

/// Run from the test above: every case shares one scratch table.
async fn money_decimals_and_named_zone_timestamps_reach_the_server(connection: &Arc<dyn Connection>) {
    let stored = bind_value(connection, "money", Value::Decimal("12.50".into())).await;
    assert!(stored.contains("12.50"), "money <- 12.50: {stored}");
    connection
        .execute("SET TIME ZONE 'UTC'", &[])
        .await
        .expect("set zone");
    let stored = bind_text(connection, "timestamptz", "2026-01-02 03:04:05 Europe/Berlin").await;
    assert!(stored.starts_with("2026-01-02 02:04:05"), "{stored}");
    for (column_type, text) in [
        ("timestamp", "2026-01-02 03:04:05 Europe/Berlin"),
        ("timestamptz", "03/04/2026 03:04:05 Europe/Berlin"),
    ] {
        let stored = bind_text(connection, column_type, text).await;
        assert!(stored.starts_with("ERR"), "{column_type} <- {text}: {stored}");
    }
}

#[tokio::test]
async fn a_json_number_wider_than_a_double_is_read_with_every_digit() {
    let Some(connection) = connect().await else {
        return;
    };
    let result = connection
        .query(
            "SELECT '{\"n\": 12345678901234567890.123456789}'::jsonb, '[1, 2]'::json, ARRAY['{\"n\": 98765432109876543210}']::jsonb[]",
            &[],
        )
        .await
        .expect("select");
    let row = result.rows.first().expect("one row");
    assert_eq!(
        row.get(0),
        Some(&Value::String("{\"n\": 12345678901234567890.123456789}".to_string()))
    );
    assert!(matches!(row.get(1), Some(Value::Json(_))), "a safe document stays JSON");
    let Some(Value::Array(elements)) = row.get(2) else {
        panic!("an array, got {:?}", row.get(2));
    };
    assert_eq!(
        elements.first(),
        Some(&Value::String("{\"n\": 98765432109876543210}".to_string()))
    );
}
