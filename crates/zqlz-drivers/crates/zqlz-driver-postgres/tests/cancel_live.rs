//! A cancel must end the statement on the server whenever it lands, including between the
//! prepare and the execute round trips. Runs against `ZQLZ_IT_POSTGRES_URL`; skips without it.

use std::{sync::Arc, time::Duration};

use zqlz_core::{Connection, ConnectionConfig, DatabaseDriver};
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

/// Starts the statement, cancels `offset` later and reports whether the statement ended in time.
/// The statement is not polled for `offset` and for `stall` after the cancel, as when a busy
/// machine delays the task between its prepare and its execute.
async fn cancel_ends_statement(
    connection: &Arc<dyn Connection>,
    offset: Duration,
    stall: Duration,
) -> bool {
    let cancel = connection.cancel_handle().expect("a cancel handle");
    let running = connection.query("SELECT pg_sleep(30)", &[]);
    tokio::pin!(running);
    // One poll takes the session and sends the first message, as a press after the start would see.
    if let std::task::Poll::Ready(result) = futures::poll!(running.as_mut()) {
        panic!("pg_sleep(30) ended on its own: {result:?}");
    }
    tokio::time::sleep(offset).await;
    cancel.cancel();
    tokio::time::sleep(stall).await;
    let outcome = tokio::time::timeout(Duration::from_secs(5), running).await;
    matches!(outcome, Ok(Err(_)))
}

#[tokio::test]
async fn a_cancel_ends_the_statement_at_every_offset_from_its_start() {
    let Some(connection) = connect().await else {
        eprintln!("skipping: ZQLZ_IT_POSTGRES_URL is not set");
        return;
    };
    let mut lost = Vec::new();
    for offset in [0, 1, 3, 10].map(Duration::from_millis) {
        if !cancel_ends_statement(&connection, offset, Duration::from_millis(200)).await {
            lost.push(offset);
            // The session is still sleeping; free it for the next offset.
            if let Some(cancel) = connection.cancel_handle() {
                cancel.cancel();
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
    assert!(lost.is_empty(), "cancel lost at offsets {lost:?}");
}

/// The cause: the server drops a cancel that arrives while it waits for the next message of a
/// statement, which is where a prepared statement sits between its two round trips.
#[tokio::test]
async fn the_server_drops_a_cancel_that_lands_between_prepare_and_execute() {
    let Ok(url) = std::env::var("ZQLZ_IT_POSTGRES_URL") else {
        eprintln!("skipping: ZQLZ_IT_POSTGRES_URL is not set");
        return;
    };
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    let statement = client.prepare("SELECT pg_sleep(1)").await.expect("prepare");
    client
        .cancel_token()
        .cancel_query(tokio_postgres::NoTls)
        .await
        .expect("cancel");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = std::time::Instant::now();
    client
        .query(&statement, &[])
        .await
        .expect("the lost cancel leaves the sleep running");
    assert!(started.elapsed() >= Duration::from_millis(900));
}

#[tokio::test]
async fn a_cancel_never_reaches_the_statement_after_the_one_it_was_pressed_on() {
    let Some(connection) = connect().await else {
        eprintln!("skipping: ZQLZ_IT_POSTGRES_URL is not set");
        return;
    };
    let cancel = connection.cancel_handle().expect("a cancel handle");
    // Idle: nothing to cancel, so nothing may be sent, but a script between statements must see it.
    let watch = zqlz_core::CancelWatch::start(connection.as_ref());
    assert!(!watch.pressed());
    cancel.cancel();
    assert!(watch.pressed());
    for round in 0..20 {
        assert!(
            cancel_ends_statement(&connection, Duration::from_millis(1), Duration::ZERO).await,
            "round {round}"
        );
        connection
            .query("SELECT pg_sleep(0.2)", &[])
            .await
            .unwrap_or_else(|error| {
                panic!("round {round}: the next statement was cancelled: {error}")
            });
    }
}

/// The caller drops the statement's future and then cancels, as `CancelOnDrop` in `zqlz-pro` does.
#[tokio::test]
async fn a_cancel_after_the_statement_future_was_dropped_still_reaches_the_server() {
    let Some(connection) = connect().await else {
        eprintln!("skipping: ZQLZ_IT_POSTGRES_URL is not set");
        return;
    };
    let cancel = connection.cancel_handle().expect("a cancel handle");
    let mut running = Box::pin(connection.query("SELECT pg_sleep(30)", &[]));
    assert!(futures::poll!(running.as_mut()).is_pending());
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(running);
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), connection.query("SELECT 1", &[]))
        .await
        .expect("the abandoned statement was cancelled")
        .expect("the session still works");
}
