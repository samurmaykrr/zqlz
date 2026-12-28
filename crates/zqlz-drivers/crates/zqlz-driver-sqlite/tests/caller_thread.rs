//! SQLite works on the thread that calls it, and the app awaits queries on its UI thread. These
//! tests run on one thread, so anything that runs beside a slow statement proves the statement
//! left the caller's thread free.

use std::time::{Duration, Instant};

use zqlz_core::{Connection, Value};
use zqlz_driver_sqlite::SqliteConnection;

/// Runs for many seconds, but ends on its own so a driver that blocks fails instead of hanging.
const SLOW: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 60000000) \
    SELECT count(*) FROM n";

fn open() -> SqliteConnection {
    SqliteConnection::open(":memory:").expect("open")
}

/// Runs `slow` beside a stop pressed 200 ms in, on this one thread.
async fn stopped<T: std::fmt::Debug>(
    connection: &SqliteConnection,
    slow: impl Future<Output = zqlz_core::Result<T>>,
) {
    let cancel = connection.cancel_handle().expect("a cancel handle");
    let started = Instant::now();
    let (outcome, pressed_after) = tokio::join!(slow, async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        cancel.cancel();
        started.elapsed()
    });
    let ended_after = started.elapsed();
    let error = outcome.expect_err("the statement was stopped").to_string();
    assert!(error.contains("interrupt"), "{error}");
    assert!(
        pressed_after < Duration::from_secs(2),
        "the thread was busy for {pressed_after:?}"
    );
    assert!(
        ended_after - pressed_after < Duration::from_secs(2),
        "the statement ran on for {:?} after the stop",
        ended_after - pressed_after
    );
}

#[test]
fn quick_statements_finish_without_suspending_the_caller() {
    let connection = open();
    let mut ready = 0;
    for _ in 0..50 {
        let mut query = std::pin::pin!(connection.query("SELECT 1", &[]));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        if let std::task::Poll::Ready(result) = query.as_mut().poll(&mut context) {
            result.expect("query");
            ready += 1;
        }
    }
    assert!(
        ready >= 45,
        "only {ready} of 50 quick statements finished in one poll"
    );
}

#[tokio::test]
async fn a_slow_statement_returns_pending_from_the_first_poll_within_a_bounded_time() {
    let connection = open();
    let cancel = connection.cancel_handle().expect("a cancel handle");
    let mut query = std::pin::pin!(connection.query(SLOW, &[]));
    let started = Instant::now();
    let first = query
        .as_mut()
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
    assert!(
        matches!(first, std::task::Poll::Pending),
        "a slow statement blocked its caller"
    );
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "the first poll took {:?}",
        started.elapsed()
    );

    tokio::time::sleep(Duration::from_millis(100)).await;
    cancel.cancel();
    let error = tokio::time::timeout(Duration::from_secs(5), query.as_mut())
        .await
        .expect("the statement stopped")
        .expect_err("the statement was stopped")
        .to_string();
    assert!(error.contains("interrupt"), "{error}");
}

#[tokio::test]
async fn a_slow_statement_leaves_the_callers_thread_free_and_stops_when_cancelled() {
    let connection = open();
    connection
        .execute("CREATE TABLE t (id INTEGER)", &[])
        .await
        .expect("create");
    let insert = format!("INSERT INTO t {SLOW}");

    stopped(&connection, connection.query(SLOW, &[])).await;
    stopped(&connection, connection.execute(&insert, &[])).await;
    stopped(&connection, connection.execute_batch(&insert)).await;

    let transaction = connection.begin_transaction().await.expect("begin");
    stopped(&connection, transaction.query(SLOW, &[])).await;
    stopped(&connection, transaction.execute(&insert, &[])).await;
    transaction
        .rollback()
        .await
        .expect("the stop already undid it");

    let rows = connection
        .query("SELECT count(*) FROM t", &[])
        .await
        .expect("the connection still works");
    assert_eq!(rows.rows[0].values[0], Value::Int64(0));
}

#[tokio::test]
async fn work_that_waits_for_a_slow_statement_leaves_the_callers_thread_free() {
    let connection = open();
    connection
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &[])
        .await
        .expect("create");
    let schema = connection.as_schema_introspection().expect("schema");

    stopped(&connection, async {
        let (slow, columns, transaction) = tokio::join!(
            connection.query(SLOW, &[]),
            schema.get_columns(None, "t"),
            connection.begin_transaction(),
        );
        assert_eq!(columns.expect("columns").len(), 2);
        transaction
            .expect("begin")
            .rollback()
            .await
            .expect("rollback");
        slow
    })
    .await;
}

#[tokio::test]
async fn two_transactions_at_once_run_one_after_the_other() {
    let connection = open();
    connection
        .execute("CREATE TABLE t (id INTEGER)", &[])
        .await
        .expect("create");

    let add_two = async |first: i64| {
        let transaction = connection.begin_transaction().await?;
        for id in [first, first + 1] {
            transaction
                .execute("INSERT INTO t VALUES (?)", &[Value::Int64(id)])
                .await?;
        }
        if first == 1 {
            transaction.rollback().await
        } else {
            transaction.commit().await
        }
    };
    let (undone, kept) = tokio::join!(add_two(1), add_two(3));
    undone.expect("rolled back");
    kept.expect("committed");

    let rows = connection
        .query("SELECT group_concat(id) FROM t", &[])
        .await
        .expect("read");
    assert_eq!(rows.rows[0].values[0], Value::String("3,4".into()));
}

#[tokio::test]
async fn a_transaction_dropped_while_its_statement_runs_is_rolled_back() {
    let connection = open();
    connection
        .execute("CREATE TABLE t (id INTEGER)", &[])
        .await
        .expect("create");
    let transaction = connection.begin_transaction().await.expect("begin");
    transaction
        .execute("INSERT INTO t VALUES (1)", &[])
        .await
        .expect("insert");
    let insert = "INSERT INTO t WITH RECURSIVE n(i) AS \
        (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300000) SELECT i FROM n";
    let abandoned =
        tokio::time::timeout(Duration::from_millis(1), transaction.execute(insert, &[])).await;
    assert!(abandoned.is_err(), "the caller stopped waiting");
    drop(transaction);

    let rows = connection
        .query("SELECT count(*) FROM t", &[])
        .await
        .expect("read");
    assert_eq!(rows.rows[0].values[0], Value::Int64(0));
    connection
        .execute("INSERT INTO t VALUES (2)", &[])
        .await
        .expect("no transaction is left open");
}
