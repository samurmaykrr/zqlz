//! Subscriber and monitor connections against a real server: `ZQLZ_IT_REDIS_URL=redis://host:port/db`.

use std::time::Duration;
use zqlz_core::{ConnectionConfig, DatabaseDriver};
use zqlz_driver_redis::{RedisDriver, RedisMonitor, RedisSubscriber, RedisSubscriptions};

fn config() -> Option<ConnectionConfig> {
    let url = url::Url::parse(&std::env::var("ZQLZ_IT_REDIS_URL").ok()?).ok()?;
    Some(
        ConnectionConfig::new("redis", "Redis live")
            .with_param("host", url.host_str()?.to_string())
            .with_param("port", url.port().unwrap_or(6379).to_string())
            .with_param("database", url.path().trim_start_matches('/').to_string()),
    )
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("Redis answered in time")
}

#[tokio::test]
async fn subscriber_receives_channel_pattern_and_shard_messages() {
    let Some(config) = config() else {
        eprintln!("skipping; set ZQLZ_IT_REDIS_URL");
        return;
    };
    let subscriptions = RedisSubscriptions {
        channels: vec!["zqlz:live:plain".into(), "zqlz:live:other".into()],
        patterns: vec!["zqlz:live:p.*".into()],
        shard_channels: vec!["zqlz:live:shard".into()],
    };
    let mut subscriber = within(RedisSubscriber::open(&config, &subscriptions))
        .await
        .expect("subscribe");
    let connection = RedisDriver::new().connect(&config).await.expect("connect");
    for command in [
        "PUBLISH zqlz:live:plain \"hello world\"",
        "PUBLISH zqlz:live:p.one two",
        "SPUBLISH zqlz:live:shard three",
    ] {
        connection.execute(command, &[]).await.expect(command);
    }

    let plain = within(subscriber.next()).await.expect("plain");
    assert_eq!(plain.channel, "zqlz:live:plain");
    assert_eq!(plain.payload, b"hello world");
    let pattern = within(subscriber.next()).await.expect("pattern");
    assert_eq!(pattern.pattern.as_deref(), Some("zqlz:live:p.*"));
    assert_eq!(pattern.channel, "zqlz:live:p.one");
    let shard = within(subscriber.next()).await.expect("shard");
    assert!(shard.sharded);
    assert_eq!(shard.payload, b"three");
}

#[tokio::test]
async fn subscribing_to_nothing_is_refused() {
    let Some(config) = config() else {
        return;
    };
    let error = RedisSubscriber::open(&config, &RedisSubscriptions::default())
        .await
        .err()
        .expect("nothing to subscribe to");
    assert!(error.to_string().contains("Nothing"));
}

#[tokio::test]
async fn monitor_sees_commands_of_other_clients() {
    let Some(config) = config() else {
        return;
    };
    let mut monitor = within(RedisMonitor::open(&config)).await.expect("monitor");
    let connection = RedisDriver::new().connect(&config).await.expect("connect");
    connection
        .execute("SET zqlz:live:monitored 1", &[])
        .await
        .expect("set");
    let line = within(async {
        loop {
            let line = monitor.next().await.expect("line");
            if line.contains("zqlz:live:monitored") {
                return line;
            }
        }
    })
    .await;
    assert!(line.contains("\"SET\""), "{line}");
    drop(monitor);
    connection
        .execute("DEL zqlz:live:monitored", &[])
        .await
        .expect("del");
}

/// The values redis-cli stores for the same lines, checked by hand with `redis-cli -n 13`.
#[tokio::test]
async fn console_arguments_reach_the_server_as_redis_cli_sends_them() {
    let Some(config) = config() else {
        return;
    };
    let connection = RedisDriver::new().connect(&config).await.expect("connect");
    let url = std::env::var("ZQLZ_IT_REDIS_URL").expect("url");
    let mut raw = redis::Client::open(url)
        .expect("client")
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let cases: [(&str, &[u8]); 4] = [
        (r#""a\x41\n\q\"""#, b"aA\nq\""),
        (r"'it\'s \n'", b"it's \\n"),
        (r#"a"b c""#, b"ab c"),
        (r#""\xe2\x82\xac""#, "\u{20ac}".as_bytes()),
    ];
    for (argument, expected) in cases {
        connection
            .execute(&format!("SET zqlz:live:tokens {argument}"), &[])
            .await
            .expect(argument);
        let stored: Vec<u8> = redis::cmd("GET")
            .arg("zqlz:live:tokens")
            .query_async(&mut raw)
            .await
            .expect("get");
        assert_eq!(stored, expected, "{argument}");
    }
    for refused in [r#""a"b"#, r#""\xff""#, "\"a\nb\""] {
        assert!(
            connection
                .execute(&format!("SET zqlz:live:tokens {refused}"), &[])
                .await
                .is_err(),
            "{refused}"
        );
    }
    connection
        .execute("DEL zqlz:live:tokens", &[])
        .await
        .expect("del");
}

fn first_cell(result: &zqlz_core::StatementResult) -> Option<zqlz_core::Value> {
    result
        .result
        .as_ref()
        .and_then(|rows| rows.rows.first())
        .and_then(|row| row.values.first().cloned())
}

#[tokio::test]
async fn a_blocking_command_leaves_the_connection_free_and_stop_ends_it() {
    let Some(config) = config() else {
        return;
    };
    let connection = RedisDriver::new().connect(&config).await.expect("connect");
    let connection: std::sync::Arc<dyn zqlz_core::Connection> = connection;
    let stop = connection.cancel_handle().expect("a stop handle");
    let waiting = {
        let connection = connection.clone();
        tokio::spawn(async move { connection.execute("BLPOP zqlz:live:never 0", &[]).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;

    let answer = within(connection.execute("PING", &[])).await;
    assert!(
        answer.is_ok(),
        "the shared connection still answers: {answer:?}"
    );
    stop.cancel();
    let outcome = within(waiting).await.expect("task");
    let error = outcome.expect_err("a stopped command is not a reply");
    assert!(error.to_string().contains("Stopped"), "{error}");

    // The server notices the closed socket a moment after the stop returns.
    let mut listing = String::new();
    for _ in 0..50 {
        let clients = connection
            .execute("CLIENT LIST", &[])
            .await
            .expect("client list");
        listing = format!("{:?}", first_cell(&clients));
        if !listing.contains("cmd=blpop") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the server still holds a client in BLPOP: {listing}");
}

#[tokio::test]
async fn a_blocking_command_returns_what_another_client_pushes() {
    let Some(config) = config() else {
        return;
    };
    let connection = RedisDriver::new().connect(&config).await.expect("connect");
    let waiting = {
        let connection = connection.clone();
        tokio::spawn(async move {
            connection
                .execute("BLPOP zqlz:live:queue 5", &[])
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    connection
        .execute("RPUSH zqlz:live:queue \"a b\\x00c\"", &[])
        .await
        .expect("push");
    let reply = within(waiting).await.expect("task").expect("reply");
    let rows = reply.result.expect("rows").rows;
    let cells: Vec<String> = rows
        .iter()
        .flat_map(|row| row.values.iter().map(|value| format!("{value:?}")))
        .collect();
    assert!(
        cells.iter().any(|cell| cell.contains("zqlz:live:queue"))
            && cells.iter().any(|cell| cell == "Bytes([97, 32, 98, 0, 99])"),
        "{cells:?}"
    );
    let empty = connection
        .execute("BLPOP zqlz:live:queue 1", &[])
        .await
        .expect("timeout is a nil reply, not an error");
    assert!(empty.result.is_none());
}

#[tokio::test]
async fn the_console_refuses_what_would_move_the_shared_connection_and_names_server_errors() {
    let Some(config) = config() else {
        return;
    };
    let connection = RedisDriver::new().connect(&config).await.expect("connect");
    for command in ["SELECT 3", "select 3", "SUBSCRIBE news", "MONITOR", "MULTI"] {
        let error = connection
            .execute(command, &[])
            .await
            .expect_err(command)
            .to_string();
        assert!(error.contains("not supported in the Redis console"), "{command}: {error}");
    }
    connection
        .execute("SET zqlz:live:plain 1", &[])
        .await
        .expect("set");
    let error = connection
        .execute("LPUSH zqlz:live:plain x", &[])
        .await
        .expect_err("wrong type")
        .to_string();
    assert!(error.contains("WRONGTYPE Operation"), "{error}");
    let binary = connection
        .execute("SET zqlz:live:plain \"\\xff\\x00\\xfe\"", &[])
        .await;
    assert!(binary.is_err(), "bytes that are not text cannot be typed");
    connection
        .execute("SETRANGE zqlz:live:plain 0 \"\\x01\\x02\"", &[])
        .await
        .expect("setrange");
    let reply = connection
        .execute("GET zqlz:live:plain", &[])
        .await
        .expect("get");
    assert_eq!(
        first_cell(&reply),
        Some(zqlz_core::Value::Bytes(vec![1, 2])),
        "a reply that is not text arrives as bytes"
    );
    connection
        .execute("DEL zqlz:live:plain", &[])
        .await
        .expect("del");
}
