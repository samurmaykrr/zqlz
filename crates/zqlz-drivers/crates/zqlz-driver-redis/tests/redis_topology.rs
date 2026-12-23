//! Cluster and Sentinel against real servers. `script/e2e/redis-topology` starts both and prints
//! `ZQLZ_IT_REDIS_CLUSTER_URLS` and `ZQLZ_IT_REDIS_SENTINEL`; without them these tests skip.

use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;
use zqlz_core::{
    Connection, ConnectionConfig, DatabaseDriver, KeyValueKind, KeyValueSaveRequest,
    KeyValueScanRequest, Value,
};
use zqlz_driver_redis::RedisDriver;

/// `redis://host:port,redis://host:port[/master]` as (host, port) pairs and the trailing path.
fn nodes(variable: &str) -> Option<(Vec<(String, u16)>, String)> {
    let Ok(text) = std::env::var(variable) else {
        eprintln!("skipping: {variable} is not set");
        return None;
    };
    let mut path = String::new();
    let nodes = text
        .split(',')
        .map(|url| {
            let url = url::Url::parse(url.trim()).expect("node URL");
            let trimmed = url.path().trim_start_matches('/');
            if !trimmed.is_empty() {
                path = trimmed.to_string();
            }
            (
                url.host_str().expect("node host").to_string(),
                url.port().unwrap_or(6379),
            )
        })
        .collect();
    Some((nodes, path))
}

fn topology_config(mode: &str, nodes: &[(String, u16)]) -> ConnectionConfig {
    let (host, port) = &nodes[0];
    let more = nodes[1..]
        .iter()
        .map(|(host, port)| format!("{host}:{port}"))
        .collect::<Vec<_>>()
        .join(", ");
    ConnectionConfig::new("redis", "topology")
        .with_param("host", host.clone())
        .with_param("port", port.to_string())
        .with_param("topology", mode)
        .with_param("topology_nodes", more)
}

fn text(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

/// The Pro tools page through `SCAN` with the cursor as an opaque string.
async fn scan_all(connection: &dyn Connection, pattern: &str) -> Vec<String> {
    let mut cursor = "0".to_string();
    let mut keys = Vec::new();
    loop {
        let reply = connection
            .query(
                "SCAN",
                &[
                    Value::String(cursor.clone()),
                    Value::String("MATCH".into()),
                    Value::String(pattern.into()),
                    Value::String("COUNT".into()),
                    Value::String("5".into()),
                ],
            )
            .await
            .expect("SCAN");
        let mut values = reply.rows.iter().map(|row| text(row.get(1)));
        cursor = values.next().expect("cursor");
        keys.extend(values);
        if cursor == "0" {
            keys.sort();
            return keys;
        }
    }
}

#[tokio::test]
async fn cluster_browses_writes_and_deletes_across_masters() {
    let Some((nodes, _)) = nodes("ZQLZ_IT_REDIS_CLUSTER_URLS") else {
        return;
    };
    let config = topology_config("cluster", &nodes);
    let connection: Arc<dyn Connection> = RedisDriver::new()
        .connect(&config)
        .await
        .expect("connect to the cluster");
    let prefix = format!("zqlz:cluster:{}:", Uuid::new_v4());
    let mut expected: Vec<String> = (0..40).map(|index| format!("{prefix}{index}")).collect();
    expected.sort();
    for key in &expected {
        connection
            .execute(&format!("SET {key} value"), &[])
            .await
            .expect("SET routes by slot");
    }

    assert_eq!(
        scan_all(connection.as_ref(), &format!("{prefix}*")).await,
        expected
    );

    let store = connection.as_key_value_store().expect("key-value store");
    let databases = store.list_key_value_databases().await.expect("databases");
    assert_eq!(
        databases
            .iter()
            .map(|database| database.index)
            .collect::<Vec<_>>(),
        vec![0]
    );
    let scanned = store
        .scan_keys(KeyValueScanRequest {
            database_index: 0,
            limit: 100_000,
            scan_batch_size: 7,
        })
        .await
        .expect("scan_keys");
    assert!(expected.iter().all(|key| scanned.keys.contains(key)));

    let error = connection
        .execute(&format!("RENAME {}1 {}2", prefix, prefix), &[])
        .await
        .expect_err("keys in different slots");
    assert!(error.to_string().contains("hash slot"), "{error}");

    let renamed = format!("{prefix}renamed");
    store
        .save_key(KeyValueSaveRequest {
            original_key: format!("{prefix}0"),
            new_key: renamed.clone(),
            kind: KeyValueKind::String,
            serialized_value: "saved".to_string(),
            ttl_seconds: None,
            temporary_key: format!("zqlz:tmp:{}", Uuid::new_v4()),
            keep_ttl: false,
            expected_digest: None,
        })
        .await
        .expect("save through a temporary key in the target's slot");
    let saved = connection
        .query(&format!("GET {renamed}"), &[])
        .await
        .expect("GET");
    assert_eq!(text(saved.rows.first().and_then(|row| row.get(1))), "saved");

    let all: Vec<String> = scan_all(connection.as_ref(), &format!("{prefix}*")).await;
    let deleted = connection
        .execute(&format!("DEL {}", all.join(" ")), &[])
        .await
        .expect("DEL splits across slots");
    assert_eq!(deleted.affected_rows, all.len() as u64);

    let mut wrong_database = config.clone().with_param("database", "1");
    wrong_database.name = "cluster db 1".to_string();
    let error = RedisDriver::new()
        .connect(&wrong_database)
        .await
        .err()
        .expect("cluster has no database 1");
    assert!(error.to_string().contains("database 0"), "{error}");
}

fn sentinel_master(sentinel: &(String, u16), name: &str) -> (String, u16) {
    let client = redis::Client::open(format!("redis://{}:{}", sentinel.0, sentinel.1))
        .expect("sentinel client");
    let mut connection = client.get_connection().expect("sentinel connection");
    redis::cmd("SENTINEL")
        .arg("GET-MASTER-ADDR-BY-NAME")
        .arg(name)
        .query(&mut connection)
        .expect("master address")
}

fn role_of(node: &(String, u16)) -> String {
    let Ok(client) = redis::Client::open(format!("redis://{}:{}", node.0, node.1)) else {
        return String::new();
    };
    let Ok(mut connection) = client.get_connection() else {
        return String::new();
    };
    redis::cmd("ROLE")
        .query::<redis::Value>(&mut connection)
        .ok()
        .and_then(|role| match role {
            redis::Value::Array(parts) => match parts.into_iter().next() {
                Some(redis::Value::BulkString(role)) => String::from_utf8(role).ok(),
                _ => None,
            },
            _ => None,
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn sentinel_follows_a_failover() {
    let Some((sentinels, master_name)) = nodes("ZQLZ_IT_REDIS_SENTINEL") else {
        return;
    };
    let config =
        topology_config("sentinel", &sentinels).with_param("sentinel_master", master_name.clone());
    let connection = RedisDriver::new()
        .connect(&config)
        .await
        .expect("connect through Sentinel");
    let key = format!("zqlz:sentinel:{}", Uuid::new_v4());
    connection
        .execute(&format!("SET {key} before"), &[])
        .await
        .expect("SET on the first master");

    // Sentinel turns a failover down, or abandons it, while the last one is still settling.
    let before = sentinel_master(&sentinels[0], &master_name);
    let started = Instant::now();
    'failover: loop {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "failover did not finish"
        );
        let client = redis::Client::open(format!("redis://{}:{}", sentinels[0].0, sentinels[0].1))
            .expect("sentinel client");
        let mut sentinel = client.get_connection().expect("sentinel connection");
        if let Err(error) = redis::cmd("SENTINEL")
            .arg("FAILOVER")
            .arg(&master_name)
            .query::<()>(&mut sentinel)
        {
            eprintln!("SENTINEL FAILOVER refused: {error}");
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        let asked = Instant::now();
        while asked.elapsed() < Duration::from_secs(15) {
            if sentinel_master(&sentinels[0], &master_name) != before {
                break 'failover;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    // Until Sentinel demotes the old master, a write there would still succeed.
    let started = Instant::now();
    while role_of(&before) != "slave" {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the old master was never demoted"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    connection
        .execute(&format!("SET {key} after"), &[])
        .await
        .expect("SET reaches the new master");
    let after = sentinel_master(&sentinels[0], &master_name);
    let client = redis::Client::open(format!("redis://{}:{}", after.0, after.1)).expect("client");
    let mut new_master = client.get_connection().expect("new master");
    let value: String = redis::cmd("GET")
        .arg(&key)
        .query(&mut new_master)
        .expect("GET");
    assert_eq!(value, "after");
    connection
        .execute(&format!("DEL {key}"), &[])
        .await
        .expect("DEL");
}
