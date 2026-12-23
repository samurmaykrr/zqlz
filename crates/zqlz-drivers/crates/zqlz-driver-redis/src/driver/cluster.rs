//! Redis Cluster: connecting by seed nodes and scanning keys on every master

use redis::cluster_async::ClusterConnection;
use redis::cluster_routing::{RoutingInfo, SingleNodeRoutingInfo, get_slot};
use zqlz_core::{ConnectionConfig, Result, ZqlzError, security::TlsConfig};

use super::config::build_redis_connection_string;
use super::topology::{NodeAddress, validate_cluster_tls};
use super::{connect_error, get_redis_runtime};

/// A cluster `SCAN` cursor carries the master it is on in its low bits and that master's own
/// cursor above them, so it stays a number that ends at 0 like a single node's.
const NODE_INDEX_BITS: u32 = 10;

pub(super) async fn connect_cluster(
    config: &ConnectionConfig,
    tls_config: &TlsConfig,
    seeds: &[NodeAddress],
) -> Result<ClusterConnection> {
    validate_cluster_tls(tls_config)?;
    let config = config.clone().with_param("database", "0");
    let urls: Vec<String> = seeds
        .iter()
        .map(|seed| build_redis_connection_string(&config, tls_config, &seed.host, seed.port))
        .collect();
    get_redis_runtime()
        .spawn(async move {
            let client = redis::cluster::ClusterClientBuilder::new(urls)
                .build()
                .map_err(connect_error)?;
            let mut connection = client.get_async_connection().await.map_err(connect_error)?;
            redis::cmd("PING")
                .query_async::<redis::Value>(&mut connection)
                .await
                .map_err(connect_error)?;
            Ok(connection)
        })
        .await
        .map_err(|error| ZqlzError::Driver(format!("Redis connection task failed: {error}")))?
}

/// `key` behind a hash tag that lands in `target`'s slot, so `RENAME key target` works.
pub(super) fn same_slot_key(key: &str, target: &str) -> String {
    let slot = get_slot(target.as_bytes());
    // Short decimal tags reach every one of the 16384 slots well before this bound.
    match (0..1_000_000u32)
        .map(|number| number.to_string())
        .find(|tag| get_slot(tag.as_bytes()) == slot)
    {
        Some(tag) => format!("{{{tag}}}{key}"),
        None => key.to_string(),
    }
}

pub(super) fn is_scan(command: &redis::Cmd) -> bool {
    matches!(
        command.args_iter().next(),
        Some(redis::Arg::Simple(name)) if name.eq_ignore_ascii_case(b"SCAN")
    )
}

/// Masters in a stable order, as the cluster's slot map names them.
pub(super) async fn masters(
    connection: &mut ClusterConnection,
) -> redis::RedisResult<Vec<NodeAddress>> {
    let slots: redis::Value = redis::cmd("CLUSTER")
        .arg("SLOTS")
        .query_async(connection)
        .await?;
    let mut masters: Vec<NodeAddress> = match slots {
        redis::Value::Array(ranges) => ranges
            .iter()
            .filter_map(|range| match range {
                redis::Value::Array(parts) => parts.get(2).and_then(node_address),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    masters.sort_by(|left, right| (&left.host, left.port).cmp(&(&right.host, right.port)));
    masters.dedup();
    Ok(masters)
}

fn node_address(value: &redis::Value) -> Option<NodeAddress> {
    let redis::Value::Array(parts) = value else {
        return None;
    };
    let host = match parts.first()? {
        redis::Value::BulkString(bytes) => String::from_utf8(bytes.clone()).ok()?,
        redis::Value::SimpleString(text) => text.clone(),
        _ => return None,
    };
    let port = match parts.get(1)? {
        redis::Value::Int(port) => u16::try_from(*port).ok()?,
        _ => return None,
    };
    Some(NodeAddress { host, port })
}

/// `SCAN cursor [options]` across every master, one after another.
pub(super) async fn scan(
    connection: &mut ClusterConnection,
    command: &redis::Cmd,
) -> redis::RedisResult<redis::Value> {
    let mut arguments = command
        .args_iter()
        .skip(1)
        .filter_map(|argument| match argument {
            redis::Arg::Simple(bytes) => Some(bytes.to_vec()),
            redis::Arg::Cursor => None,
        });
    let cursor_text = arguments.next().ok_or_else(|| {
        redis::RedisError::from((
            redis::ErrorKind::ClientError,
            "ERR wrong number of arguments for 'scan' command",
        ))
    })?;
    let cursor = std::str::from_utf8(&cursor_text)
        .ok()
        .and_then(|text| text.parse::<u64>().ok())
        .ok_or_else(|| invalid_cursor(&cursor_text))?;
    let (node_index, node_cursor) = split_cursor(cursor);
    let masters = masters(connection).await?;
    let Some(master) = masters.get(node_index) else {
        return Ok(scan_reply(0, Vec::new()));
    };

    let mut node_command = redis::cmd("SCAN");
    node_command.arg(node_cursor);
    for argument in arguments {
        node_command.arg(argument);
    }
    let reply = connection
        .route_command(
            &node_command,
            RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                host: master.host.clone(),
                port: master.port,
            }),
        )
        .await?;
    let (next_node_cursor, keys): (u64, Vec<redis::Value>) = redis::from_redis_value(&reply)?;
    let next = if next_node_cursor != 0 {
        join_cursor(node_index, next_node_cursor).ok_or_else(|| invalid_cursor(&cursor_text))?
    } else if node_index + 1 < masters.len() {
        join_cursor(node_index + 1, 0).ok_or_else(|| invalid_cursor(&cursor_text))?
    } else {
        0
    };
    Ok(scan_reply(next, keys))
}

fn scan_reply(cursor: u64, keys: Vec<redis::Value>) -> redis::Value {
    redis::Value::Array(vec![
        redis::Value::BulkString(cursor.to_string().into_bytes()),
        redis::Value::Array(keys),
    ])
}

fn invalid_cursor(cursor: &[u8]) -> redis::RedisError {
    redis::RedisError::from((
        redis::ErrorKind::ClientError,
        "ERR invalid cursor",
        String::from_utf8_lossy(cursor).into_owned(),
    ))
}

fn split_cursor(cursor: u64) -> (usize, u64) {
    let mask = (1u64 << NODE_INDEX_BITS) - 1;
    ((cursor & mask) as usize, cursor >> NODE_INDEX_BITS)
}

/// `None` when the node's cursor or index doesn't fit, which no real cluster reaches.
fn join_cursor(node_index: usize, node_cursor: u64) -> Option<u64> {
    let node_index = u64::try_from(node_index).ok()?;
    if node_index >> NODE_INDEX_BITS != 0 || node_cursor.leading_zeros() < NODE_INDEX_BITS {
        return None;
    }
    Some(node_cursor << NODE_INDEX_BITS | node_index)
}

#[cfg(test)]
mod cluster_tests {
    use super::*;

    #[test]
    fn cursors_round_trip_and_start_at_zero() {
        assert_eq!(split_cursor(0), (0, 0));
        for (node_index, node_cursor) in [(0, 17), (2, 0), (5, 123_456_789), (1023, 1)] {
            let cursor = join_cursor(node_index, node_cursor).unwrap();
            assert_ne!(cursor, 0);
            assert_eq!(split_cursor(cursor), (node_index, node_cursor));
        }
        assert!(join_cursor(1024, 0).is_none());
        assert!(join_cursor(0, u64::MAX).is_none());
    }

    #[test]
    fn temporary_keys_share_the_target_slot() {
        for target in ["user:1", "{user}:1", "a}b", "", "ключ"] {
            let key = same_slot_key("zqlz:tmp:1", target);
            assert!(key.ends_with("zqlz:tmp:1"));
            assert_eq!(
                get_slot(key.as_bytes()),
                get_slot(target.as_bytes()),
                "{target}"
            );
        }
    }

    #[test]
    fn scan_is_recognised_in_any_case() {
        assert!(is_scan(redis::cmd("scan").arg(0)));
        assert!(!is_scan(redis::cmd("SSCAN").arg("key").arg(0)));
    }

    #[test]
    fn slot_ranges_name_their_master() {
        let master = redis::Value::Array(vec![
            redis::Value::BulkString(b"10.0.0.1".to_vec()),
            redis::Value::Int(7000),
            redis::Value::BulkString(b"id".to_vec()),
        ]);
        assert_eq!(
            node_address(&master),
            Some(NodeAddress {
                host: "10.0.0.1".to_string(),
                port: 7000
            })
        );
        assert_eq!(node_address(&redis::Value::Int(1)), None);
    }
}
