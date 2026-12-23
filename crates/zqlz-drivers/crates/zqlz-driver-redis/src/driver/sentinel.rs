//! Finding the master through Sentinel, on connect and again after a failover

use zqlz_core::{ConnectionConfig, Result, ZqlzError, security::TlsConfig};

use super::node::{NodeConnection, connect_node};
use super::topology::{NodeAddress, SentinelSettings};

/// Asks each sentinel in turn and connects to the first master one names.
pub(super) async fn connect_master(
    config: &ConnectionConfig,
    tls_config: &TlsConfig,
    settings: &SentinelSettings,
) -> Result<NodeConnection> {
    let master = find_master(config, tls_config, settings).await?;
    let mut node = connect_node(config, tls_config, &master.host, master.port).await?;
    ensure_master(&mut node, &master, &settings.master_name).await?;
    tracing::debug!(host = %master.host, port = master.port, "connected to Sentinel master");
    Ok(node)
}

/// The address the first sentinel that answers gives for the master.
pub(super) async fn find_master(
    config: &ConnectionConfig,
    tls_config: &TlsConfig,
    settings: &SentinelSettings,
) -> Result<NodeAddress> {
    let sentinel_config = config
        .clone()
        .with_param("username", settings.username.clone().unwrap_or_default())
        .with_param("password", settings.password.clone().unwrap_or_default())
        .with_param("database", "0");
    let mut failures = Vec::new();
    for sentinel in &settings.sentinels {
        match master_address(
            &sentinel_config,
            tls_config,
            sentinel,
            &settings.master_name,
        )
        .await
        {
            Ok(master) => return Ok(master),
            Err(error) => failures.push(format!("{}:{}: {error}", sentinel.host, sentinel.port)),
        }
    }
    Err(ZqlzError::Connection(format!(
        "No sentinel named a master for '{}' ({})",
        settings.master_name,
        failures.join("; ")
    )))
}

async fn master_address(
    sentinel_config: &ConnectionConfig,
    tls_config: &TlsConfig,
    sentinel: &NodeAddress,
    master_name: &str,
) -> Result<NodeAddress> {
    let mut node = connect_node(sentinel_config, tls_config, &sentinel.host, sentinel.port).await?;
    let reply: Option<(String, u16)> = redis::cmd("SENTINEL")
        .arg("GET-MASTER-ADDR-BY-NAME")
        .arg(master_name)
        .query_async(&mut node.connection)
        .await
        .map_err(|error| ZqlzError::Driver(error.to_string()))?;
    let (host, port) = reply.ok_or_else(|| {
        ZqlzError::Driver(format!("doesn't monitor a master named '{master_name}'"))
    })?;
    Ok(NodeAddress { host, port })
}

/// A sentinel can still name the old master in the seconds a failover takes.
async fn ensure_master(
    node: &mut NodeConnection,
    master: &NodeAddress,
    master_name: &str,
) -> Result<()> {
    let role: redis::Value = redis::cmd("ROLE")
        .query_async(&mut node.connection)
        .await
        .map_err(|error| ZqlzError::Driver(format!("ROLE failed on the master: {error}")))?;
    let is_master = match &role {
        redis::Value::Array(parts) => matches!(
            parts.first(),
            Some(redis::Value::BulkString(role)) if role.as_slice() == b"master"
        ),
        _ => false,
    };
    if !is_master {
        return Err(ZqlzError::Connection(format!(
            "Sentinel names {}:{} as the master of '{master_name}', but it is a replica; a failover may be under way",
            master.host, master.port
        )));
    }
    Ok(())
}

/// What a client sees when its master is demoted or goes away.
pub(super) fn lost_master(error: &redis::RedisError) -> bool {
    error.kind() == redis::ErrorKind::ReadOnly
        || error.is_io_error()
        || error.is_connection_dropped()
        || error.is_connection_refusal()
}
