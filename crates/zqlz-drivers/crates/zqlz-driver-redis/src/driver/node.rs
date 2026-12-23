//! One connection to one server, through an SSH tunnel and TLS when the config asks for them

use zqlz_core::{ConnectionConfig, Result, ZqlzError, security::TlsConfig};

use crate::RedisSshTunnel;

use super::config::{build_redis_connection_string, build_ssh_tunnel, build_tls_connector};
use super::{connect_error, get_redis_runtime};

pub(super) struct NodeConnection {
    pub connection: redis::aio::MultiplexedConnection,
    pub _ssh_tunnel: Option<RedisSshTunnel>,
}

/// Credentials and database come from `config`, so a sentinel is reached with a config whose
/// username and password are the sentinel's.
pub(super) async fn connect_node(
    config: &ConnectionConfig,
    tls_config: &TlsConfig,
    host: &str,
    port: u16,
) -> Result<NodeConnection> {
    let ssh_tunnel = {
        let config = config.clone();
        let host = host.to_string();
        get_redis_runtime()
            .spawn_blocking(move || build_ssh_tunnel(&config, &host, port))
            .await
            .map_err(|error| ZqlzError::Driver(format!("SSH tunnel task failed: {error}")))??
    };
    let forward_errors = ssh_tunnel
        .as_ref()
        .map(RedisSshTunnel::forward_errors)
        .unwrap_or_default();
    let (connect_host, connect_port) = match ssh_tunnel.as_ref() {
        Some(tunnel) => ("127.0.0.1".to_string(), tunnel.local_port()),
        None => (host.to_string(), port),
    };
    let connection_string =
        build_redis_connection_string(config, tls_config, &connect_host, connect_port);
    let tls_connector = build_tls_connector(tls_config)?;
    let tls_host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();

    // redis-rs needs a Tokio runtime for DNS and sockets, and the caller may not be on one.
    let mut connection = get_redis_runtime()
        .spawn(async move {
            let client = redis::Client::open(connection_string.as_str()).map_err(|error| {
                ZqlzError::Driver(format!("Failed to create Redis client: {error}"))
            })?;

            let Some(tls_connector) = tls_connector else {
                return client
                    .get_multiplexed_async_connection()
                    .await
                    .map_err(connect_error);
            };

            // Dial the tunnel (or server) but verify the certificate against the
            // real server host, so TLS works through SSH tunnels.
            let dial_host = connect_host.trim_start_matches('[').trim_end_matches(']');
            let tcp_stream = tokio::net::TcpStream::connect((dial_host, connect_port))
                .await
                .map_err(|error| {
                    ZqlzError::Driver(format!(
                        "Failed to connect to Redis at {dial_host}:{connect_port}: {error}"
                    ))
                })?;
            let tls_stream =
                tls_connector
                    .connect(&tls_host, tcp_stream)
                    .await
                    .map_err(|error| {
                        ZqlzError::Driver(format!(
                            "Redis TLS handshake with {tls_host} failed: {error}"
                        ))
                    })?;
            let (connection, driver) = redis::aio::MultiplexedConnection::new(
                &client.get_connection_info().redis,
                tls_stream,
            )
            .await
            .map_err(connect_error)?;
            tokio::spawn(driver);
            Ok(connection)
        })
        .await
        .map_err(|error| ZqlzError::Driver(format!("Redis connection task failed: {error}")))?
        .map_err(|error| forward_errors.annotate(error))?;

    // Authentication errors only surface on the first command.
    let ping: redis::RedisResult<String> = redis::cmd("PING").query_async(&mut connection).await;
    match ping {
        Ok(response) if response != "PONG" => {
            tracing::warn!("Unexpected PING response: {}", response);
        }
        Ok(_) => {}
        Err(error) => {
            let message = error.to_string();
            if message.contains("NOAUTH") || message.contains("Authentication") {
                return Err(ZqlzError::Driver(
                    "Redis authentication required. Please provide a password in connection settings.".to_string(),
                ));
            }
            return Err(forward_errors.annotate(ZqlzError::Driver(format!(
                "Redis connection verification failed: {error}"
            ))));
        }
    }

    Ok(NodeConnection {
        connection,
        _ssh_tunnel: ssh_tunnel,
    })
}
