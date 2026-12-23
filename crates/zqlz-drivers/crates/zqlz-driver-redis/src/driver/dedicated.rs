//! A connection of its own for commands that take it over, like `SUBSCRIBE` and `MONITOR`.
//! It reaches the server exactly like the shared one: same tunnel, TLS and ACL login.

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufStream};
use zqlz_core::{ConnectionConfig, Result, ZqlzError};

use super::{
    config, connect_error,
    resp::{Frame, read_frame},
    sentinel,
    topology::{self, Topology},
};
use crate::RedisSshTunnel;

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub(super) struct Dedicated {
    stream: BufStream<Box<dyn Stream>>,
    /// Lives as long as the connection.
    _ssh_tunnel: Option<RedisSshTunnel>,
}

/// The config pointed at the node to dial: the master Sentinel names now, or a cluster's first
/// node.
async fn target(config: &ConnectionConfig) -> Result<ConnectionConfig> {
    let address = match topology::topology(config)? {
        Topology::Standalone => return Ok(config.clone()),
        Topology::Sentinel(settings) => {
            sentinel::find_master(config, &config::build_tls_config(config)?, &settings).await?
        }
        // ponytail: one node; cluster-wide PUBLISH reaches it, but MONITOR sees only that node
        // and a shard channel must be read on the node that owns its slot.
        Topology::Cluster { seeds } => seeds.into_iter().next().ok_or_else(|| {
            ZqlzError::Configuration("A Redis Cluster connection needs a node".to_string())
        })?,
    };
    Ok(config
        .clone()
        .with_param("host", address.host)
        .with_param("port", address.port.to_string()))
}

impl Dedicated {
    /// Needs a Tokio runtime.
    pub(super) async fn open(config: &ConnectionConfig) -> Result<Self> {
        let config = target(config).await?;
        let endpoint = config::endpoint(&config)?;
        let forward_errors = endpoint.forward_errors.clone();
        Self::dial(endpoint)
            .await
            .map_err(|error| forward_errors.annotate(error))
    }

    async fn dial(endpoint: config::Endpoint) -> Result<Self> {
        let client = redis::Client::open(endpoint.connection_string.as_str()).map_err(|error| {
            ZqlzError::Driver(format!("Failed to create Redis client: {error}"))
        })?;
        let mut login = client.get_connection_info().redis.clone();
        // What `read_frame` understands.
        login.protocol = redis::ProtocolVersion::RESP2;

        let dial_host = endpoint
            .connect_host
            .trim_start_matches('[')
            .trim_end_matches(']');
        let tcp_stream = tokio::net::TcpStream::connect((dial_host, endpoint.connect_port))
            .await
            .map_err(|error| {
                ZqlzError::Driver(format!(
                    "Failed to connect to Redis at {dial_host}:{}: {error}",
                    endpoint.connect_port
                ))
            })?;
        let mut stream: Box<dyn Stream> =
            match &endpoint.tls_connector {
                None => Box::new(tcp_stream),
                Some(tls_connector) => {
                    let tls_host = endpoint.host.trim_start_matches('[').trim_end_matches(']');
                    Box::new(tls_connector.connect(tls_host, tcp_stream).await.map_err(
                        |error| {
                            ZqlzError::Driver(format!(
                                "Redis TLS handshake with {tls_host} failed: {error}"
                            ))
                        },
                    )?)
                }
            };

        // Only for the login: it reads exactly the replies to `AUTH`, `SELECT` and
        // `CLIENT SETINFO`, so nothing the server sends later is left in its buffer.
        #[allow(deprecated)]
        redis::aio::Connection::new(&login, &mut stream)
            .await
            .map_err(connect_error)?;

        Ok(Self {
            stream: BufStream::new(stream),
            _ssh_tunnel: endpoint.ssh_tunnel,
        })
    }

    pub(super) async fn send(&mut self, command: &redis::Cmd) -> Result<()> {
        self.stream
            .write_all(&command.get_packed_command())
            .await
            .map_err(lost)?;
        self.stream.flush().await.map_err(lost)
    }

    pub(super) async fn read(&mut self) -> Result<Frame> {
        read_frame(&mut self.stream).await
    }
}

fn lost(error: std::io::Error) -> ZqlzError {
    ZqlzError::Connection(format!("Lost the Redis connection: {error}"))
}
