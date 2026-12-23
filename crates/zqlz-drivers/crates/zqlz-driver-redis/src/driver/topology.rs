//! How the server is deployed: one node, a master found through Sentinel, or a Redis Cluster

use zqlz_core::{
    ConnectionConfig, Result, ZqlzError,
    security::{TlsConfig, TlsMode},
};

use super::config::{parse_bool, redis_database, redis_port};

const SENTINEL_DEFAULT_PORT: u16 = 26379;
const NODE_DEFAULT_PORT: u16 = 6379;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NodeAddress {
    pub host: String,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Topology {
    Standalone,
    Sentinel(SentinelSettings),
    Cluster { seeds: Vec<NodeAddress> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SentinelSettings {
    pub sentinels: Vec<NodeAddress>,
    pub master_name: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl Topology {
    pub fn is_cluster(&self) -> bool {
        matches!(self, Topology::Cluster { .. })
    }
}

/// The General tab's host and port are the first node; the Nodes field adds more.
pub(super) fn topology(config: &ConnectionConfig) -> Result<Topology> {
    let mode = config
        .get_string("topology")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "standalone".to_string());
    let text = |key: &str| {
        config
            .get_string(key)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    match mode.to_ascii_lowercase().as_str() {
        "standalone" => Ok(Topology::Standalone),
        "sentinel" => {
            let master_name = text("sentinel_master").ok_or_else(|| {
                ZqlzError::Configuration("Sentinel mode needs the master name".to_string())
            })?;
            Ok(Topology::Sentinel(SentinelSettings {
                sentinels: node_list(config, SENTINEL_DEFAULT_PORT)?,
                master_name,
                username: text("sentinel_username"),
                password: text("sentinel_password"),
            }))
        }
        "cluster" => {
            if redis_database(config) != 0 {
                return Err(ZqlzError::Configuration(
                    "Redis Cluster only has database 0".to_string(),
                ));
            }
            if parse_bool(config, "ssh_enabled", false) {
                return Err(ZqlzError::Configuration(
                    "Redis Cluster can't run through an SSH tunnel: nodes send the client to their own addresses"
                        .to_string(),
                ));
            }
            Ok(Topology::Cluster {
                seeds: node_list(config, NODE_DEFAULT_PORT)?,
            })
        }
        other => Err(ZqlzError::Configuration(format!(
            "Invalid Redis mode: {other}"
        ))),
    }
}

fn node_list(config: &ConnectionConfig, default_port: u16) -> Result<Vec<NodeAddress>> {
    let mut nodes = Vec::new();
    if let Some(host) = config
        .get_string("host")
        .map(|host| host.trim().to_string())
        .filter(|host| !host.is_empty())
    {
        nodes.push(NodeAddress {
            host,
            port: redis_port(config),
        });
    }
    for entry in config
        .get_string("topology_nodes")
        .unwrap_or_default()
        .split([',', ' ', '\n'])
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let node = parse_node(entry, default_port)?;
        if !nodes.contains(&node) {
            nodes.push(node);
        }
    }
    if nodes.is_empty() {
        return Err(ZqlzError::Configuration(
            "Give at least one node as host:port".to_string(),
        ));
    }
    Ok(nodes)
}

/// `host`, `host:port`, `[v6]` or `[v6]:port`.
fn parse_node(entry: &str, default_port: u16) -> Result<NodeAddress> {
    let invalid = || ZqlzError::Configuration(format!("Invalid node address: {entry}"));
    let (host, port) = if let Some(rest) = entry.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or_else(invalid)?;
        let port = match after.strip_prefix(':') {
            Some(port) => Some(port),
            None if after.is_empty() => None,
            None => return Err(invalid()),
        };
        (host, port)
    } else {
        match entry.rsplit_once(':') {
            Some((host, _)) if host.contains(':') => (entry, None),
            Some((host, port)) => (host, Some(port)),
            None => (entry, None),
        }
    };
    let port = match port {
        Some(port) => port
            .parse::<u16>()
            .ok()
            .filter(|port| *port > 0)
            .ok_or_else(invalid)?,
        None => default_port,
    };
    if host.is_empty() {
        return Err(invalid());
    }
    Ok(NodeAddress {
        host: host.to_string(),
        port,
    })
}

/// redis-rs dials cluster nodes itself, so it can't use our TLS connector: no custom CA, no
/// client certificate, and no CA check without the hostname check.
pub(super) fn validate_cluster_tls(tls_config: &TlsConfig) -> Result<()> {
    let unsupported = if tls_config.ca_cert.is_some() && tls_config.mode.requires_ca_verification()
    {
        Some("a CA certificate")
    } else if tls_config.client_cert.is_some() {
        Some("a client certificate")
    } else if tls_config.mode == TlsMode::VerifyCa {
        Some("Verify CA mode")
    } else {
        None
    };
    match unsupported {
        Some(what) => Err(ZqlzError::Configuration(format!(
            "Redis Cluster connections don't support {what} yet; use Required or Verify Full"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod topology_tests {
    use super::*;

    fn node(host: &str, port: u16) -> NodeAddress {
        NodeAddress {
            host: host.to_string(),
            port,
        }
    }

    #[test]
    fn standalone_is_the_default() {
        let config = ConnectionConfig::new("redis", "test");
        assert_eq!(topology(&config).unwrap(), Topology::Standalone);
    }

    #[test]
    fn sentinel_lists_the_general_host_first() {
        let mut config = ConnectionConfig::new("redis", "test")
            .with_param("topology", "sentinel")
            .with_param("port", "26379")
            .with_param("topology_nodes", "s2:26380, [::1], s3")
            .with_param("sentinel_master", "mymaster")
            .with_param("sentinel_password", "secret");
        config.host = "s1".to_string();

        let Topology::Sentinel(settings) = topology(&config).unwrap() else {
            panic!("expected sentinel");
        };

        assert_eq!(
            settings.sentinels,
            vec![
                node("s1", 26379),
                node("s2", 26380),
                node("::1", 26379),
                node("s3", 26379)
            ]
        );
        assert_eq!(settings.master_name, "mymaster");
        assert_eq!(settings.password.as_deref(), Some("secret"));
        assert!(settings.username.is_none());
    }

    #[test]
    fn sentinel_needs_a_master_name() {
        let config = ConnectionConfig::new("redis", "test").with_param("topology", "sentinel");
        let error = topology(&config).unwrap_err();
        assert!(error.to_string().contains("master name"));
    }

    #[test]
    fn cluster_rejects_other_databases_and_ssh() {
        let mut config = ConnectionConfig::new("redis", "test").with_param("topology", "cluster");
        config.host = "seed".to_string();
        assert_eq!(
            topology(&config.clone().with_param("database", "0")).unwrap(),
            Topology::Cluster {
                seeds: vec![node("seed", 6379)]
            }
        );

        let error = topology(&config.clone().with_param("database", "3")).unwrap_err();
        assert!(error.to_string().contains("database 0"));

        let error = topology(&config.with_param("ssh_enabled", "true")).unwrap_err();
        assert!(error.to_string().contains("SSH"));
    }

    #[test]
    fn node_addresses_reject_bad_ports() {
        assert_eq!(parse_node("[::1]:7000", 1).unwrap(), node("::1", 7000));
        assert_eq!(parse_node("fe80::1", 1).unwrap(), node("fe80::1", 1));
        for entry in ["host:0", "host:port", ":6379", "[::1]x"] {
            assert!(parse_node(entry, 6379).is_err(), "{entry}");
        }
    }

    #[test]
    fn cluster_tls_rejects_what_redis_rs_cannot_do() {
        assert!(validate_cluster_tls(&TlsConfig::require()).is_ok());
        assert!(validate_cluster_tls(&TlsConfig::new(TlsMode::VerifyFull)).is_ok());
        assert!(validate_cluster_tls(&TlsConfig::new(TlsMode::VerifyCa)).is_err());
        assert!(
            validate_cluster_tls(&TlsConfig::new(TlsMode::VerifyFull).ca_cert("/ca.pem")).is_err()
        );
        assert!(validate_cluster_tls(&TlsConfig::require().client_cert("/c", "/k")).is_err());
    }
}
