//! MySQL SSH Tunnel Support
//!
//! Provides SSH tunnel functionality for secure MySQL connections
//! through bastion/jump hosts. This module handles SSH session management,
//! authentication, and port forwarding.
//!
//! This implementation shares the core SSH tunneling logic with the PostgreSQL
//! module but is tailored for MySQL's default port and connection patterns.

use anyhow::{Context, Result};
use ssh2::{
    BlockDirections, CheckResult, ErrorCode, HashType, HostKeyType, KnownHostFileKind, MethodType,
    Session,
};
use std::collections::VecDeque;
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};
use zqlz_core::ZqlzError;
use zqlz_core::security::{SshAuthMethod, SshTunnelConfig};

/// Error types for MySQL SSH tunnel operations
#[derive(Debug, thiserror::Error)]
pub enum MysqlSshTunnelError {
    /// Failed to connect to SSH server
    #[error("Failed to connect to SSH server {host}:{port}: {source}")]
    ConnectionFailed {
        host: String,
        port: u16,
        source: std::io::Error,
    },

    /// SSH handshake failed
    #[error("SSH handshake failed: {0}")]
    HandshakeFailed(String),

    /// Authentication failed
    #[error("SSH authentication failed: {0}")]
    AuthenticationFailed(String),

    /// Failed to establish port forwarding
    #[error("Failed to establish port forwarding: {0}")]
    PortForwardingFailed(String),

    /// SSH agent not available
    #[error("SSH agent not available: {0}")]
    AgentNotAvailable(String),

    /// Private key file not found
    #[error("Private key file not found: {path}")]
    PrivateKeyNotFound { path: String },

    /// Invalid private key format
    #[error("Invalid private key format: {0}")]
    InvalidPrivateKey(String),

    /// The server's host key does not match known_hosts
    #[error("SSH host key verification failed: {0}")]
    HostKeyVerificationFailed(String),

    /// Tunnel is closed
    #[error("SSH tunnel is closed")]
    TunnelClosed,
}

/// An SSH tunnel for MySQL connections
///
/// This struct manages an SSH session and provides local port forwarding
/// to a remote MySQL server. When dropped, all resources are cleaned up.
///
/// # Example
///
/// ```ignore
/// use zqlz_drivers::mysql::MysqlSshTunnel;
/// use zqlz_core::security::SshTunnelConfig;
///
/// let config = SshTunnelConfig::with_password("bastion.example.com", "user", "password");
/// let tunnel = MysqlSshTunnel::new(&config, "db.internal", 3306)?;
///
/// // Connect to the tunnel's local port
/// let url = format!("mysql://user:pass@127.0.0.1:{}/mydb", tunnel.local_port());
/// ```
pub struct MysqlSshTunnel {
    local_port: u16,
    remote_host: String,
    remote_port: u16,
    is_running: Arc<AtomicBool>,
    forward_thread: Option<thread::JoinHandle<()>>,
    forward_errors: ForwardErrorRecord,
}

impl std::fmt::Debug for MysqlSshTunnel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MysqlSshTunnel")
            .field("local_port", &self.local_port)
            .field("remote_host", &self.remote_host)
            .field("remote_port", &self.remote_port)
            .field("is_running", &self.is_running.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

impl MysqlSshTunnel {
    /// Default MySQL port
    pub const DEFAULT_MYSQL_PORT: u16 = 3306;

    /// Create a new SSH tunnel for MySQL
    ///
    /// Establishes an SSH connection to the configured host and sets up
    /// local port forwarding to the remote MySQL server.
    ///
    /// # Arguments
    ///
    /// * `config` - SSH tunnel configuration
    /// * `remote_host` - The MySQL server hostname (as seen from the SSH server)
    /// * `remote_port` - The MySQL server port (typically 3306)
    ///
    /// # Returns
    ///
    /// A new `MysqlSshTunnel` with a local port ready for connections.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let config = SshTunnelConfig::with_password("bastion.example.com", "user", "password");
    /// let tunnel = MysqlSshTunnel::new(&config, "mysql.internal", 3306)?;
    /// println!("Connect to: 127.0.0.1:{}", tunnel.local_port());
    /// ```
    pub fn new(config: &SshTunnelConfig, remote_host: &str, remote_port: u16) -> Result<Self> {
        config.validate().context("Invalid SSH configuration")?;

        info!(
            ssh_host = %config.host,
            ssh_port = config.port,
            remote_host = %remote_host,
            remote_port = remote_port,
            "Establishing MySQL SSH tunnel"
        );

        let timeout = Duration::from_secs(config.timeout_seconds as u64);
        let tcp = connect_ssh_server(&config.host, config.port, timeout).map_err(|e| {
            MysqlSshTunnelError::ConnectionFailed {
                host: config.host.clone(),
                port: config.port,
                source: e,
            }
        })?;

        tcp.set_read_timeout(Some(timeout))?;
        tcp.set_write_timeout(Some(timeout))?;

        let mut session = Session::new()?;
        // libssh2 polls a non-blocking socket internally, so without an API timeout a dead
        // network hangs the handshake or authentication forever.
        session.set_timeout(config.timeout_seconds.saturating_mul(1000));
        session.set_tcp_stream(tcp);
        let known_host_entries =
            load_known_host_entries(&session, &known_hosts_files(), &config.host, config.port);
        restrict_host_key_types(&session, &known_host_entries.trusted);
        session.handshake().map_err(|e| {
            MysqlSshTunnelError::HandshakeFailed(format!("SSH handshake failed: {}", e))
        })?;

        verify_host_key(&session, &config.host, config.port, &known_host_entries)?;
        authenticate(&mut session, &config.username, &config.auth)?;

        if config.keepalive_seconds > 0 {
            session.set_keepalive(true, config.keepalive_seconds);
        }

        // libssh2 can only read the socket from inside a channel call, and a reply it owes
        // the server can sit half-sent while no tunnel connection is open. This idle session
        // channel gives the forwarder a channel to read through; without one the tunnel
        // simply cannot finish such a reply while idle.
        let probe = match session.channel_session() {
            Ok(channel) => Some(channel),
            Err(e) => {
                debug!("SSH server refused the idle session channel: {}", e);
                None
            }
        };

        // One thread forwards every connection in turn, so none of its calls may wait.
        session.set_blocking(false);

        // Bind here and hand the listener to the thread, so the port cannot be taken by
        // another process and connects right after `new()` returns are never refused.
        let listener =
            TcpListener::bind("127.0.0.1:0").context("Failed to bind local tunnel port")?;
        let local_port = listener.local_addr()?.port();
        listener.set_nonblocking(true)?;

        let is_running = Arc::new(AtomicBool::new(true));
        let forward_errors = ForwardErrorRecord::default();
        let forwarder = Forwarder::new(
            session,
            listener,
            remote_host.to_string(),
            remote_port,
            config,
            forward_errors.clone(),
            probe,
        );
        let forward_thread = thread::spawn({
            let is_running = is_running.clone();
            move || forwarder.run(&is_running)
        });

        info!(
            local_port = local_port,
            remote = format!("{}:{}", remote_host, remote_port),
            "MySQL SSH tunnel established"
        );

        Ok(Self {
            local_port,
            remote_host: remote_host.to_string(),
            remote_port,
            is_running,
            forward_thread: Some(forward_thread),
            forward_errors,
        })
    }

    /// Create a new SSH tunnel using the default MySQL port (3306)
    ///
    /// This is a convenience method that calls `new()` with port 3306.
    pub fn with_default_port(config: &SshTunnelConfig, remote_host: &str) -> Result<Self> {
        Self::new(config, remote_host, Self::DEFAULT_MYSQL_PORT)
    }

    /// Get the local port number
    ///
    /// Use this port to connect to the tunneled MySQL server.
    pub fn local_port(&self) -> u16 {
        self.local_port
    }

    /// Get the remote host
    pub fn remote_host(&self) -> &str {
        &self.remote_host
    }

    /// Get the remote port
    pub fn remote_port(&self) -> u16 {
        self.remote_port
    }

    /// Check if the tunnel is still active
    pub fn is_active(&self) -> bool {
        self.is_running.load(Ordering::SeqCst)
    }

    /// The tunnel's most recent port-forward failure, kept current as connections fail
    pub fn forward_errors(&self) -> ForwardErrorRecord {
        self.forward_errors.clone()
    }
}

impl Drop for MysqlSshTunnel {
    fn drop(&mut self) {
        info!(local_port = self.local_port, "Closing MySQL SSH tunnel");

        self.is_running.store(false, Ordering::SeqCst);

        // The forwarding thread closes its channels and disconnects the session before it
        // exits, all within the SSH timeout.
        if let Some(handle) = self.forward_thread.take()
            && handle.join().is_err()
        {
            warn!("SSH tunnel forwarding thread panicked");
        }

        debug!("MySQL SSH tunnel closed");
    }
}

/// Authenticate to the SSH server using the configured method
fn authenticate(session: &mut Session, username: &str, auth: &SshAuthMethod) -> Result<()> {
    match auth {
        SshAuthMethod::Password { password } => {
            debug!("Authenticating with password");
            session
                .userauth_password(username, password)
                .map_err(|e| MysqlSshTunnelError::AuthenticationFailed(e.to_string()))?;
        }
        SshAuthMethod::PrivateKey { path, passphrase } => {
            let path = expand_home_directory(path);
            debug!(path = %path.display(), "Authenticating with private key");
            if !path.exists() {
                return Err(MysqlSshTunnelError::PrivateKeyNotFound {
                    path: path.display().to_string(),
                }
                .into());
            }
            session
                .userauth_pubkey_file(username, None, &path, passphrase.as_deref())
                .map_err(|e| MysqlSshTunnelError::InvalidPrivateKey(e.to_string()))?;
        }
        SshAuthMethod::Agent => {
            debug!("Authenticating with SSH agent");
            authenticate_with_agent(session, username)?;
        }
    }

    if !session.authenticated() {
        return Err(MysqlSshTunnelError::AuthenticationFailed(
            "Authentication not confirmed".to_string(),
        )
        .into());
    }

    debug!("SSH authentication successful");
    Ok(())
}

/// Authenticate using SSH agent
fn authenticate_with_agent(session: &mut Session, username: &str) -> Result<()> {
    let mut agent = session
        .agent()
        .map_err(|e| MysqlSshTunnelError::AgentNotAvailable(e.to_string()))?;

    agent
        .connect()
        .map_err(|e| MysqlSshTunnelError::AgentNotAvailable(e.to_string()))?;

    agent.list_identities().map_err(|e| {
        MysqlSshTunnelError::AgentNotAvailable(format!("Failed to list identities: {}", e))
    })?;

    let identities = agent.identities()?;

    if identities.is_empty() {
        return Err(
            MysqlSshTunnelError::AgentNotAvailable("No identities in agent".to_string()).into(),
        );
    }

    for identity in identities {
        if agent.userauth(username, &identity).is_ok() && session.authenticated() {
            debug!("Authenticated with agent identity");
            return Ok(());
        }
    }

    Err(MysqlSshTunnelError::AuthenticationFailed("No agent identity worked".to_string()).into())
}

/// Connect to the SSH server, resolving DNS names and trying every resolved address
fn connect_ssh_server(host: &str, port: u16, timeout: Duration) -> std::io::Result<TcpStream> {
    let mut last_error = None;
    for address in (host, port).to_socket_addrs()? {
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("{} did not resolve to any address", host),
        )
    }))
}

/// Expand a leading `~` to the user's home directory, as the key path placeholder suggests
fn expand_home_directory(path: &Path) -> PathBuf {
    match (path.strip_prefix("~"), std::env::home_dir()) {
        (Ok(rest), Some(home)) => home.join(rest),
        _ => path.to_path_buf(),
    }
}

/// The most recent port-forward failure of a tunnel, shared with its forwarding threads.
///
/// A failed forward only shows up to the database client as its local socket closing, so
/// drivers append this to their connect error.
#[derive(Clone, Debug, Default)]
pub struct ForwardErrorRecord(Arc<Mutex<Option<String>>>);

impl ForwardErrorRecord {
    fn record(&self, message: String) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(message);
    }

    /// The most recent port-forward failure, if any
    pub fn last(&self) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Append the most recent port-forward failure to a connect error
    pub fn annotate(&self, error: ZqlzError) -> ZqlzError {
        let Some(forward_error) = self.last() else {
            return error;
        };
        let suffix = format!(" (SSH tunnel: {})", forward_error);
        match error {
            ZqlzError::Connection(message) => ZqlzError::Connection(message + &suffix),
            ZqlzError::Driver(message) => ZqlzError::Driver(message + &suffix),
            other => ZqlzError::Connection(format!("{}{}", other, suffix)),
        }
    }
}

/// A known_hosts line whose host names (plain, pattern or hashed) match the SSH server
#[derive(Debug)]
struct KnownHostEntry {
    key_type: String,
    /// The key as the file writes it, in base64
    key: String,
    source: PathBuf,
}

impl KnownHostEntry {
    fn holds(&self, key_type: &str, encoded_key: &str) -> bool {
        self.key_type == key_type
            && self.key.trim_end_matches('=') == encoded_key.trim_end_matches('=')
    }
}

/// The known_hosts lines that apply to one SSH server, by their marker
#[derive(Debug, Default)]
struct KnownHostEntries {
    trusted: Vec<KnownHostEntry>,
    /// Trusted lines naming only the bare host while the port is not 22: they accept a
    /// matching key, and are otherwise ignored.
    bare_trusted: Vec<KnownHostEntry>,
    revoked: Vec<KnownHostEntry>,
    cert_authorities: Vec<KnownHostEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KnownHostMarker {
    Trusted,
    Revoked,
    CertAuthority,
}

/// The app-owned known_hosts file. Keys trusted on first use go here, so the user's
/// `~/.ssh/known_hosts` is only ever read.
fn app_known_hosts_file() -> Option<PathBuf> {
    zqlz_core::paths::config_dir()
        .ok()
        .map(|directory| directory.join("known_hosts"))
}

fn known_hosts_files() -> Vec<PathBuf> {
    std::env::home_dir()
        .map(|home| home.join(".ssh").join("known_hosts"))
        .into_iter()
        .chain(app_known_hosts_file())
        .collect()
}

/// The host name as OpenSSH records it: bare on port 22, `[host]:port` otherwise
fn known_host_name(host: &str, port: u16) -> String {
    if port == 22 {
        host.to_string()
    } else {
        format!("[{}]:{}", host, port)
    }
}

/// Split a known_hosts line into its marker, host names, key type and base64 key
fn parse_known_hosts_line(line: &str) -> Option<(KnownHostMarker, &str, &str, &str)> {
    let mut fields = line.split_whitespace();
    let first = fields.next().filter(|field| !field.starts_with('#'))?;
    let (marker, hosts) = match first {
        "@revoked" => (KnownHostMarker::Revoked, fields.next()?),
        "@cert-authority" => (KnownHostMarker::CertAuthority, fields.next()?),
        unknown if unknown.starts_with('@') => return None,
        hosts => (KnownHostMarker::Trusted, hosts),
    };
    let key_type = fields.next()?;
    // Every SSH public key starts with the length of its type name, so anything else
    // (an SSH-1 line, say) is not a key this client could be shown.
    let key = fields.next().filter(|key| key.starts_with("AAAA"))?;
    Some((marker, hosts, key_type, key))
}

/// OpenSSH wildcard match: `*` is any run of characters, `?` exactly one
fn wildcard_match(pattern: &str, text: &str) -> bool {
    let (pattern, text) = (pattern.as_bytes(), text.as_bytes());
    let (mut pattern_index, mut text_index) = (0, 0);
    let mut last_star: Option<(usize, usize)> = None;
    while let Some(&character) = text.get(text_index) {
        match pattern.get(pattern_index) {
            Some(b'*') => {
                last_star = Some((pattern_index, text_index));
                pattern_index += 1;
            }
            Some(&expected) if expected == b'?' || expected == character => {
                pattern_index += 1;
                text_index += 1;
            }
            _ => {
                // Let the last `*` take one more character and try again from there.
                let Some((star_index, star_text_index)) = last_star else {
                    return false;
                };
                last_star = Some((star_index, star_text_index + 1));
                pattern_index = star_index + 1;
                text_index = star_text_index + 1;
            }
        }
    }
    pattern
        .get(pattern_index..)
        .is_some_and(|rest| rest.iter().all(|&character| character == b'*'))
}

/// How a plain known_hosts host list names the server
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HostNameMatch {
    None,
    /// By the name OpenSSH looks up: bare on port 22, `[host]:port` otherwise
    Exact,
    /// Only by the bare host name while the port is not 22
    BareOnly,
}

/// Whether a comma-separated pattern list (`!` negates) matches one name. A negated pattern
/// that matches rules the line out, as in OpenSSH.
fn name_matches(patterns: &str, name: &str) -> bool {
    let mut matched = false;
    for pattern in patterns.split(',') {
        let (negated, pattern) = match pattern.strip_prefix('!') {
            Some(pattern) => (true, pattern),
            None => (false, pattern),
        };
        if wildcard_match(&pattern.to_ascii_lowercase(), name) {
            if negated {
                return false;
            }
            matched = true;
        }
    }
    matched
}

fn host_patterns_match(patterns: &str, host: &str, port: u16) -> HostNameMatch {
    let host = host.to_ascii_lowercase();
    let exact_name = if port == 22 {
        host.clone()
    } else {
        format!("[{}]:{}", host, port)
    };
    if name_matches(patterns, &exact_name) {
        HostNameMatch::Exact
    } else if port != 22 && name_matches(patterns, &host) {
        HostNameMatch::BareOnly
    } else {
        HostNameMatch::None
    }
}

fn load_known_host_entries(
    session: &Session,
    files: &[PathBuf],
    host: &str,
    port: u16,
) -> KnownHostEntries {
    let mut entries = KnownHostEntries::default();
    for file in files {
        let contents = match std::fs::read(file) {
            Ok(contents) => contents,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                warn!(path = %file.display(), "Could not read known_hosts file: {}", e);
                continue;
            }
        };
        // A comment in another encoding must not hide every entry of its file.
        for line in String::from_utf8_lossy(&contents).lines() {
            let Some((marker, hosts, key_type, key)) = parse_known_hosts_line(line) else {
                continue;
            };
            // libssh2 resolves hashed names but knows neither markers nor patterns, and
            // skipping a line it cannot read would leave its host trusted on first use.
            let name_match = if hosts.starts_with('|') {
                hashed_host_match(session, hosts, key_type, key, host, port)
            } else {
                host_patterns_match(hosts, host, port)
            };
            if name_match == HostNameMatch::None {
                continue;
            }
            let entry = KnownHostEntry {
                key_type: key_type.to_string(),
                key: key.to_string(),
                source: file.clone(),
            };
            // OpenSSH looks a non-default port up as `[host]:port` only. A line for the bare
            // name can vouch for a key but never condemn one.
            if name_match == HostNameMatch::BareOnly {
                if marker == KnownHostMarker::Trusted {
                    entries.bare_trusted.push(entry);
                }
                continue;
            }
            match marker {
                KnownHostMarker::Trusted => entries.trusted.push(entry),
                KnownHostMarker::Revoked => entries.revoked.push(entry),
                KnownHostMarker::CertAuthority => entries.cert_authorities.push(entry),
            }
        }
    }
    entries
}

/// How a hashed (`|1|`) known_hosts name names the SSH server, which libssh2 works out
fn hashed_host_match(
    session: &Session,
    hashed_host: &str,
    key_type: &str,
    key: &str,
    host: &str,
    port: u16,
) -> HostNameMatch {
    let mut known_hosts = match session.known_hosts() {
        Ok(known_hosts) => known_hosts,
        Err(e) => {
            warn!("Could not create known_hosts store: {}", e);
            return HostNameMatch::None;
        }
    };
    let line = format!("{} {} {}", hashed_host, key_type, key);
    if let Err(e) = known_hosts.read_str(&line, KnownHostFileKind::OpenSSH) {
        debug!("Skipping unsupported known_hosts line: {}", e);
        return HostNameMatch::None;
    }
    // Any key works as a probe: a host match reports a match or a mismatch. OpenSSH hashes
    // the lower-case name. libssh2 tries `[host]:port` and then the bare name, and one line
    // holds one name, so the bare lookup alone tells which of the two the line is.
    let host = host.to_ascii_lowercase();
    let found = |result| matches!(result, CheckResult::Match | CheckResult::Mismatch);
    if found(known_hosts.check(&host, &[0])) {
        if port == 22 {
            HostNameMatch::Exact
        } else {
            HostNameMatch::BareOnly
        }
    } else if port != 22 && found(known_hosts.check_port(&host, port, &[0])) {
        HostNameMatch::Exact
    } else {
        HostNameMatch::None
    }
}

fn entries_of_type<'a>(entries: &'a [KnownHostEntry], key_type: &str) -> Vec<&'a KnownHostEntry> {
    entries
        .iter()
        .filter(|entry| entry.key_type == key_type)
        .collect()
}

/// libssh2 host key method names for the recorded key types, in recorded order
fn host_key_method_preferences(entries: &[KnownHostEntry]) -> String {
    let mut methods: Vec<&str> = Vec::new();
    for entry in entries {
        // A recorded RSA key is negotiated with the SHA-2 signature methods too, since
        // modern servers refuse the SHA-1 `ssh-rsa` one.
        let entry_methods: &[&str] = match entry.key_type.as_str() {
            "ssh-rsa" => &["rsa-sha2-512", "rsa-sha2-256", "ssh-rsa"],
            other => &[other],
        };
        for method in entry_methods {
            if !methods.contains(method) {
                methods.push(method);
            }
        }
    }
    methods.join(",")
}

/// Offer only the recorded key types, so the server cannot pick a type that has no entry
fn restrict_host_key_types(session: &Session, entries: &[KnownHostEntry]) {
    if entries.is_empty() {
        return;
    }
    let preferences = host_key_method_preferences(entries);
    if let Err(e) = session.method_pref(MethodType::HostKey, &preferences) {
        // verify_host_key still rejects a key whose type has no entry.
        warn!(
            "Could not restrict SSH host key types to {}: {}",
            preferences, e
        );
    }
}

fn host_key_type_name(key_type: HostKeyType) -> Option<&'static str> {
    match key_type {
        HostKeyType::Rsa => Some("ssh-rsa"),
        HostKeyType::Dss => Some("ssh-dss"),
        HostKeyType::Ecdsa256 => Some("ecdsa-sha2-nistp256"),
        HostKeyType::Ecdsa384 => Some("ecdsa-sha2-nistp384"),
        HostKeyType::Ecdsa521 => Some("ecdsa-sha2-nistp521"),
        HostKeyType::Ed25519 => Some("ssh-ed25519"),
        HostKeyType::Unknown => None,
    }
}

fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let byte_at = |index: usize| u32::from(chunk.get(index).copied().unwrap_or(0));
        let group = (byte_at(0) << 16) | (byte_at(1) << 8) | byte_at(2);
        for position in 0..4 {
            if position <= chunk.len() {
                let sextet = (group >> (18 - 6 * position)) & 0x3f;
                encoded.push(char::from(ALPHABET[sextet as usize]));
            } else {
                encoded.push('=');
            }
        }
    }
    encoded
}

/// OpenSSH-style fingerprint of a SHA-256 host key digest
fn sha256_fingerprint(digest: &[u8]) -> String {
    format!("SHA256:{}", base64_encode(digest).trim_end_matches('='))
}

fn known_host_line(name: &str, key_type: &str, key: &[u8]) -> String {
    format!("{} {} {}\n", name, key_type, base64_encode(key))
}

fn append_known_host(path: &Path, line: &str) -> std::io::Result<()> {
    zqlz_core::paths::ensure_parent_directory(path)?;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(line.as_bytes())
}

/// What known_hosts says about a host key that was not rejected
#[derive(Debug, PartialEq, Eq)]
enum HostKeyTrust {
    Known,
    FirstUse,
}

fn entry_sources(entries: &[&KnownHostEntry]) -> String {
    let sources: std::collections::BTreeSet<String> = entries
        .iter()
        .map(|entry| entry.source.display().to_string())
        .collect();
    sources.into_iter().collect::<Vec<_>>().join(", ")
}

/// Judge the host key the server presented against its known_hosts entries
fn check_host_key(
    name: &str,
    key_type: &str,
    key: &[u8],
    fingerprint: &str,
    entries: &KnownHostEntries,
) -> std::result::Result<HostKeyTrust, MysqlSshTunnelError> {
    let encoded_key = base64_encode(key);

    if let Some(revoked) = entries
        .revoked
        .iter()
        .find(|entry| entry.holds(key_type, &encoded_key))
    {
        return Err(MysqlSshTunnelError::HostKeyVerificationFailed(format!(
            "{} presented a {} host key ({}) that is marked @revoked in {}",
            name,
            key_type,
            fingerprint,
            revoked.source.display()
        )));
    }

    if entries
        .bare_trusted
        .iter()
        .any(|entry| entry.holds(key_type, &encoded_key))
    {
        return Ok(HostKeyTrust::Known);
    }

    if entries.trusted.is_empty() {
        if entries.cert_authorities.is_empty() {
            return Ok(HostKeyTrust::FirstUse);
        }
        // libssh2 does not negotiate host certificates, so the server presents a plain key
        // that a certificate authority line cannot vouch for.
        let cert_authorities: Vec<&KnownHostEntry> = entries.cert_authorities.iter().collect();
        return Err(MysqlSshTunnelError::HostKeyVerificationFailed(format!(
            "{} is only listed under @cert-authority in {}, and SSH host certificates are \
             not supported. Add the host's own {} key ({}) to known_hosts",
            name,
            entry_sources(&cert_authorities),
            key_type,
            fingerprint
        )));
    }

    let same_type = entries_of_type(&entries.trusted, key_type);
    if same_type.is_empty() {
        let recorded_types: Vec<&str> = entries
            .trusted
            .iter()
            .map(|entry| entry.key_type.as_str())
            .collect();
        return Err(MysqlSshTunnelError::HostKeyVerificationFailed(format!(
            "{} presented a {} key ({}), but known_hosts only records {} keys for it",
            name,
            key_type,
            fingerprint,
            recorded_types.join(", ")
        )));
    }

    if same_type
        .iter()
        .any(|entry| entry.holds(key_type, &encoded_key))
    {
        return Ok(HostKeyTrust::Known);
    }

    Err(MysqlSshTunnelError::HostKeyVerificationFailed(format!(
        "the {} host key for {} has changed (server presented {}). Someone could be \
         intercepting the connection; if the key was replaced on purpose, remove the old \
         entry for {} from {}",
        key_type,
        name,
        fingerprint,
        name,
        entry_sources(&same_type)
    )))
}

/// Check the server's host key against known_hosts, trusting and recording it on first use
fn verify_host_key(
    session: &Session,
    host: &str,
    port: u16,
    entries: &KnownHostEntries,
) -> Result<()> {
    let name = known_host_name(host, port);
    let (key, key_kind) = session.host_key().ok_or_else(|| {
        MysqlSshTunnelError::HostKeyVerificationFailed(format!(
            "{} did not present a host key",
            name
        ))
    })?;
    let key_type = host_key_type_name(key_kind).ok_or_else(|| {
        MysqlSshTunnelError::HostKeyVerificationFailed(format!(
            "{} presented a host key of an unsupported type",
            name
        ))
    })?;
    let fingerprint = session
        .host_key_hash(HashType::Sha256)
        .map(sha256_fingerprint)
        .unwrap_or_else(|| "unknown fingerprint".to_string());

    if check_host_key(&name, key_type, key, &fingerprint, entries)? == HostKeyTrust::Known {
        return Ok(());
    }

    info!(host = %name, key_type, fingerprint = %fingerprint, "Trusting SSH host key on first use");
    match app_known_hosts_file() {
        Some(path) => {
            if let Err(e) = append_known_host(&path, &known_host_line(&name, key_type, key)) {
                warn!(path = %path.display(), "Could not record SSH host key for {}: {}", name, e);
            }
        }
        None => warn!(
            "No ZQLZ config directory; SSH host key for {} was not recorded",
            name
        ),
    }
    Ok(())
}

const LIBSSH2_ERROR_EAGAIN: i32 = -37;

fn is_would_block(error: &ssh2::Error) -> bool {
    error.code() == ErrorCode::Session(LIBSSH2_ERROR_EAGAIN)
}

/// Repeat a libssh2 call while it reports EAGAIN, giving up once `deadline` passes
fn retry_while_blocked<T>(
    deadline: Instant,
    mut operation: impl FnMut() -> std::result::Result<T, ssh2::Error>,
) -> std::result::Result<T, ssh2::Error> {
    loop {
        match operation() {
            Err(error) if is_would_block(&error) && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(1));
            }
            result => return result,
        }
    }
}

/// Whether libssh2 holds a packet that the socket did not take in full.
///
/// A session holds one such packet, and until the call that queued it is repeated every
/// other send on the session reports EAGAIN.
fn has_unsent_packet(session: &Session) -> bool {
    matches!(
        session.block_directions(),
        BlockDirections::Outbound | BlockDirections::Both
    )
}

fn is_not_ready(error: &std::io::Error) -> bool {
    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted)
}

/// Let libssh2 read the session's socket without sending anything
fn read_socket(channel: &mut ssh2::Channel) {
    // wait_eof reads until the remote's EOF has arrived, and wait_close from then on.
    let result = channel.wait_eof().and_then(|()| channel.wait_close());
    if let Err(e) = result
        && !is_would_block(&e)
    {
        debug!("Error reading the SSH session: {}", e);
    }
}

const FORWARD_BUFFER_SIZE: usize = 16 * 1024;

/// How long a closing tunnel waits for the server to confirm its channels are closed
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

/// Bytes read from one end of a forwarded connection that the other end has not taken yet
struct PendingBytes {
    buffer: Vec<u8>,
    start: usize,
    end: usize,
}

impl PendingBytes {
    fn new() -> Self {
        Self {
            buffer: vec![0; FORWARD_BUFFER_SIZE],
            start: 0,
            end: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.start >= self.end
    }

    fn bytes(&self) -> &[u8] {
        self.buffer.get(self.start..self.end).unwrap_or_default()
    }

    /// Replace the contents, which must all have been taken, with what `read` delivers
    fn fill(
        &mut self,
        read: impl FnOnce(&mut [u8]) -> std::io::Result<usize>,
    ) -> std::io::Result<usize> {
        let count = read(&mut self.buffer)?.min(self.buffer.len());
        self.start = 0;
        self.end = count;
        Ok(count)
    }

    fn take(&mut self, count: usize) {
        self.start = self.start.saturating_add(count).min(self.end);
    }

    fn clear(&mut self) {
        self.start = 0;
        self.end = 0;
    }
}

/// A local client socket paired with the SSH channel that carries it
struct Connection {
    local: TcpStream,
    channel: ssh2::Channel,
    to_remote: PendingBytes,
    to_local: PendingBytes,
    /// When `to_remote` last moved, for the write timeout
    remote_progress: Instant,
    remote_eof: bool,
    /// Done forwarding. The channel is closed once none of its calls can be unfinished.
    finished: bool,
}

impl Connection {
    fn new(local: TcpStream, channel: ssh2::Channel) -> Self {
        Self {
            local,
            channel,
            to_remote: PendingBytes::new(),
            to_local: PendingBytes::new(),
            remote_progress: Instant::now(),
            remote_eof: false,
            finished: false,
        }
    }

    /// Move what can move without waiting, both ways. Returns whether anything did.
    fn forward(
        &mut self,
        timeout: Duration,
        last_channel_write: &mut Instant,
    ) -> std::io::Result<bool> {
        let mut moved = false;

        if !self.finished && self.to_remote.is_empty() {
            let local = &mut self.local;
            match self.to_remote.fill(|buffer| local.read(buffer)) {
                Ok(0) => self.finished = true,
                Ok(_) => {
                    self.remote_progress = Instant::now();
                    moved = true;
                }
                Err(e) if is_not_ready(&e) => {}
                Err(e) => return Err(e),
            }
        }

        // libssh2 keeps a write it could not finish and completes it when the write is
        // repeated, so `to_remote` only moves on once the write returns. A full window is
        // waited out here instead of inside libssh2, which would clear the flag
        // `has_unsent_packet` reads.
        if !self.to_remote.is_empty() && self.channel.write_window().remaining > 0 {
            match self.channel.write(self.to_remote.bytes()) {
                Ok(written) => {
                    self.to_remote.take(written);
                    if self.finished {
                        self.to_remote.clear();
                    }
                    self.remote_progress = Instant::now();
                    *last_channel_write = self.remote_progress;
                    moved = true;
                }
                Err(e) if is_not_ready(&e) => {}
                Err(e) => {
                    self.to_remote.clear();
                    return Err(e);
                }
            }
        }
        if !self.finished && !self.to_remote.is_empty() && self.remote_progress.elapsed() >= timeout
        {
            return Err(std::io::Error::new(
                ErrorKind::TimedOut,
                "Timed out writing to the SSH tunnel channel",
            ));
        }

        if !self.remote_eof && self.to_local.is_empty() {
            let channel = &mut self.channel;
            match self.to_local.fill(|buffer| channel.read(buffer)) {
                // ssh2 answers a read at EOF itself, without calling libssh2. A window
                // adjustment that an earlier read left unsent is therefore finished here,
                // or nothing else could be sent on the session again.
                Ok(0) if self.channel.eof() => match self.channel.adjust_receive_window(0, false) {
                    Ok(_) => self.remote_eof = true,
                    Err(e) if is_would_block(&e) => {}
                    Err(e) => return Err(e.into()),
                },
                Ok(0) => {}
                Ok(_) => moved = true,
                Err(e) if is_not_ready(&e) => {}
                Err(e) => return Err(e),
            }
        }
        if self.finished {
            self.to_local.clear();
        } else if !self.to_local.is_empty() {
            match self.local.write(self.to_local.bytes()) {
                Ok(written) => {
                    self.to_local.take(written);
                    moved |= written > 0;
                }
                Err(e) if is_not_ready(&e) => {}
                Err(e) => return Err(e),
            }
        }
        if self.remote_eof && self.to_local.is_empty() {
            self.finished = true;
        }

        Ok(moved)
    }
}

/// Everything one tunnel forwards, owned by the tunnel's single I/O thread.
///
/// libssh2 holds at most one packet the socket did not take in full, and until the call
/// that queued it is repeated every other send on the session reports EAGAIN. Calls from
/// several threads could therefore stall each other for good. Here one thread makes every
/// libssh2 call and repeats each unfinished one on every pass, so whichever call queued the
/// packet gets to finish it and the rest carry on after it. Each call has one call site:
/// libssh2 recognises its queued packet by the address of the buffer it was built in, and
/// builds EOF and keepalive packets on its stack.
struct Forwarder {
    session: Session,
    listener: TcpListener,
    remote_host: String,
    remote_port: u16,
    timeout: Duration,
    keepalive_seconds: u32,
    forward_errors: ForwardErrorRecord,
    /// Accepted clients waiting for a channel, each with the deadline for getting one
    waiting: VecDeque<(TcpStream, Instant)>,
    /// libssh2 opens one channel at a time; whether such an open is under way
    opening: bool,
    connections: Vec<Connection>,
    /// Channels being closed, each with the deadline for the remote to confirm
    closing: Vec<(ssh2::Channel, Instant)>,
    /// Idle session channel that lets the forwarder read the socket when no other exists
    probe: Option<ssh2::Channel>,
    /// Once shutting down, when the channels still waiting for the remote's close are
    /// dropped regardless
    shutdown_by: Option<Instant>,
    accept_after: Instant,
    next_keepalive: Instant,
    last_channel_write: Instant,
    keepalive_unsent: bool,
    unsent_since: Option<Instant>,
}

impl Forwarder {
    fn new(
        session: Session,
        listener: TcpListener,
        remote_host: String,
        remote_port: u16,
        config: &SshTunnelConfig,
        forward_errors: ForwardErrorRecord,
        probe: Option<ssh2::Channel>,
    ) -> Self {
        let now = Instant::now();
        Self {
            session,
            listener,
            remote_host,
            remote_port,
            timeout: Duration::from_secs(u64::from(config.timeout_seconds)),
            keepalive_seconds: config.keepalive_seconds,
            forward_errors,
            waiting: VecDeque::new(),
            opening: false,
            connections: Vec::new(),
            closing: Vec::new(),
            probe,
            shutdown_by: None,
            accept_after: now,
            next_keepalive: now,
            last_channel_write: now,
            keepalive_unsent: false,
            unsent_since: None,
        }
    }

    /// Forward until the tunnel is dropped or the session can no longer send
    fn run(mut self, is_running: &AtomicBool) {
        let mut shutdown_deadline = None;
        let mut last_moved = Instant::now();
        let deadline = loop {
            if shutdown_deadline.is_none() && !is_running.load(Ordering::SeqCst) {
                // The remote answers a close at network speed. Past this, a channel it never
                // answers is abandoned, and libssh2 leaks it, so a dead network cannot hold
                // up the drop.
                let deadline = Instant::now() + self.timeout.min(SHUTDOWN_GRACE);
                shutdown_deadline = Some(deadline);
                self.shutdown_by = Some(deadline);
                self.closing
                    .extend(self.probe.take().map(|channel| (channel, deadline)));
                self.waiting.clear();
                for connection in &mut self.connections {
                    connection.finished = true;
                }
            }

            let moved = self.pass(shutdown_deadline.is_some());

            if self
                .unsent_since
                .is_some_and(|since| since.elapsed() >= self.timeout)
            {
                // Nothing can be sent any more, not even a disconnect.
                self.record_failure(format!(
                    "SSH session stalled: the server accepted no data for {} seconds",
                    self.timeout.as_secs()
                ));
                is_running.store(false, Ordering::SeqCst);
                return;
            }
            if let Some(deadline) = shutdown_deadline
                && (Instant::now() >= deadline
                    || (self.connections.is_empty()
                        && self.closing.is_empty()
                        && self.unsent_since.is_none()))
            {
                break deadline;
            }

            if moved {
                last_moved = Instant::now();
                continue;
            }
            let unused = self.connections.is_empty()
                && self.closing.is_empty()
                && self.waiting.is_empty()
                && !self.opening
                && self.unsent_since.is_none();
            // ponytail: the sockets are polled on a timer, so the first bytes after a quiet
            // spell wait up to 5 ms; wait on the sockets themselves if that ever matters.
            let pause = if unused {
                10
            } else if last_moved.elapsed() < Duration::from_millis(250) {
                1
            } else {
                5
            };
            thread::sleep(Duration::from_millis(pause));
        };

        if let Err(e) = retry_while_blocked(deadline, || {
            self.session.disconnect(None, "Tunnel closed", None)
        }) {
            warn!("Error disconnecting SSH session: {}", e);
        }
        debug!("Port forwarding thread exiting");
    }

    /// Give every unfinished libssh2 call one more turn. Returns whether anything moved.
    fn pass(&mut self, shutting_down: bool) -> bool {
        if has_unsent_packet(&self.session) {
            self.unsent_since.get_or_insert_with(Instant::now);
            // The unsent packet can be a reply libssh2 owes the server, to its keepalive
            // request for one. Only reading the socket resumes that, and a channel read or
            // write that is itself waiting to send never gets as far as reading.
            let closing = self.closing.iter_mut().map(|(channel, _)| channel);
            for channel in self
                .connections
                .iter_mut()
                .map(|connection| &mut connection.channel)
                .chain(closing)
                .chain(self.probe.as_mut())
            {
                read_socket(channel);
            }
        } else {
            self.unsent_since = None;
        }

        let mut moved = false;
        if !shutting_down {
            moved |= self.accept_clients();
        }
        moved |= self.open_channel();
        if !shutting_down || self.keepalive_unsent {
            self.keepalive();
        }

        let mut failures = Vec::new();
        for connection in &mut self.connections {
            match connection.forward(self.timeout, &mut self.last_channel_write) {
                Ok(progress) => moved |= progress,
                Err(_) if connection.finished => {}
                Err(e) => {
                    connection.finished = true;
                    failures.push(e.to_string());
                }
            }
        }
        // Recorded before the client's socket closes below, so a client reacting to the
        // close already finds the reason.
        for failure in failures {
            self.record_failure(failure);
        }

        // A finished connection's read or write can be the call that still has to be
        // repeated, so its channel is only closed once the session has nothing unsent.
        if !has_unsent_packet(&self.session) {
            let deadline = Instant::now() + self.timeout;
            for connection in self
                .connections
                .extract_if(.., |connection| connection.finished)
            {
                self.closing.push((connection.channel, deadline));
                moved = true;
            }
        }

        let session = &self.session;
        let shutdown_by = self.shutdown_by;
        self.closing
            .retain_mut(|(channel, deadline)| match channel.close() {
                // libssh2 reports EAGAIN both while its EOF and CLOSE packets are unsent
                // and while it waits for the remote's close. Only that wait may be given
                // up: dropping the channel earlier makes libssh2 queue a close of its own
                // that nothing would repeat. A channel is also only freed for good once the
                // remote's close has arrived, so dropping before that leaks it and, with
                // it, the session.
                Err(e) if is_would_block(&e) => {
                    let give_up = shutdown_by.map_or(*deadline, |by| by.min(*deadline));
                    has_unsent_packet(session) || Instant::now() < give_up
                }
                Ok(()) => false,
                Err(e) => {
                    debug!("Error closing tunnel channel: {}", e);
                    false
                }
            });

        moved
    }

    fn record_failure(&self, message: String) {
        warn!(
            "SSH tunnel connection to {}:{} failed: {}",
            self.remote_host, self.remote_port, message
        );
        self.forward_errors.record(message);
    }

    fn accept_clients(&mut self) -> bool {
        let now = Instant::now();
        if now < self.accept_after {
            return false;
        }
        let mut accepted = false;
        loop {
            match self.listener.accept() {
                Ok((local, _)) => match local.set_nonblocking(true) {
                    Ok(()) => {
                        self.waiting.push_back((local, now + self.timeout));
                        accepted = true;
                    }
                    Err(e) => warn!("Could not prepare tunnel connection: {}", e),
                },
                Err(e) if is_not_ready(&e) => return accepted,
                // Accept errors (a client aborting before accept, fd exhaustion) are transient;
                // the listener stays usable, so keep serving instead of killing the tunnel.
                Err(e) => {
                    warn!("Error accepting tunnel connection: {}", e);
                    self.accept_after = now + Duration::from_millis(100);
                    return accepted;
                }
            }
        }
    }

    /// Advance the channel open and hand its channel to the client that waited longest
    fn open_channel(&mut self) -> bool {
        let now = Instant::now();
        while let Some((_, deadline)) = self.waiting.front()
            && *deadline <= now
        {
            let _client = self.waiting.pop_front();
            self.record_failure(
                MysqlSshTunnelError::PortForwardingFailed(format!(
                    "timed out opening a channel to {}:{}",
                    self.remote_host, self.remote_port
                ))
                .to_string(),
            );
        }
        if !self.opening && self.waiting.is_empty() {
            return false;
        }

        match self
            .session
            .channel_direct_tcpip(&self.remote_host, self.remote_port, None)
        {
            Ok(channel) => {
                self.opening = false;
                match self.waiting.pop_front() {
                    Some((local, _)) => self.connections.push(Connection::new(local, channel)),
                    // Its client gave up waiting; the channel still has to be closed.
                    None => self.closing.push((channel, now + self.timeout)),
                }
                true
            }
            Err(e) if is_would_block(&e) => {
                self.opening = true;
                false
            }
            Err(e) => {
                self.opening = false;
                if let Some(_client) = self.waiting.pop_front() {
                    self.record_failure(
                        MysqlSshTunnelError::PortForwardingFailed(e.to_string()).to_string(),
                    );
                }
                true
            }
        }
    }

    /// Send an SSH keepalive when one is due.
    ///
    /// libssh2 only sends keepalives from inside blocking waits, which this thread never
    /// enters.
    fn keepalive(&mut self) {
        if self.keepalive_seconds == 0 {
            return;
        }
        let now = Instant::now();
        if !self.keepalive_unsent {
            if now < self.next_keepalive {
                return;
            }
            // Writes keep the connection alive anyway, and a keepalive sent into a busy
            // socket is the one most likely to end up unsent.
            if self.last_channel_write.elapsed() < Duration::from_secs(5)
                || has_unsent_packet(&self.session)
            {
                self.next_keepalive = now + Duration::from_secs(1);
                return;
            }
        }

        self.next_keepalive = now
            + match self.session.keepalive_send() {
                Ok(seconds_to_next) => Duration::from_secs(u64::from(seconds_to_next.max(1))),
                Err(e) => {
                    warn!("SSH keepalive failed: {}", e);
                    Duration::from_secs(1)
                }
            };

        // libssh2 reports success for a keepalive it only queued, and repeats the send no
        // sooner than a keepalive interval later. Nothing else can be sent until it is
        // out, so the interval drops to libssh2's minimum for as long as that takes.
        let unsent = has_unsent_packet(&self.session);
        if unsent != self.keepalive_unsent {
            self.keepalive_unsent = unsent;
            let interval = if unsent { 2 } else { self.keepalive_seconds };
            self.session.set_keepalive(true, interval);
        }
    }
}

#[cfg(test)]
mod tests;
