//! Tests for the shared SSH tunnel, merged from the PostgreSQL, MySQL and Redis drivers

use super::*;
use std::path::PathBuf;
use zqlz_core::security::{SshAuthMethod, SshTunnelConfig};

#[test]
fn test_ssh_tunnel_creation_fails_invalid_host() {
    let config = SshTunnelConfig::with_password("invalid.nonexistent.host.xyz", "user", "password")
        .timeout(1);

    let result = SshTunnel::new(&config, "localhost", 5432);

    assert!(result.is_err());
    let err = result.unwrap_err();
    let err_string = err.to_string();
    // The error should indicate connection failure
    assert!(
        err_string.contains("connect")
            || err_string.contains("Failed")
            || err_string.contains("resolve")
            || err_string.contains("DNS")
            || err_string.contains("address")
            || err_string.contains("invalid"),
        "Unexpected error message: {}",
        err_string
    );
}

#[test]
fn test_ssh_tunnel_creation_fails_empty_host() {
    let config = SshTunnelConfig {
        host: String::new(),
        port: 22,
        username: "user".to_string(),
        auth: SshAuthMethod::password("password"),
        timeout_seconds: 30,
        keepalive_seconds: 0,
    };

    let result = SshTunnel::new(&config, "localhost", 5432);

    assert!(result.is_err());
    let err_string = result.unwrap_err().to_string();
    // The error should be about invalid SSH configuration (empty host)
    assert!(
        err_string.contains("SSH") || err_string.contains("host") || err_string.contains("empty"),
        "Unexpected error message: {}",
        err_string
    );
}

#[test]
fn test_ssh_tunnel_creation_fails_invalid_port() {
    let config = SshTunnelConfig {
        host: "example.com".to_string(),
        port: 0,
        username: "user".to_string(),
        auth: SshAuthMethod::password("password"),
        timeout_seconds: 30,
        keepalive_seconds: 0,
    };

    let result = SshTunnel::new(&config, "localhost", 5432);

    assert!(result.is_err());
    let err_string = result.unwrap_err().to_string();
    // The error should be about invalid port
    assert!(
        err_string.contains("port") || err_string.contains("SSH") || err_string.contains("0"),
        "Unexpected error message: {}",
        err_string
    );
}

#[test]
fn test_connect_ssh_server_resolves_hostnames() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("Should bind a local port");
    let port = listener
        .local_addr()
        .expect("Should read local address")
        .port();

    connect_ssh_server("localhost", port, Duration::from_secs(1))
        .expect("A DNS name should resolve instead of failing socket address parsing");
}

#[test]
fn test_expand_home_directory() {
    let home = std::env::home_dir().expect("Test environment should have a home directory");

    assert_eq!(
        expand_home_directory(Path::new("~/.ssh/id_rsa")),
        home.join(".ssh/id_rsa")
    );
    assert_eq!(
        expand_home_directory(Path::new("/etc/ssh/key")),
        PathBuf::from("/etc/ssh/key")
    );
    assert_eq!(
        expand_home_directory(Path::new("~other/key")),
        PathBuf::from("~other/key")
    );
}

#[test]
fn test_authenticate_fails_with_nonexistent_private_key() {
    let mut session = Session::new().expect("Should create session");

    let auth = SshAuthMethod::PrivateKey {
        path: PathBuf::from("/nonexistent/path/to/key"),
        passphrase: None,
    };

    let result = authenticate(&mut session, "user", &auth);

    assert!(result.is_err());
    let err_string = result.unwrap_err().to_string().to_lowercase();
    assert!(
        err_string.contains("not found") || err_string.contains("key"),
        "Unexpected error message: {}",
        err_string
    );
}

#[test]
fn test_ssh_tunnel_error_display() {
    let err = SshTunnelError::ConnectionFailed {
        host: "example.com".to_string(),
        port: 22,
        source: std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused"),
    };
    assert!(err.to_string().contains("example.com"));
    assert!(err.to_string().contains("22"));

    let err = SshTunnelError::HandshakeFailed("test error".to_string());
    assert!(err.to_string().to_lowercase().contains("handshake"));

    let err = SshTunnelError::AuthenticationFailed("bad password".to_string());
    assert!(err.to_string().to_lowercase().contains("authentication"));

    let err = SshTunnelError::PortForwardingFailed("forward error".to_string());
    assert!(err.to_string().to_lowercase().contains("forwarding"));

    let err = SshTunnelError::AgentNotAvailable("no agent".to_string());
    assert!(err.to_string().to_lowercase().contains("agent"));

    let err = SshTunnelError::PrivateKeyNotFound {
        path: "/some/path".to_string(),
    };
    assert!(err.to_string().contains("/some/path"));

    let err = SshTunnelError::InvalidPrivateKey("bad key".to_string());
    assert!(err.to_string().contains("Invalid") || err.to_string().to_lowercase().contains("key"));

    let err = SshTunnelError::TunnelClosed;
    assert!(err.to_string().to_lowercase().contains("closed"));
}

#[test]
fn test_local_connection_string_format() {
    let local_port = 12345;
    let expected = format!("host=127.0.0.1 port={}", local_port);

    assert_eq!(expected, "host=127.0.0.1 port=12345");
}

#[test]
fn test_ssh_tunnel_config_validation_in_new() {
    let config = SshTunnelConfig::with_password("host.example.com", "", "password");
    let result = SshTunnel::new(&config, "localhost", 5432);

    assert!(result.is_err());
    let err_string = result.unwrap_err().to_string();
    // The error should be about invalid SSH configuration (empty username)
    assert!(
        err_string.contains("username")
            || err_string.contains("SSH")
            || err_string.contains("empty"),
        "Unexpected error message: {}",
        err_string
    );
}

#[test]
fn test_ssh_auth_method_variants() {
    let password_auth = SshAuthMethod::password("secret");
    match password_auth {
        SshAuthMethod::Password { password } => assert_eq!(password, "secret"),
        _ => panic!("Expected Password variant"),
    }

    let key_auth = SshAuthMethod::private_key("/path/to/key");
    match key_auth {
        SshAuthMethod::PrivateKey { path, passphrase } => {
            assert_eq!(path, PathBuf::from("/path/to/key"));
            assert!(passphrase.is_none());
        }
        _ => panic!("Expected PrivateKey variant"),
    }

    let key_auth_with_pass = SshAuthMethod::private_key_with_passphrase("/path/to/key", "phrase");
    match key_auth_with_pass {
        SshAuthMethod::PrivateKey { path, passphrase } => {
            assert_eq!(path, PathBuf::from("/path/to/key"));
            assert_eq!(passphrase, Some("phrase".to_string()));
        }
        _ => panic!("Expected PrivateKey variant"),
    }

    let agent_auth = SshAuthMethod::agent();
    assert!(matches!(agent_auth, SshAuthMethod::Agent));
}

#[test]
fn test_ssh_tunnel_config_builder_pattern() {
    let config = SshTunnelConfig::with_password("bastion.example.com", "admin", "secret123")
        .port(2222)
        .timeout(60)
        .keepalive(30);

    assert_eq!(config.host, "bastion.example.com");
    assert_eq!(config.port, 2222);
    assert_eq!(config.username, "admin");
    assert_eq!(config.timeout_seconds, 60);
    assert_eq!(config.keepalive_seconds, 30);
}

#[test]
fn test_ssh_tunnel_debug_impl() {
    let tunnel = SshTunnel {
        local_port: 12345,
        remote_host: "db.example.com".to_string(),
        remote_port: 5432,
        is_running: Arc::new(AtomicBool::new(true)),
        forward_thread: None,
        forward_errors: ForwardErrorRecord::default(),
    };

    assert_eq!(
        format!("{:?}", tunnel),
        "SshTunnel { local_port: 12345, remote_host: \"db.example.com\", remote_port: 5432, is_running: true, .. }"
    );
}

#[test]
fn test_mysql_ssh_tunnel_error_display() {
    let err = SshTunnelError::ConnectionFailed {
        host: "bastion.example.com".to_string(),
        port: 22,
        source: std::io::Error::new(std::io::ErrorKind::TimedOut, "connection timed out"),
    };
    assert!(err.to_string().contains("bastion.example.com"));
    assert!(err.to_string().contains("22"));

    let err = SshTunnelError::HandshakeFailed("protocol error".to_string());
    assert!(err.to_string().contains("handshake failed"));

    let err = SshTunnelError::AuthenticationFailed("bad password".to_string());
    assert!(err.to_string().contains("authentication failed"));

    let err = SshTunnelError::PortForwardingFailed("channel error".to_string());
    assert!(err.to_string().contains("port forwarding"));

    let err = SshTunnelError::AgentNotAvailable("no agent".to_string());
    assert!(err.to_string().contains("agent"));

    let err = SshTunnelError::PrivateKeyNotFound {
        path: "/path/to/key".to_string(),
    };
    assert!(err.to_string().contains("/path/to/key"));

    let err = SshTunnelError::InvalidPrivateKey("bad format".to_string());
    assert!(err.to_string().contains("Invalid private key"));

    let err = SshTunnelError::TunnelClosed;
    assert!(err.to_string().contains("closed"));
}

#[test]
fn test_ssh_config_validation_required_for_tunnel() {
    // Create an invalid config (empty host)
    let config = SshTunnelConfig::with_password("", "user", "password");

    // new() should fail validation
    let result = SshTunnel::new(&config, "mysql.internal", 3306);
    assert!(result.is_err());
}

#[test]
fn test_ssh_tunnel_new_fails_with_invalid_host() {
    let config =
        SshTunnelConfig::with_password("nonexistent.invalid.host.test", "user", "password");

    let result = SshTunnel::new(&config, "mysql.internal", 3306);
    assert!(result.is_err());

    let err = result.unwrap_err();
    let err_str = err.to_string().to_lowercase();
    // Should be a connection error or address parsing error
    assert!(
        err_str.contains("connect")
            || err_str.contains("connection")
            || err_str.contains("dns")
            || err_str.contains("resolution")
            || err_str.contains("failed")
            || err_str.contains("address")
            || err_str.contains("invalid"),
        "Expected connection error but got: {}",
        err
    );
}

#[test]
fn test_authenticate_fails_with_nonexistent_key_file() {
    let mut session = Session::new().unwrap();

    let auth = SshAuthMethod::PrivateKey {
        path: PathBuf::from("/nonexistent/path/to/key"),
        passphrase: None,
    };

    let result = authenticate(&mut session, "user", &auth);
    assert!(result.is_err());

    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("not found") || err.to_string().contains("Private key"),
        "Error should mention missing key file: {}",
        err
    );
}

#[test]
fn test_mysql_url_generation() {
    // We can't create a real tunnel without SSH server, but we can test
    // the URL generation logic by simulating the fields
    struct MockTunnel {
        local_port: u16,
    }

    impl MockTunnel {
        fn mysql_url(&self, user: &str, password: &str, database: &str) -> String {
            format!(
                "mysql://{}:{}@127.0.0.1:{}/{}",
                user, password, self.local_port, database
            )
        }

        fn mysql_url_template(&self, database: &str) -> String {
            format!("mysql://127.0.0.1:{}/{}", self.local_port, database)
        }
    }

    let mock = MockTunnel { local_port: 12345 };

    assert_eq!(
        mock.mysql_url("root", "secret", "mydb"),
        "mysql://root:secret@127.0.0.1:12345/mydb"
    );

    assert_eq!(
        mock.mysql_url_template("mydb"),
        "mysql://127.0.0.1:12345/mydb"
    );
}

#[test]
fn test_mysql_url_with_special_characters() {
    struct MockTunnel {
        local_port: u16,
    }

    impl MockTunnel {
        fn mysql_url(&self, user: &str, password: &str, database: &str) -> String {
            format!(
                "mysql://{}:{}@127.0.0.1:{}/{}",
                user, password, self.local_port, database
            )
        }
    }

    let mock = MockTunnel { local_port: 54321 };

    // Note: In production, passwords with special chars should be URL-encoded
    // This test documents current behavior
    let url = mock.mysql_url("admin", "p@ss!word", "test_db");
    assert!(url.contains("127.0.0.1:54321"));
    assert!(url.contains("admin"));
    assert!(url.contains("test_db"));
}

#[test]
fn test_ssh_tunnel_debug_format() {
    // We can test Debug formatting of the error types
    let err = SshTunnelError::TunnelClosed;
    let debug_str = format!("{:?}", err);
    assert!(debug_str.contains("TunnelClosed"));
}

#[test]
fn test_ssh_auth_method_password() {
    let auth = SshAuthMethod::Password {
        password: "test123".to_string(),
    };

    match auth {
        SshAuthMethod::Password { password } => {
            assert_eq!(password, "test123");
        }
        _ => panic!("Expected Password variant"),
    }
}

#[test]
fn test_ssh_auth_method_private_key() {
    let auth = SshAuthMethod::PrivateKey {
        path: PathBuf::from("/home/user/.ssh/id_rsa"),
        passphrase: Some("keypass".to_string()),
    };

    match auth {
        SshAuthMethod::PrivateKey { path, passphrase } => {
            assert_eq!(path, PathBuf::from("/home/user/.ssh/id_rsa"));
            assert_eq!(passphrase, Some("keypass".to_string()));
        }
        _ => panic!("Expected PrivateKey variant"),
    }
}

#[test]
fn test_ssh_auth_method_agent() {
    let auth = SshAuthMethod::Agent;

    match auth {
        SshAuthMethod::Agent => {}
        _ => panic!("Expected Agent variant"),
    }
}

#[test]
fn test_connection_failed_error_contains_details() {
    let source_error = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused");

    let err = SshTunnelError::ConnectionFailed {
        host: "ssh.example.com".to_string(),
        port: 2222,
        source: source_error,
    };

    let msg = err.to_string();
    assert!(msg.contains("ssh.example.com"));
    assert!(msg.contains("2222"));
}

#[test]
fn test_all_error_variants_are_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SshTunnelError>();
}

fn write_known_hosts_fixture(test_name: &str, lines: &[String]) -> PathBuf {
    let path = std::env::temp_dir()
        .join(format!("zqlz-ssh-{}-{}", std::process::id(), test_name))
        .join("known_hosts");
    if let Some(directory) = path.parent() {
        std::fs::remove_dir_all(directory).ok();
    }
    for line in lines {
        append_known_host(&path, line).expect("Should append to the fixture known_hosts file");
    }
    path
}

#[test]
fn test_base64_and_sha256_fingerprint_match_openssh() {
    assert_eq!(base64_encode(b""), "");
    assert_eq!(base64_encode(b"f"), "Zg==");
    assert_eq!(base64_encode(b"fo"), "Zm8=");
    assert_eq!(base64_encode(b"foo"), "Zm9v");
    assert_eq!(base64_encode(b"foob"), "Zm9vYg==");

    // SHA-256 of "abc"
    let digest = [
        0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
        0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
        0x15, 0xad,
    ];
    assert_eq!(
        sha256_fingerprint(&digest),
        "SHA256:ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0"
    );
}

#[test]
fn test_known_host_name_and_line() {
    assert_eq!(known_host_name("bastion", 22), "bastion");
    assert_eq!(known_host_name("bastion", 2222), "[bastion]:2222");
    assert_eq!(
        known_host_line("[bastion]:2222", "ssh-ed25519", b"foo"),
        "[bastion]:2222 ssh-ed25519 Zm9v\n"
    );
    assert!(
        app_known_hosts_file()
            .expect("Test environment should have a config directory")
            .ends_with("zqlz/known_hosts")
    );
}

/// A key blob shaped like a real one: its type name, length-prefixed, then the key material
fn key_blob(key_type: &str, material: &str) -> Vec<u8> {
    let mut blob = (key_type.len() as u32).to_be_bytes().to_vec();
    blob.extend_from_slice(key_type.as_bytes());
    blob.extend_from_slice(material.as_bytes());
    blob
}

#[test]
fn test_known_host_entries_match_host_and_filter_by_type() {
    let ed25519_key = key_blob("ssh-ed25519", "recorded");
    let rsa_key = key_blob("ssh-rsa", "recorded");
    let path = write_known_hosts_fixture(
        "filter",
        &[
            "# comment\n".to_string(),
            "example.com 1024 35 1234567890\n".to_string(),
            "@unknown-marker example.com ssh-ed25519 AAAA\n".to_string(),
            known_host_line(
                "other.example",
                "ssh-ed25519",
                &key_blob("ssh-ed25519", "other"),
            ),
            // Hashed "example.com" (HMAC-SHA1 with salt 0x00..0x13)
            format!(
                "|1|AAECAwQFBgcICQoLDA0ODxAREhM=|nnUK16ANsXd3hL31YfAkGOluSjU= ssh-ed25519 {}\n",
                base64_encode(&ed25519_key)
            ),
            known_host_line("example.com", "ssh-rsa", &rsa_key),
            known_host_line(
                "[example.com]:2222",
                "ecdsa-sha2-nistp256",
                &key_blob("ecdsa-sha2-nistp256", "port"),
            ),
        ],
    );
    let missing = path.with_file_name("missing_known_hosts");
    let session = Session::new().expect("Should create session");

    let entries = load_known_host_entries(&session, &[path.clone(), missing], "example.com", 22);
    let key_types: Vec<&str> = entries
        .trusted
        .iter()
        .map(|entry| entry.key_type.as_str())
        .collect();
    assert_eq!(key_types, ["ssh-ed25519", "ssh-rsa"]);
    assert!(entries.revoked.is_empty() && entries.cert_authorities.is_empty());
    assert_eq!(
        host_key_method_preferences(&entries.trusted),
        "ssh-ed25519,rsa-sha2-512,rsa-sha2-256,ssh-rsa"
    );

    let ed25519_entries = entries_of_type(&entries.trusted, "ssh-ed25519");
    let ed25519_entry = ed25519_entries
        .first()
        .expect("The hashed ed25519 entry should match the host");
    assert_eq!(ed25519_entries.len(), 1);
    assert!(ed25519_entry.holds("ssh-ed25519", &base64_encode(&ed25519_key)));
    assert!(!ed25519_entry.holds(
        "ssh-ed25519",
        &base64_encode(&key_blob("ssh-ed25519", "attacker"))
    ));
    assert!(entries_of_type(&entries.trusted, "ecdsa-sha2-nistp256").is_empty());

    let port_entries =
        load_known_host_entries(&session, std::slice::from_ref(&path), "example.com", 2222);
    assert!(
        port_entries
            .trusted
            .iter()
            .any(|entry| entry.key_type == "ecdsa-sha2-nistp256")
    );

    if let Some(directory) = path.parent() {
        std::fs::remove_dir_all(directory).ok();
    }
}

fn names_host(patterns: &str, host: &str, port: u16) -> bool {
    host_patterns_match(patterns, host, port) != HostNameMatch::None
}

#[test]
fn test_host_patterns_match_wildcards_and_negation() {
    assert!(wildcard_match("*.example.com", "db.example.com"));
    assert!(!wildcard_match("*.example.com", "example.com"));
    assert!(wildcard_match("db?.example.com", "db1.example.com"));
    assert!(!wildcard_match("db?.example.com", "db.example.com"));
    assert!(!wildcard_match("db?.example.com", "db12.example.com"));
    assert!(wildcard_match("a*b*c", "a-b-b-c"));
    assert!(!wildcard_match("a*b*c", "a-b-b"));
    assert!(wildcard_match("*", ""));
    assert!(!wildcard_match("", "db"));

    assert!(names_host("db.example.com", "db.example.com", 22));
    assert!(names_host(
        "other.example,*.Example.com",
        "DB.example.com",
        22
    ));
    assert!(!names_host("*.example.com", "db.example.org", 22));

    // A negated pattern that matches rules the line out wherever it stands, and never
    // matches on its own.
    assert!(names_host(
        "*.example.com,!bad.example.com",
        "db.example.com",
        22
    ));
    assert!(!names_host(
        "*.example.com,!bad.example.com",
        "bad.example.com",
        22
    ));
    assert!(!names_host("!bad.example.com,*", "bad.example.com", 22));
    // On a custom port only `[host]:port` is looked up, so the bare name cannot veto it.
    assert_eq!(
        host_patterns_match("!bad.example.com,*", "bad.example.com", 2222),
        HostNameMatch::Exact
    );
    assert!(!names_host("!bad.example.com", "db.example.com", 22));

    assert!(names_host("[*.example.com]:2222", "db.example.com", 2222));
    assert!(!names_host("[*.example.com]:2222", "db.example.com", 22));
    assert!(!names_host("[db.example.com]:2222", "db.example.com", 2200));
    assert_eq!(
        host_patterns_match("db.example.com", "db.example.com", 2222),
        HostNameMatch::BareOnly
    );
    assert_eq!(
        host_patterns_match("[db.example.com]:2222", "db.example.com", 2222),
        HostNameMatch::Exact
    );
    assert_eq!(
        host_patterns_match("db.example.com", "db.example.com", 22),
        HostNameMatch::Exact
    );
}

#[test]
fn test_bare_host_line_only_accepts_on_custom_port() {
    let bare_key = key_blob("ssh-ed25519", "bare");
    let port_key = key_blob("ssh-ed25519", "port");
    let other_key = key_blob("ssh-ed25519", "other");
    let path = write_known_hosts_fixture(
        "bare_port",
        &[
            known_host_line("bare.example", "ssh-ed25519", &bare_key),
            known_host_line("both.example", "ssh-ed25519", &bare_key),
            known_host_line("[both.example]:2222", "ssh-ed25519", &port_key),
        ],
    );
    let session = Session::new().expect("Should create session");
    let check = |host: &str, key: &[u8]| {
        let name = known_host_name(host, 2222);
        let entries = load_known_host_entries(&session, std::slice::from_ref(&path), host, 2222);
        check_host_key(&name, "ssh-ed25519", key, "SHA256:fingerprint", &entries)
    };

    assert_eq!(
        check("bare.example", &bare_key).expect("A bare-host line accepts its key"),
        HostKeyTrust::Known
    );
    assert_eq!(
        check("bare.example", &other_key).expect("A bare-host line never rejects"),
        HostKeyTrust::FirstUse
    );
    assert_eq!(
        check("both.example", &port_key).expect("The port line accepts its key"),
        HostKeyTrust::Known
    );
    assert_eq!(
        check("both.example", &bare_key).expect("The bare line also accepts its key"),
        HostKeyTrust::Known
    );
    let changed = check("both.example", &other_key)
        .expect_err("The port line is authoritative")
        .to_string();
    assert!(changed.contains("has changed"), "{}", changed);

    if let Some(directory) = path.parent() {
        std::fs::remove_dir_all(directory).ok();
    }
}

#[test]
fn test_check_host_key_honors_patterns_and_markers() {
    let recorded_key = key_blob("ssh-ed25519", "recorded");
    let revoked_key = key_blob("ssh-ed25519", "revoked");
    let other_key = key_blob("ssh-ed25519", "other");
    let path = write_known_hosts_fixture(
        "markers",
        &[
            known_host_line(
                "*.fleet.example,!open.fleet.example",
                "ssh-ed25519",
                &recorded_key,
            ),
            format!(
                "@revoked * ssh-ed25519 {} compromised\n",
                base64_encode(&revoked_key)
            ),
            format!(
                "@cert-authority *.signed.example ssh-ed25519 {}\n",
                base64_encode(&key_blob("ssh-ed25519", "authority"))
            ),
            known_host_line("pinned.signed.example", "ssh-ed25519", &recorded_key),
        ],
    );
    let session = Session::new().expect("Should create session");
    let check = |host: &str, key: &[u8]| {
        let entries = load_known_host_entries(&session, std::slice::from_ref(&path), host, 22);
        check_host_key(host, "ssh-ed25519", key, "SHA256:fingerprint", &entries)
    };
    let file = path.display().to_string();

    // A pattern line is an entry like any other: it vouches for its key and nothing else.
    assert_eq!(
        check("db.fleet.example", &recorded_key).expect("The recorded key should be accepted"),
        HostKeyTrust::Known
    );
    let changed = check("db.fleet.example", &other_key)
        .expect_err("Another key must be rejected")
        .to_string();
    assert!(changed.contains("has changed"), "{}", changed);
    assert!(changed.contains(&file), "{}", changed);

    assert_eq!(
        check("open.fleet.example", &other_key).expect("A negated host has no entry"),
        HostKeyTrust::FirstUse
    );
    assert_eq!(
        check("unlisted.example", &other_key).expect("An unlisted host has no entry"),
        HostKeyTrust::FirstUse
    );

    for host in ["unlisted.example", "db.fleet.example"] {
        let revoked = check(host, &revoked_key)
            .expect_err("A revoked key must be rejected")
            .to_string();
        assert!(revoked.contains("@revoked"), "{}", revoked);
        assert!(revoked.contains(host), "{}", revoked);
        assert!(revoked.contains("SHA256:fingerprint"), "{}", revoked);
        assert!(revoked.contains(&file), "{}", revoked);
    }

    let certificate_only = check("db.signed.example", &other_key)
        .expect_err("A host known only through a certificate authority must not be trusted")
        .to_string();
    assert!(
        certificate_only.contains("host certificates are not supported"),
        "{}",
        certificate_only
    );
    assert!(
        certificate_only.contains("db.signed.example"),
        "{}",
        certificate_only
    );
    assert!(
        certificate_only.contains("SHA256:fingerprint"),
        "{}",
        certificate_only
    );
    assert!(certificate_only.contains(&file), "{}", certificate_only);

    // With a plain entry next to the certificate authority, the plain entry decides.
    assert_eq!(
        check("pinned.signed.example", &recorded_key).expect("The pinned key should be accepted"),
        HostKeyTrust::Known
    );
    let pinned_changed = check("pinned.signed.example", &other_key)
        .expect_err("Another key must be rejected")
        .to_string();
    assert!(pinned_changed.contains("has changed"), "{}", pinned_changed);

    if let Some(directory) = path.parent() {
        std::fs::remove_dir_all(directory).ok();
    }
}

#[test]
fn test_known_host_entries_survive_legacy_encoding_and_host_case() {
    let key = base64_encode(&key_blob("ssh-ed25519", "recorded"));
    let path = write_known_hosts_fixture(
        "encoding",
        &[
            // Hashed "example.com" (HMAC-SHA1 with salt 0x00..0x13)
            format!(
                "|1|AAECAwQFBgcICQoLDA0ODxAREhM=|nnUK16ANsXd3hL31YfAkGOluSjU= ssh-ed25519 {}\n",
                key
            ),
        ],
    );
    // A comment that is not UTF-8 must not hide the file's entries.
    let mut contents = std::fs::read(&path).expect("Should read the fixture known_hosts file");
    contents.extend_from_slice(format!("plain.example ssh-ed25519 {} b", key).as_bytes());
    contents.extend_from_slice(b"\xfcro\n");
    std::fs::write(&path, contents).expect("Should write the fixture known_hosts file");
    let session = Session::new().expect("Should create session");
    let trusted_keys = |host: &str| {
        load_known_host_entries(&session, std::slice::from_ref(&path), host, 22)
            .trusted
            .into_iter()
            .map(|entry| entry.key)
            .collect::<Vec<_>>()
    };

    assert_eq!(trusted_keys("plain.example"), [key.as_str()]);
    // OpenSSH hashes the lower-case name, however the host was typed.
    assert_eq!(trusted_keys("example.com"), [key.as_str()]);
    assert_eq!(trusted_keys("Example.COM"), [key.as_str()]);

    if let Some(directory) = path.parent() {
        std::fs::remove_dir_all(directory).ok();
    }
}

#[test]
fn test_pending_bytes_hands_out_what_was_not_taken() {
    let mut pending = PendingBytes::new();
    assert!(pending.is_empty());

    let filled = pending.fill(|buffer| {
        let source = b"hello";
        buffer
            .get_mut(..source.len())
            .expect("The buffer should hold five bytes")
            .copy_from_slice(source);
        Ok(source.len())
    });
    assert_eq!(filled.expect("The fill should succeed"), 5);
    assert_eq!(pending.bytes(), b"hello");

    pending.take(2);
    assert_eq!(pending.bytes(), b"llo");
    pending.take(100);
    assert!(pending.is_empty());

    let refused = pending.fill(|_| Err(std::io::Error::from(std::io::ErrorKind::WouldBlock)));
    assert!(refused.is_err());
    assert!(pending.is_empty());
}

#[test]
fn test_host_key_type_names() {
    assert_eq!(
        host_key_type_name(HostKeyType::Ed25519),
        Some("ssh-ed25519")
    );
    assert_eq!(host_key_type_name(HostKeyType::Rsa), Some("ssh-rsa"));
    assert_eq!(
        host_key_type_name(HostKeyType::Ecdsa256),
        Some("ecdsa-sha2-nistp256")
    );
    assert_eq!(host_key_type_name(HostKeyType::Unknown), None);
}

#[test]
fn test_forward_error_record_annotates_connect_errors() {
    let record = ForwardErrorRecord::default();
    let untouched = record.annotate(ZqlzError::Connection("refused".to_string()));
    assert_eq!(untouched.to_string(), "Connection error: refused");

    record.record("Channel open failure".to_string());
    assert_eq!(record.last().as_deref(), Some("Channel open failure"));
    let annotated = record.annotate(ZqlzError::Connection("server closed".to_string()));
    assert_eq!(
        annotated.to_string(),
        "Connection error: server closed (SSH tunnel: Channel open failure)"
    );
}
