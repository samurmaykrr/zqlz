//! Redis key introspection module
//!
//! This module provides functionality for browsing and inspecting Redis keys:
//! - List keys using SCAN (cursor-based iteration)
//! - Get key types
//! - Get key TTL (time-to-live)
//! - Get key metadata

use crate::RedisConnection;
use serde::{Deserialize, Serialize};
use zqlz_core::Result;

/// Information about a Redis key
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct KeyInfo {
    /// The key name
    pub name: String,
    /// The Redis data type (string, list, set, zset, hash, stream, none)
    pub key_type: KeyType,
    /// Time-to-live in seconds (-1 = no expiry, -2 = key doesn't exist)
    pub ttl: i64,
    /// Memory usage in bytes (if available, requires MEMORY USAGE command)
    pub memory_bytes: Option<i64>,
}

impl KeyInfo {
    /// Create a new KeyInfo
    pub fn new(name: impl Into<String>, key_type: KeyType, ttl: i64) -> Self {
        Self {
            name: name.into(),
            key_type,
            ttl,
            memory_bytes: None,
        }
    }

    /// Set memory usage
    pub fn with_memory(mut self, bytes: i64) -> Self {
        self.memory_bytes = Some(bytes);
        self
    }

    /// Check if key has an expiry set
    #[cfg(test)]
    pub fn has_expiry(&self) -> bool {
        self.ttl >= 0
    }

    /// Check if key exists
    pub fn exists(&self) -> bool {
        self.ttl != -2 && self.key_type != KeyType::None
    }
}

/// Redis key types
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyType {
    /// String value
    String,
    /// List (linked list)
    List,
    /// Set (unordered unique strings)
    Set,
    /// Sorted set (ordered by score)
    Zset,
    /// Hash (field-value pairs)
    Hash,
    /// Stream (append-only log)
    Stream,
    /// Key doesn't exist
    None,
}

impl KeyType {
    /// Parse from Redis TYPE command response
    pub fn from_redis_type(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "string" => KeyType::String,
            "list" => KeyType::List,
            "set" => KeyType::Set,
            "zset" => KeyType::Zset,
            "hash" => KeyType::Hash,
            "stream" => KeyType::Stream,
            "none" => KeyType::None,
            _ => KeyType::None,
        }
    }

    /// Get the Redis type string
    pub fn as_str(&self) -> &'static str {
        match self {
            KeyType::String => "string",
            KeyType::List => "list",
            KeyType::Set => "set",
            KeyType::Zset => "zset",
            KeyType::Hash => "hash",
            KeyType::Stream => "stream",
            KeyType::None => "none",
        }
    }
}

impl std::fmt::Display for KeyType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Options for listing keys
#[derive(Debug, Clone, Default)]
pub struct ListKeysOptions {
    /// Pattern to match (default: "*" for all keys)
    pub pattern: String,
    /// Maximum number of keys to return (0 = no limit)
    pub limit: usize,
    /// Count hint for SCAN command (keys per iteration)
    pub scan_count: usize,
    /// Include key types in results
    pub include_types: bool,
    /// Include TTL in results
    pub include_ttl: bool,
}

impl ListKeysOptions {
    /// Create options with default pattern "*"
    pub fn new() -> Self {
        Self {
            pattern: "*".to_string(),
            limit: 0,
            scan_count: 100,
            include_types: false,
            include_ttl: false,
        }
    }

    /// Set the pattern to match
    pub fn with_pattern(mut self, pattern: impl Into<String>) -> Self {
        self.pattern = pattern.into();
        self
    }

    /// Set maximum number of keys to return
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Set SCAN count hint
    #[cfg(test)]
    pub fn with_scan_count(mut self, count: usize) -> Self {
        self.scan_count = count;
        self
    }

    /// Include key types in results
    pub fn include_types(mut self) -> Self {
        self.include_types = true;
        self
    }

    /// Include TTL in results
    pub fn include_ttl(mut self) -> Self {
        self.include_ttl = true;
        self
    }
}

/// List keys with options
pub async fn list_keys_with_options(
    conn: &RedisConnection,
    options: &ListKeysOptions,
) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut cursor = 0u64;

    loop {
        let result = conn
            .query_command("SCAN", |command| {
                command
                    .arg(cursor)
                    .arg("MATCH")
                    .arg(&options.pattern)
                    .arg("COUNT")
                    .arg(options.scan_count.max(10));
            })
            .await?;

        // A page with no matching keys still carries a non-zero cursor, so the
        // cursor row alone must not end the scan.
        let Some(cursor_row) = result.rows.first() else {
            break;
        };
        let new_cursor = cursor_row
            .get_by_name("value")
            .and_then(|v| match v {
                zqlz_core::Value::String(s) => s.parse::<u64>().ok(),
                zqlz_core::Value::Int64(n) => Some(*n as u64),
                _ => None,
            })
            .unwrap_or(0);

        // Remaining rows are keys
        for row in result.rows.iter().skip(1) {
            if let Some(zqlz_core::Value::String(key)) = row.get_by_name("value") {
                keys.push(key.clone());

                // Check limit
                if options.limit > 0 && keys.len() >= options.limit {
                    return Ok(keys);
                }
            }
        }

        cursor = new_cursor;
        if cursor == 0 {
            break;
        }
    }

    Ok(keys)
}

/// Get the type of a key
pub async fn get_key_type(conn: &RedisConnection, key: &str) -> Result<KeyType> {
    let result = conn
        .query_command("TYPE", |command| {
            command.arg(key);
        })
        .await?;

    let type_str = result
        .rows
        .first()
        .and_then(|row| row.get_by_name("value"))
        .and_then(|v| match v {
            zqlz_core::Value::String(s) => Some(s.as_str()),
            _ => None,
        })
        .unwrap_or("none");

    Ok(KeyType::from_redis_type(type_str))
}

/// Get the TTL of a key in seconds
///
/// Returns:
/// - Positive value: TTL in seconds
/// - -1: Key exists but has no expiry
/// - -2: Key does not exist
pub async fn get_key_ttl(conn: &RedisConnection, key: &str) -> Result<i64> {
    let result = conn
        .query_command("TTL", |command| {
            command.arg(key);
        })
        .await?;

    let ttl = result
        .rows
        .first()
        .and_then(|row| row.get_by_name("value"))
        .and_then(|v| match v {
            zqlz_core::Value::Int64(n) => Some(*n),
            zqlz_core::Value::String(s) => s.parse().ok(),
            _ => None,
        })
        .unwrap_or(-2);

    Ok(ttl)
}

/// Get key information with memory usage (requires MEMORY USAGE command)
pub async fn get_key_info_with_memory(conn: &RedisConnection, key: &str) -> Result<KeyInfo> {
    let key_type = get_key_type(conn, key).await?;
    let ttl = get_key_ttl(conn, key).await?;

    // Try to get memory usage (may not be available on all Redis versions)
    let memory = match conn
        .query_command("MEMORY", |command| {
            command.arg("USAGE").arg(key);
        })
        .await
    {
        Ok(result) => result
            .rows
            .first()
            .and_then(|row| row.get_by_name("value"))
            .and_then(|v| match v {
                zqlz_core::Value::Int64(n) => Some(*n),
                zqlz_core::Value::String(s) => s.parse().ok(),
                _ => None,
            }),
        Err(_) => None,
    };

    let mut info = KeyInfo::new(key, key_type, ttl);
    if let Some(bytes) = memory {
        info = info.with_memory(bytes);
    }

    Ok(info)
}

/// Get the number of keys in the current database
pub async fn get_database_size(conn: &RedisConnection) -> Result<u64> {
    use zqlz_core::Connection;

    let result = conn.query("DBSIZE", &[]).await?;

    let count = result
        .rows
        .first()
        .and_then(|row| row.get_by_name("value"))
        .and_then(|v| match v {
            zqlz_core::Value::Int64(n) => Some(*n as u64),
            zqlz_core::Value::String(s) => s.parse().ok(),
            _ => None,
        })
        .unwrap_or(0);

    Ok(count)
}

/// Delete one or more keys
pub async fn delete_keys(conn: &RedisConnection, keys: &[&str]) -> Result<u64> {
    if keys.is_empty() {
        return Ok(0);
    }

    let deleted = conn
        .run_redis_int_command("DEL", |command| {
            command.arg(keys);
        })
        .await?;

    Ok(deleted.max(0) as u64)
}

/// Get a preview of a key's value (truncated to max_len characters)
/// Works for all key types, returning an appropriate preview
pub async fn get_key_value_preview(
    conn: &RedisConnection,
    key: &str,
    key_type: KeyType,
    max_len: usize,
) -> Result<String> {
    let preview = match key_type {
        KeyType::String => {
            // Use GETRANGE for efficient partial fetch
            let result = conn
                .query_command("GETRANGE", |command| {
                    command.arg(key).arg(0).arg(max_len.saturating_sub(1));
                })
                .await?;
            result
                .rows
                .first()
                .and_then(|row| row.get_by_name("value"))
                .and_then(|v| v.as_str())
                .map(|s| {
                    if s.len() >= max_len {
                        format!("{}...", s)
                    } else {
                        s.to_string()
                    }
                })
                .unwrap_or_default()
        }
        KeyType::Hash => {
            // Get first few fields with HSCAN
            let result = conn
                .query_command("HSCAN", |command| {
                    command.arg(key).arg(0).arg("COUNT").arg(3);
                })
                .await?;
            let fields: Vec<String> = result
                .rows
                .iter()
                .skip(1) // Skip cursor
                .take(6) // 3 field-value pairs
                .filter_map(|row| row.get_by_name("value").and_then(|v| v.as_str()))
                .map(|s| s.to_string())
                .collect();
            // Format as "field1: val1, field2: val2"
            let mut pairs = Vec::new();
            for chunk in fields.chunks(2) {
                if chunk.len() == 2 {
                    let field = truncate_str(&chunk[0], 15);
                    let value = truncate_str(&chunk[1], 20);
                    pairs.push(format!("{}: {}", field, value));
                }
            }
            pairs.join(", ")
        }
        KeyType::List => {
            // Get first few elements
            let result = conn
                .query_command("LRANGE", |command| {
                    command.arg(key).arg(0).arg(2);
                })
                .await?;
            let items: Vec<String> = result
                .rows
                .iter()
                .filter_map(|row| row.get_by_name("value").and_then(|v| v.as_str()))
                .map(|s| truncate_str(s, 20))
                .collect();
            format!("[{}]", items.join(", "))
        }
        KeyType::Set => {
            // Get first few members with SSCAN
            let result = conn
                .query_command("SSCAN", |command| {
                    command.arg(key).arg(0).arg("COUNT").arg(3);
                })
                .await?;
            let members: Vec<String> = result
                .rows
                .iter()
                .skip(1) // Skip cursor
                .take(3)
                .filter_map(|row| row.get_by_name("value").and_then(|v| v.as_str()))
                .map(|s| truncate_str(s, 20))
                .collect();
            format!("{{{}}}", members.join(", "))
        }
        KeyType::Zset => {
            // Get first few members with scores
            let result = conn
                .query_command("ZRANGE", |command| {
                    command.arg(key).arg(0).arg(2).arg("WITHSCORES");
                })
                .await?;
            let items: Vec<String> = result
                .rows
                .iter()
                .filter_map(|row| row.get_by_name("value").and_then(|v| v.as_str()))
                .map(|s| s.to_string())
                .collect();
            // Format as "member(score)"
            let mut pairs = Vec::new();
            for chunk in items.chunks(2) {
                if chunk.len() == 2 {
                    pairs.push(format!("{}({})", truncate_str(&chunk[0], 15), chunk[1]));
                }
            }
            pairs.join(", ")
        }
        KeyType::Stream => {
            // Get stream info
            match conn
                .query_command("XINFO", |command| {
                    command
                        .arg("STREAM")
                        .arg(key)
                        .arg("FULL")
                        .arg("COUNT")
                        .arg(1);
                })
                .await
            {
                Ok(result) => {
                    // Just show last entry ID if available
                    result
                        .rows
                        .iter()
                        .find_map(|row| {
                            let key = row.get_by_name("key").and_then(|v| v.as_str());
                            let value = row.get_by_name("value").and_then(|v| v.as_str());
                            if key == Some("last-generated-id") {
                                value.map(|v| format!("last: {}", v))
                            } else {
                                None
                            }
                        })
                        .unwrap_or_else(|| "<stream>".to_string())
                }
                Err(_) => "<stream>".to_string(),
            }
        }
        KeyType::None => "<none>".to_string(),
    };

    Ok(preview)
}

/// Truncate a string to max length with ellipsis
pub(crate) fn truncate_str(s: &str, max_len: usize) -> String {
    if s.chars().count() <= max_len {
        s.to_string()
    } else {
        let prefix = s
            .chars()
            .take(max_len.saturating_sub(3))
            .collect::<String>();
        format!("{}...", prefix)
    }
}
