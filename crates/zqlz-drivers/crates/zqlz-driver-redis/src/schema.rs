//! Redis schema introspection
//!
//! Redis doesn't have traditional database schemas, but we map its concepts:
//! - Databases: Redis databases 0-15 (default 16 databases)
//! - Tables: Redis keys (each key is treated as a "table")
//! - Columns: For keys, we show type, TTL, and value preview
//!
//! This allows the schema browser to display Redis data in a familiar format.

use crate::RedisConnection;
use crate::keys::{
    KeyType, ListKeysOptions, get_database_size, get_key_info_with_memory, get_key_ttl,
    get_key_type, get_key_value_preview, list_keys_with_options,
};
use async_trait::async_trait;
use zqlz_core::{
    ColumnInfo, Connection, ConstraintInfo, DatabaseInfo, DatabaseObject, Dependency,
    ForeignKeyInfo, FunctionInfo, IndexInfo, KeyValueInfo, ObjectKindSupport, ObjectsPanelColumn,
    ObjectsPanelData, ObjectsPanelManifest, ObjectsPanelObjectRef, ObjectsPanelRow, PrimaryKeyInfo,
    ProcedureInfo, Result, SchemaInfo, SchemaIntrospection, SequenceInfo, TableDetails, TableInfo,
    TableType, TriggerInfo, TypeInfo, ViewInfo, ZqlzError, parse_redis_database_index,
};

/// Default number of Redis databases (can be configured in redis.conf)
const DEFAULT_DATABASE_COUNT: u16 = 16;

#[async_trait]
impl SchemaIntrospection for RedisConnection {
    fn object_kind_support(&self) -> Option<ObjectKindSupport> {
        Some(crate::driver::OBJECT_KINDS)
    }

    fn default_schema_name(&self) -> Option<String> {
        None
    }

    /// List Redis databases (0-N by default)
    ///
    /// Redis databases are numbered from 0 to N-1 (default N=16, but configurable).
    /// We try to get the actual count from CONFIG GET databases.
    #[tracing::instrument(skip(self))]
    async fn list_databases(&self) -> Result<Vec<DatabaseInfo>> {
        tracing::debug!("listing Redis databases");

        let database_count = if self.is_cluster() {
            1
        } else {
            self.configured_database_count().await?
        };

        let mut databases = Vec::with_capacity(database_count as usize);

        for db_index in 0..database_count {
            // For the currently connected database, try to get size
            let size_bytes = if db_index == self.database() {
                get_database_size(self).await.ok().map(|count| count as i64)
            } else {
                None
            };

            databases.push(DatabaseInfo {
                name: format!("db{}", db_index),
                owner: None,
                encoding: None,
                size_bytes,
                comment: Some(format!("Redis database {}", db_index)),
            });
        }

        tracing::debug!(count = databases.len(), "databases listed");
        Ok(databases)
    }

    /// Redis doesn't have schemas, return empty
    #[tracing::instrument(skip(self))]
    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(vec![])
    }

    /// List Redis keys as "tables"
    ///
    /// Each key is represented as a table with its type and metadata.
    /// The schema parameter can be used as a pattern filter (e.g., "user:*").
    #[tracing::instrument(skip(self))]
    async fn list_tables(&self, schema: Option<&str>) -> Result<Vec<TableInfo>> {
        tracing::debug!(pattern = ?schema, "listing Redis keys as tables");

        let pattern = schema.unwrap_or("*");
        let options = ListKeysOptions::new()
            .with_pattern(pattern)
            .with_limit(1000) // Limit to prevent overwhelming large databases
            .include_types();

        let keys = list_keys_with_options(self, &options).await?;

        let mut tables = Vec::with_capacity(keys.len());

        for key in keys {
            // Get key type
            let key_type = get_key_type(self, &key).await.unwrap_or(KeyType::None);

            // Get key size (element count) based on type
            let row_count = self.get_key_element_count(&key, key_type).await.ok();

            // Get key info with memory usage
            let key_info = get_key_info_with_memory(self, &key).await.ok();

            // Get value preview
            let value_preview = get_key_value_preview(self, &key, key_type, 50).await.ok();

            // Get TTL
            let ttl = get_key_ttl(self, &key).await.unwrap_or(-2);

            // Build KeyValueInfo
            let key_value_info = Some(
                KeyValueInfo::new(key_type.as_str())
                    .with_ttl(ttl)
                    .with_value_preview(value_preview.unwrap_or_default())
                    .with_size(key_info.as_ref().and_then(|i| i.memory_bytes).unwrap_or(0)),
            );

            tables.push(TableInfo {
                name: key,
                schema: Some(format!("db{}", self.database())),
                table_type: TableType::Table,
                owner: None,
                row_count,
                size_bytes: key_info.as_ref().and_then(|i| i.memory_bytes),
                comment: Some(format!("Redis {} key", key_type.as_str())),
                index_count: None,
                trigger_count: None,
                key_value_info,
            });
        }

        tracing::debug!(count = tables.len(), "keys listed as tables");
        Ok(tables)
    }

    /// Redis doesn't have views, return empty
    #[tracing::instrument(skip(self))]
    async fn list_views(&self, _schema: Option<&str>) -> Result<Vec<ViewInfo>> {
        Ok(vec![])
    }

    async fn list_tables_extended(&self, _schema: Option<&str>) -> Result<ObjectsPanelData> {
        let databases = self
            .list_databases()
            .await?
            .into_iter()
            .filter_map(|database| {
                parse_redis_database_index(&database.name).map(|index| (index, database.size_bytes))
            })
            .collect();
        Ok(redis_objects_panel_data(databases))
    }

    async fn list_objects_panel_manifest(
        &self,
        schema: Option<&str>,
    ) -> Result<ObjectsPanelManifest> {
        let data = self.list_tables_extended(schema).await?;
        Ok(ObjectsPanelManifest::from_data(&data))
    }

    /// Get detailed info for a Redis key
    #[tracing::instrument(skip(self))]
    async fn get_table(&self, _schema: Option<&str>, name: &str) -> Result<TableDetails> {
        let key_type = get_key_type(self, name).await?;
        let ttl = get_key_ttl(self, name).await?;
        let row_count = self.get_key_element_count(name, key_type).await.ok();

        let info = TableInfo {
            name: name.to_string(),
            schema: Some(format!("db{}", self.database())),
            table_type: TableType::Table,
            owner: None,
            row_count,
            size_bytes: None,
            comment: Some(format!(
                "Redis {} key (TTL: {})",
                key_type.as_str(),
                format_ttl(ttl)
            )),
            index_count: None,
            trigger_count: None,
            key_value_info: None,
        };

        // Get columns based on key type
        let columns = self.get_columns(None, name).await?;

        Ok(TableDetails {
            info,
            columns,
            primary_key: None,
            foreign_keys: vec![],
            indexes: vec![],
            constraints: vec![],
            triggers: vec![],
        })
    }

    /// Get "columns" for a Redis key based on its type
    ///
    /// Different key types have different column structures:
    /// - string: value
    /// - hash: field, value
    /// - list: index, value
    /// - set: value
    /// - zset: value, score
    /// - stream: id, field, value
    #[tracing::instrument(skip(self))]
    async fn get_columns(&self, _schema: Option<&str>, table: &str) -> Result<Vec<ColumnInfo>> {
        let key_type = get_key_type(self, table).await?;

        let columns = match key_type {
            KeyType::String => vec![ColumnInfo {
                name: "value".to_string(),
                ordinal: 0,
                data_type: "string".to_string(),
                nullable: true,
                default_value: None,
                max_length: None,
                precision: None,
                scale: None,
                is_primary_key: false,
                is_auto_increment: false,
                is_unique: false,
                foreign_key: None,
                comment: Some("String value".to_string()),
                ..Default::default()
            }],
            KeyType::Hash => vec![
                ColumnInfo {
                    name: "field".to_string(),
                    ordinal: 0,
                    data_type: "string".to_string(),
                    nullable: false,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: true,
                    is_auto_increment: false,
                    is_unique: true,
                    foreign_key: None,
                    comment: Some("Hash field name".to_string()),
                    ..Default::default()
                },
                ColumnInfo {
                    name: "value".to_string(),
                    ordinal: 1,
                    data_type: "string".to_string(),
                    nullable: true,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: false,
                    is_auto_increment: false,
                    is_unique: false,
                    foreign_key: None,
                    comment: Some("Hash field value".to_string()),
                    ..Default::default()
                },
            ],
            KeyType::List => vec![
                ColumnInfo {
                    name: "index".to_string(),
                    ordinal: 0,
                    data_type: "integer".to_string(),
                    nullable: false,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: true,
                    is_auto_increment: false,
                    is_unique: true,
                    foreign_key: None,
                    comment: Some("List index (0-based)".to_string()),
                    ..Default::default()
                },
                ColumnInfo {
                    name: "value".to_string(),
                    ordinal: 1,
                    data_type: "string".to_string(),
                    nullable: true,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: false,
                    is_auto_increment: false,
                    is_unique: false,
                    foreign_key: None,
                    comment: Some("List element value".to_string()),
                    ..Default::default()
                },
            ],
            KeyType::Set => vec![ColumnInfo {
                name: "member".to_string(),
                ordinal: 0,
                data_type: "string".to_string(),
                nullable: false,
                default_value: None,
                max_length: None,
                precision: None,
                scale: None,
                is_primary_key: true,
                is_auto_increment: false,
                is_unique: true,
                foreign_key: None,
                comment: Some("Set member".to_string()),
                ..Default::default()
            }],
            KeyType::Zset => vec![
                ColumnInfo {
                    name: "member".to_string(),
                    ordinal: 0,
                    data_type: "string".to_string(),
                    nullable: false,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: true,
                    is_auto_increment: false,
                    is_unique: true,
                    foreign_key: None,
                    comment: Some("Sorted set member".to_string()),
                    ..Default::default()
                },
                ColumnInfo {
                    name: "score".to_string(),
                    ordinal: 1,
                    data_type: "double".to_string(),
                    nullable: false,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: false,
                    is_auto_increment: false,
                    is_unique: false,
                    foreign_key: None,
                    comment: Some("Sorted set score".to_string()),
                    ..Default::default()
                },
            ],
            KeyType::Stream => vec![
                ColumnInfo {
                    name: "id".to_string(),
                    ordinal: 0,
                    data_type: "string".to_string(),
                    nullable: false,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: true,
                    is_auto_increment: false,
                    is_unique: true,
                    foreign_key: None,
                    comment: Some("Stream entry ID (timestamp-sequence)".to_string()),
                    ..Default::default()
                },
                ColumnInfo {
                    name: "fields".to_string(),
                    ordinal: 1,
                    data_type: "json".to_string(),
                    nullable: false,
                    default_value: None,
                    max_length: None,
                    precision: None,
                    scale: None,
                    is_primary_key: false,
                    is_auto_increment: false,
                    is_unique: false,
                    foreign_key: None,
                    comment: Some("Stream entry fields".to_string()),
                    ..Default::default()
                },
            ],
            KeyType::None => vec![],
        };

        Ok(columns)
    }

    /// Redis doesn't have indexes in the traditional sense
    #[tracing::instrument(skip(self))]
    async fn get_indexes(&self, _schema: Option<&str>, _table: &str) -> Result<Vec<IndexInfo>> {
        Ok(vec![])
    }

    /// Redis doesn't have foreign keys
    #[tracing::instrument(skip(self))]
    async fn get_foreign_keys(
        &self,
        _schema: Option<&str>,
        _table: &str,
    ) -> Result<Vec<ForeignKeyInfo>> {
        Ok(vec![])
    }

    /// Redis doesn't have primary keys in the traditional sense
    #[tracing::instrument(skip(self))]
    async fn get_primary_key(
        &self,
        _schema: Option<&str>,
        _table: &str,
    ) -> Result<Option<PrimaryKeyInfo>> {
        Ok(None)
    }

    /// Redis doesn't have constraints
    #[tracing::instrument(skip(self))]
    async fn get_constraints(
        &self,
        _schema: Option<&str>,
        _table: &str,
    ) -> Result<Vec<ConstraintInfo>> {
        Ok(vec![])
    }

    /// Redis doesn't have functions (but has Lua scripts)
    #[tracing::instrument(skip(self))]
    async fn list_functions(&self, _schema: Option<&str>) -> Result<Vec<FunctionInfo>> {
        Ok(vec![])
    }

    /// Redis doesn't have procedures
    #[tracing::instrument(skip(self))]
    async fn list_procedures(&self, _schema: Option<&str>) -> Result<Vec<ProcedureInfo>> {
        Ok(vec![])
    }

    /// Redis doesn't have triggers
    #[tracing::instrument(skip(self))]
    async fn list_triggers(
        &self,
        _schema: Option<&str>,
        _table: Option<&str>,
    ) -> Result<Vec<TriggerInfo>> {
        Ok(vec![])
    }

    /// Redis doesn't have sequences
    #[tracing::instrument(skip(self))]
    async fn list_sequences(&self, _schema: Option<&str>) -> Result<Vec<SequenceInfo>> {
        Ok(vec![])
    }

    /// Redis doesn't have custom types
    #[tracing::instrument(skip(self))]
    async fn list_types(&self, _schema: Option<&str>) -> Result<Vec<TypeInfo>> {
        Ok(vec![])
    }

    /// Generate Redis command to recreate a key
    #[tracing::instrument(skip(self))]
    async fn generate_ddl(&self, object: &DatabaseObject) -> Result<String> {
        // For Redis, we generate the commands to recreate the key
        let key = &object.name;
        let key_type = get_key_type(self, key).await?;
        let ttl = get_key_ttl(self, key).await?;

        let quoted_key = quote_redis_argument(key);
        let ddl = match key_type {
            KeyType::String => {
                let result = self
                    .query_command("GET", |command| {
                        command.arg(key);
                    })
                    .await?;
                let value = ddl_argument(key, result.rows.first())?;
                format!("SET {} {}", quoted_key, value)
            }
            KeyType::Hash => {
                let result = self
                    .query_command("HGETALL", |command| {
                        command.arg(key);
                    })
                    .await?;
                // HGETALL replies with alternating field and value rows.
                let mut cmd = format!("HMSET {}", quoted_key);
                for pair in result.rows.as_chunks::<2>().0 {
                    cmd.push_str(&format!(
                        " {} {}",
                        ddl_argument(key, Some(&pair[0]))?,
                        ddl_argument(key, Some(&pair[1]))?
                    ));
                }
                cmd
            }
            KeyType::List => {
                let result = self
                    .query_command("LRANGE", |command| {
                        command.arg(key).arg(0).arg(-1);
                    })
                    .await?;
                let values = result
                    .rows
                    .iter()
                    .map(|row| ddl_argument(key, Some(row)))
                    .collect::<Result<Vec<_>>>()?;
                format!("RPUSH {} {}", quoted_key, values.join(" "))
            }
            KeyType::Set => {
                let result = self
                    .query_command("SMEMBERS", |command| {
                        command.arg(key);
                    })
                    .await?;
                let members = result
                    .rows
                    .iter()
                    .map(|row| ddl_argument(key, Some(row)))
                    .collect::<Result<Vec<_>>>()?;
                format!("SADD {} {}", quoted_key, members.join(" "))
            }
            KeyType::Zset => {
                let result = self
                    .query_command("ZRANGE", |command| {
                        command.arg(key).arg(0).arg(-1).arg("WITHSCORES");
                    })
                    .await?;
                // ZRANGE WITHSCORES replies with alternating member and score rows.
                let mut cmd = format!("ZADD {}", quoted_key);
                for pair in result.rows.as_chunks::<2>().0 {
                    cmd.push_str(&format!(
                        " {} {}",
                        ddl_argument(key, Some(&pair[1]))?,
                        ddl_argument(key, Some(&pair[0]))?
                    ));
                }
                cmd
            }
            KeyType::Stream | KeyType::None => {
                return Err(ZqlzError::NotSupported(format!(
                    "DDL generation not supported for {} keys",
                    key_type.as_str()
                )));
            }
        };

        // Add TTL command if key has expiry
        let full_ddl = if ttl > 0 {
            format!("{}\nEXPIRE {} {}", ddl, quoted_key, ttl)
        } else {
            ddl
        };

        Ok(full_ddl)
    }

    /// Redis keys don't have dependencies
    #[tracing::instrument(skip(self))]
    async fn get_dependencies(&self, _object: &DatabaseObject) -> Result<Vec<Dependency>> {
        Ok(vec![])
    }
}

fn redis_objects_panel_data(databases: Vec<(u16, Option<i64>)>) -> ObjectsPanelData {
    let columns = vec![
        ObjectsPanelColumn::new("name", "Database")
            .width(300.0)
            .min_width(150.0)
            .resizable(true)
            .sortable(),
        ObjectsPanelColumn::new("key_count", "Keys")
            .width(100.0)
            .min_width(60.0)
            .resizable(false)
            .sortable()
            .text_right(),
    ];

    let rows = databases
        .into_iter()
        .map(|(index, key_count)| {
            let database_name = format!("db{}", index);
            let mut values = std::collections::BTreeMap::new();
            values.insert("name".to_string(), database_name.clone());
            values.insert(
                "key_count".to_string(),
                key_count
                    .map(|count| count.to_string())
                    .unwrap_or_else(|| "-".to_string()),
            );

            ObjectsPanelRow {
                name: database_name.clone(),
                schema: None,
                object_type: "redis_database".to_string(),
                object_ref: Some(ObjectsPanelObjectRef::new("redis_database", database_name)),
                values,
                redis_database_index: Some(index),
                key_value_info: None,
            }
        })
        .collect();

    ObjectsPanelData { columns, rows }
}

impl RedisConnection {
    async fn configured_database_count(&self) -> Result<u16> {
        let count = match self.query("CONFIG GET databases", &[]).await {
            Ok(result) => {
                tracing::debug!("CONFIG GET databases returned {} rows", result.rows.len());

                // Redis CONFIG GET returns an array with [key, value] pairs
                // Our redis_value_to_rows converts this to rows with "key" and "value" columns
                // The second row (index 1) should have the count as the value
                let count = result
                    .rows
                    .iter()
                    .find_map(|row| {
                        // Try to get the value - it could be in different formats
                        // Format 1: key="databases", value="<count>"
                        let key = row.get_by_name("key").and_then(|v| v.as_str());
                        let value = row.get_by_name("value").and_then(|v| v.as_str());

                        tracing::debug!("Row: key={:?}, value={:?}", key, value);

                        if key == Some("databases") {
                            return value.and_then(|s| s.parse::<u16>().ok());
                        }

                        // Format 2: The value itself is the count (second element in array)
                        // Check if value is a number directly
                        if let Some(v) = value
                            && let Ok(n) = v.parse::<u16>()
                        {
                            return Some(n);
                        }

                        None
                    })
                    .unwrap_or(DEFAULT_DATABASE_COUNT);

                tracing::info!("Redis database count from config: {}", count);
                count
            }
            Err(e) => {
                let error_msg = e.to_string();
                // Check for authentication errors - these should be propagated, not silently ignored
                if error_msg.contains("NOAUTH") || error_msg.contains("Authentication") {
                    tracing::error!("Redis authentication error while listing databases: {}", e);
                    return Err(e);
                }
                // For other errors (like CONFIG being disabled), fall back to default
                tracing::warn!(
                    "Failed to get database count from CONFIG: {}, using default {}",
                    e,
                    DEFAULT_DATABASE_COUNT
                );
                DEFAULT_DATABASE_COUNT
            }
        };
        Ok(count)
    }

    /// Get element count for a key based on its type
    async fn get_key_element_count(&self, key: &str, key_type: KeyType) -> Result<i64> {
        let command = match key_type {
            KeyType::String => return Ok(1), // String is always 1 element
            KeyType::Hash => "HLEN",
            KeyType::List => "LLEN",
            KeyType::Set => "SCARD",
            KeyType::Zset => "ZCARD",
            KeyType::Stream => "XLEN",
            KeyType::None => return Ok(0),
        };

        let result = self
            .query_command(command, |command| {
                command.arg(key);
            })
            .await?;

        let count = result
            .rows
            .first()
            .and_then(|row| row.get_by_name("value"))
            .and_then(|v| match v {
                zqlz_core::Value::Int64(n) => Some(*n),
                zqlz_core::Value::String(s) => s.parse().ok(),
                _ => None,
            })
            .unwrap_or(0);

        Ok(count)
    }
}

/// Format TTL for display
fn format_ttl(ttl: i64) -> String {
    if ttl == -1 {
        "no expiry".to_string()
    } else if ttl == -2 {
        "key not found".to_string()
    } else if ttl < 60 {
        format!("{}s", ttl)
    } else if ttl < 3600 {
        format!("{}m {}s", ttl / 60, ttl % 60)
    } else if ttl < 86400 {
        format!("{}h {}m", ttl / 3600, (ttl % 3600) / 60)
    } else {
        format!("{}d {}h", ttl / 86400, (ttl % 86400) / 3600)
    }
}

/// Quote a key, field, member or value so the Redis console reads it back as one argument
fn quote_redis_argument(s: &str) -> String {
    format!("\"{}\"", escape_redis_string(s))
}

/// Render a reply row's value as a quoted command argument. Binary payloads have no
/// text form the console can replay, so they fail instead of becoming `""`.
fn ddl_argument(key: &str, row: Option<&zqlz_core::Row>) -> Result<String> {
    match row.and_then(|row| row.get_by_name("value")) {
        Some(zqlz_core::Value::Bytes(_)) => Err(ZqlzError::NotSupported(format!(
            "Key '{}' holds binary data that cannot be written as a Redis command",
            key
        ))),
        Some(zqlz_core::Value::String(value)) => Ok(quote_redis_argument(value)),
        Some(value) => Ok(quote_redis_argument(&value.to_string())),
        None => Err(ZqlzError::Driver(format!(
            "Key '{}' changed while generating its commands",
            key
        ))),
    }
}

/// Escape special characters in Redis string values
fn escape_redis_string(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
}

#[cfg(test)]
mod ddl_tests {
    use super::*;
    use zqlz_core::{Row, Value};

    fn value_row(value: Value) -> Row {
        Row::new(
            vec!["key".to_string(), "value".to_string()],
            vec![Value::Null, value],
        )
    }

    #[test]
    fn ddl_argument_quotes_text_and_rejects_binary() {
        let text = value_row(Value::String("first \"name\"#1".to_string()));
        assert_eq!(
            ddl_argument("k", Some(&text)).unwrap(),
            r##""first \"name\"#1""##
        );

        let binary = value_row(Value::Bytes(vec![0, 1]));
        assert!(ddl_argument("k", Some(&binary)).is_err());
    }
}
