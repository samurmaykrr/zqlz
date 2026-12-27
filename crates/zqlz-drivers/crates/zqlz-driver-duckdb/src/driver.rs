//! DuckDB driver implementation

use std::borrow::Cow;
use std::sync::Arc;

use async_trait::async_trait;
use duckdb::{AccessMode, Config};
use parking_lot::Mutex;
use zqlz_core::{
    Connection, ConnectionConfig, ConnectionField, ConnectionFieldOption, ConnectionFieldSchema,
    DatabaseDriver, DialectBundle, DialectInfo, DriverCapabilities, ObjectKindSupport,
    READ_ONLY_SESSION_PARAM, Result, ZqlzError,
};

use crate::connection::{DuckDbConnection, duckdb_error};
use crate::instances::{Instance, Opening, connect, is_open};
use crate::names::{literal, quote};

/// Object kinds the catalog can list. Macros are DuckDB's functions; it has no procedures and
/// no materialized views.
pub(crate) const OBJECT_KINDS: ObjectKindSupport = ObjectKindSupport {
    tables: true,
    views: true,
    functions: true,
    triggers: true,
    sequences: true,
    types: true,
    extensions: true,
    ..ObjectKindSupport::NONE
};

const MEMORY: &str = ":memory:";

/// DuckDB database driver
///
/// DuckDB is an embeddable analytical database designed for OLAP workloads.
/// It can run in-memory (`:memory:`) or persist data to a file.
pub struct DuckDbDriver;

impl DuckDbDriver {
    /// Create a new DuckDB driver instance
    pub fn new() -> Self {
        tracing::debug!("DuckDB driver initialized");
        Self
    }
}

impl Default for DuckDbDriver {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DatabaseDriver for DuckDbDriver {
    fn id(&self) -> &'static str {
        "duckdb"
    }

    fn name(&self) -> &'static str {
        "duckdb"
    }

    fn display_name(&self) -> &'static str {
        "DuckDB"
    }

    fn version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    fn default_port(&self) -> Option<u16> {
        // DuckDB is file-based, no network port
        None
    }

    fn icon_name(&self) -> &'static str {
        "duckdb"
    }

    fn dialect_info(&self) -> DialectInfo {
        crate::dialect::duckdb_dialect()
    }

    fn dialect_bundle(&self) -> Option<&'static DialectBundle> {
        Some(crate::dialect::bundle())
    }

    fn capabilities(&self) -> DriverCapabilities {
        DriverCapabilities {
            supports_transactions: true,
            supports_savepoints: false, // Not implemented by DuckDB
            supports_prepared_statements: true,
            supports_multiple_statements: true,
            supports_returning: true,
            supports_upsert: true, // INSERT OR REPLACE / ON CONFLICT / MERGE
            supports_window_functions: true,
            supports_cte: true,
            supports_json: true,
            supports_full_text_search: true, // Full-text search extension
            supports_stored_procedures: false, // No stored procedures in DuckDB
            supports_schemas: true,
            supports_multiple_databases: true, // ATTACH DATABASE
            supports_streaming: true,
            supports_cancellation: true,
            supports_explain: true,
            supports_foreign_keys: true,
            supports_views: true,
            supports_triggers: true, // Since DuckDB 2.0
            supports_ssl: false,     // File-based, no SSL
            max_identifier_length: None,
            max_parameters: None, // No hard limit
        }
    }

    fn object_kinds(&self) -> ObjectKindSupport {
        OBJECT_KINDS
    }

    fn default_schema_name(&self) -> Option<&'static str> {
        Some("main")
    }

    #[tracing::instrument(skip_all)]
    async fn connect(&self, config: &ConnectionConfig) -> Result<Arc<dyn Connection>> {
        let options = OpenOptions::from_config(config)?;
        tracing::debug!("connecting to DuckDB");
        let (connection, instance) = options.open()?;
        Ok(Arc::new(DuckDbConnection::open(
            connection,
            options.path,
            instance,
            options.read_only || options.read_only_session,
        )))
    }

    #[tracing::instrument(skip_all)]
    async fn test_connection(&self, config: &ConnectionConfig) -> Result<()> {
        tracing::debug!("testing DuckDB connection");
        let conn = self.connect(config).await?;
        conn.query("SELECT 1", &[]).await?;
        Ok(())
    }

    fn build_connection_string(&self, config: &ConnectionConfig) -> String {
        database_path(config)
    }

    fn connection_string_help(&self) -> &'static str {
        "Path to database file (e.g., /path/to/db.duckdb) or :memory: for in-memory database"
    }

    fn connection_field_schema(&self) -> ConnectionFieldSchema {
        let advanced = "advanced";
        ConnectionFieldSchema {
            title: Cow::Borrowed("DuckDB Connection"),
            fields: vec![
                ConnectionField::file_path("path", "Database File")
                    .placeholder("/path/to/database.duckdb")
                    .with_extensions(vec!["duckdb", "ddb", "db"])
                    .required()
                    .help_text("Use :memory: for an in-memory database"),
                ConnectionField::password("encryption_key", "Encryption Key")
                    .help_text("Only for an encrypted database, or to encrypt a new one"),
                ConnectionField::select(
                    "access_mode",
                    "Access",
                    vec![
                        ConnectionFieldOption::new("automatic", "Read and write"),
                        ConnectionFieldOption::new("read_only", "Read only"),
                    ],
                )
                .default_value("automatic")
                .help_text("A read-only file can be open in several programs at once"),
                ConnectionField::text("attach", "Attach Databases")
                    .placeholder("sales=/data/sales.duckdb, sqlite:/data/app.db")
                    .help_text(
                        "Other databases to open, separated by commas. Write name=path to name \
                         one, and start the path with sqlite:, postgres:, mysql: or ducklake: \
                         for another system",
                    )
                    .tab(advanced),
                ConnectionField::text("extensions", "Extensions")
                    .placeholder("httpfs, spatial, h3@community")
                    .help_text("Installed if needed, then loaded, each time you connect")
                    .tab(advanced),
                ConnectionField::select(
                    "storage_version",
                    "New File Format",
                    vec![
                        ConnectionFieldOption::new("", "Newest (DuckDB 2.0)"),
                        ConnectionFieldOption::new("v1.5.0", "DuckDB 1.5 and later"),
                        ConnectionFieldOption::new("v1.4.0", "DuckDB 1.4 and later"),
                        ConnectionFieldOption::new("v1.3.0", "DuckDB 1.3 and later"),
                        ConnectionFieldOption::new("v1.2.0", "DuckDB 1.2 and later"),
                        ConnectionFieldOption::new("v1.0.0", "DuckDB 1.0 and later"),
                    ],
                )
                .help_text("Which DuckDB versions can open a file that this connection creates")
                .tab(advanced),
                ConnectionField::number("threads", "Threads")
                    .placeholder("One for each CPU core")
                    .tab(advanced),
                ConnectionField::text("memory_limit", "Memory Limit")
                    .placeholder("8GB")
                    .help_text("80% of the computer's memory when empty")
                    .tab(advanced),
                ConnectionField::text("temp_directory", "Temporary Folder")
                    .placeholder("/path/to/folder")
                    .help_text("Where queries larger than memory are written")
                    .tab(advanced),
                ConnectionField::boolean("external_access", "Allow files and network")
                    .default_value("true")
                    .help_text(
                        "When off, queries cannot read or write other files, attach databases, \
                         or load extensions",
                    )
                    .tab(advanced),
                ConnectionField::boolean("unsigned_extensions", "Allow unsigned extensions")
                    .default_value("false")
                    .help_text("Unsigned extensions run any code they contain")
                    .tab(advanced),
                ConnectionField::text("init_commands", "Startup SQL")
                    .placeholder("SET TimeZone = 'UTC'")
                    .help_text("Runs each time you connect")
                    .tab(advanced),
            ],
        }
    }
}

fn database_path(config: &ConnectionConfig) -> String {
    ["database", "path"]
        .into_iter()
        .filter_map(|key| config.get_string(key))
        .find(|path| !path.trim().is_empty())
        .unwrap_or_else(|| MEMORY.to_string())
}

/// `~/` is written by people and expanded by shells, not by DuckDB.
fn expand_home(path: &str) -> Result<String> {
    let Some(rest) = path.strip_prefix("~/").or_else(|| path.strip_prefix("~\\")) else {
        return Ok(path.to_string());
    };
    let home = std::env::home_dir()
        .ok_or_else(|| ZqlzError::Configuration("Unable to determine home directory".into()))?;
    Ok(home.join(rest).to_string_lossy().into_owned())
}

/// How a connection is opened, read from its saved settings.
#[derive(Debug, Default)]
struct OpenOptions {
    path: String,
    read_only: bool,
    /// Refuse writes on this connection, though the file may be open for writing.
    read_only_session: bool,
    encryption_key: Option<String>,
    storage_version: Option<String>,
    threads: Option<i64>,
    memory_limit: Option<String>,
    temp_directory: Option<String>,
    no_external_access: bool,
    unsigned_extensions: bool,
    extensions: Vec<String>,
    attach: Vec<String>,
    init_commands: Option<String>,
}

impl OpenOptions {
    fn from_config(config: &ConnectionConfig) -> Result<Self> {
        let given = |key: &str| {
            config
                .get_string(key)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let list = |key: &str| {
            given(key)
                .map(|value| {
                    value
                        .split([',', '\n'])
                        .map(|item| item.trim().to_string())
                        .filter(|item| !item.is_empty())
                        .collect()
                })
                .unwrap_or_default()
        };
        let is_true = |key: &str| given(key).is_some_and(|value| value == "true");
        let read_only = match given("access_mode").as_deref() {
            None | Some("automatic" | "read_write") => false,
            Some("read_only") => true,
            Some(other) => {
                return Err(ZqlzError::Configuration(format!(
                    "Unknown DuckDB access mode: {other}"
                )));
            }
        };
        Ok(Self {
            path: expand_home(database_path(config).trim())?,
            read_only,
            read_only_session: is_true(READ_ONLY_SESSION_PARAM),
            encryption_key: given("encryption_key"),
            storage_version: given("storage_version"),
            threads: given("threads")
                .map(|threads| {
                    threads.parse().map_err(|_| {
                        ZqlzError::Configuration(format!("Threads must be a number: {threads}"))
                    })
                })
                .transpose()?,
            memory_limit: given("memory_limit"),
            temp_directory: given("temp_directory")
                .map(|path| expand_home(&path))
                .transpose()?,
            no_external_access: given("external_access").is_some_and(|value| value == "false"),
            unsigned_extensions: is_true("unsigned_extensions"),
            extensions: list("extensions"),
            attach: list("attach"),
            init_commands: given("init_commands"),
        })
    }

    fn open(&self) -> Result<(duckdb::Connection, Option<Arc<Instance>>)> {
        if self.path == MEMORY {
            let connection = duckdb::Connection::open_in_memory_with_flags(self.config(false)?)
                .map_err(duckdb_error)?;
            self.set_up(&connection)?;
            self.start(&connection)?;
            return Ok((connection, None));
        }

        let opening = |read_only| Opening {
            path: &self.path,
            read_only,
            encryption_key: self.encryption_key.as_deref(),
        };
        let exists = std::fs::exists(&self.path).unwrap_or(true);
        let (connection, instance) = if self.read_only_session && !exists {
            // Not opened for writing, which would create it.
            connect(&opening(true), || self.open_file(true))?
        } else {
            match connect(&opening(self.read_only), || self.open_file(self.read_only)) {
                // Another program may be reading it, or its folder may not be writable.
                Err(_) if self.read_only_session && !self.read_only => {
                    connect(&opening(true), || self.open_file(true))?
                }
                opened => opened?,
            }
        };
        if self.encryption_key.is_some() {
            connection
                .execute_batch(&format!("USE {}", quote(&database_name(&self.path))))
                .map_err(duckdb_error)?;
        }

        let wanted = self
            .extensions
            .iter()
            .chain(&self.attach)
            .cloned()
            .collect();
        let mut done = instance.setup.lock();
        if done.as_ref() != Some(&wanted) {
            self.set_up(&connection)?;
            *done = Some(wanted);
        }
        drop(done);
        self.start(&connection)?;
        Ok((connection, Some(instance)))
    }

    fn open_file(&self, read_only: bool) -> Result<duckdb::Connection> {
        let Some(key) = &self.encryption_key else {
            return duckdb::Connection::open_with_flags(&self.path, self.config(read_only)?)
                .map_err(duckdb_error);
        };
        // Only ATTACH takes a key.
        let connection = duckdb::Connection::open_in_memory_with_flags(self.config(false)?)
            .map_err(duckdb_error)?;
        if !read_only {
            // DuckDB writes encrypted files only with this extension's OpenSSL. It would fetch it
            // itself, but hides why that failed.
            load_extension(&connection, "httpfs", "")
                .map_err(|error| named("Encryption needs the httpfs extension", error))?;
        }
        let mut options = vec![format!("ENCRYPTION_KEY {}", literal(key))];
        if read_only {
            options.push("READ_ONLY".to_string());
        }
        let name = quote(&database_name(&self.path));
        connection
            .execute_batch(&format!(
                "ATTACH {} AS {name} ({}); USE {name}; DETACH memory;",
                literal(&self.path),
                options.join(", ")
            ))
            .map_err(duckdb_error)?;
        Ok(connection)
    }

    /// Loads and attaches what every connection of the instance then shares.
    fn set_up(&self, connection: &duckdb::Connection) -> Result<()> {
        for extension in &self.extensions {
            let (name, source) = match extension.split_once('@') {
                Some((name, repository)) if repository.starts_with("http") => {
                    (name, format!(" FROM {}", literal(repository)))
                }
                Some((name, repository)) => (name, format!(" FROM {}", quote(repository))),
                None => (extension.as_str(), String::new()),
            };
            load_extension(connection, name, &source)
                .map_err(|error| named(&format!("Extension {extension}"), error))?;
        }
        for database in &self.attach {
            let (_, source) = attached(database)?;
            if is_open(&source) {
                return Err(ZqlzError::Connection(format!(
                    "{source} is already open in another connection, and opening it twice could \
                     damage it. Close that connection, or attach the file there."
                )));
            }
            connection
                .execute_batch(&attach_statement(database, self.read_only)?)
                .map_err(|error| named(&format!("Attaching {database}"), error))?;
        }
        Ok(())
    }

    fn start(&self, connection: &duckdb::Connection) -> Result<()> {
        if let Some(commands) = &self.init_commands {
            connection
                .execute_batch(commands)
                .map_err(|error| named("Startup SQL", error))?;
        }
        if self.no_external_access {
            // Last, because extensions and attached files need it. It cannot be turned on again.
            connection
                .execute_batch("SET enable_external_access = false")
                .map_err(duckdb_error)?;
        }
        Ok(())
    }

    fn config(&self, read_only: bool) -> Result<Config> {
        let config = || -> duckdb::Result<Config> {
            let mut config = Config::default();
            if read_only {
                config = config.access_mode(AccessMode::ReadOnly)?;
            }
            if let Some(threads) = self.threads {
                config = config.threads(threads)?;
            }
            if let Some(limit) = &self.memory_limit {
                config = config.max_memory(limit)?;
            }
            if let Some(directory) = &self.temp_directory {
                config = config.with("temp_directory", directory)?;
            }
            if let Some(version) = &self.storage_version {
                config = config.with("storage_compatibility_version", version)?;
            }
            if self.unsigned_extensions {
                config = config.allow_unsigned_extensions()?;
            }
            Ok(config)
        };
        config().map_err(|error| ZqlzError::Configuration(error.to_string()))
    }
}

/// Loads an extension, installing it first if needed. One at a time, because two connections
/// writing the same extension file get in each other's way on Windows.
pub(crate) fn load_extension(
    connection: &duckdb::Connection,
    name: &str,
    source: &str,
) -> duckdb::Result<()> {
    static INSTALLING: Mutex<()> = Mutex::new(());
    let _installing = INSTALLING.lock();
    let name = quote(name);
    // Loading first keeps an installed extension usable offline.
    connection
        .execute_batch(&format!("LOAD {name}"))
        .or_else(|_| connection.execute_batch(&format!("INSTALL {name}{source}; LOAD {name};")))
}

fn named(what: &str, error: duckdb::Error) -> ZqlzError {
    ZqlzError::Connection(format!("{what}: {error}"))
}

/// The name DuckDB gives a file's database: the file name up to its first dot.
fn database_name(path: &str) -> String {
    let file = path.rsplit(['/', '\\']).next().unwrap_or(path);
    let name = file.split('.').next().unwrap_or(file);
    if name.is_empty() { "database" } else { name }.to_string()
}

/// Reads `name=path`, or only the path. A path may start with the system it belongs to,
/// `sqlite:…`.
fn attached(database: &str) -> Result<(Option<&str>, String)> {
    let (name, source) = match database.split_once('=') {
        Some((name, source))
            if !name.trim().is_empty()
                && name
                    .trim()
                    .chars()
                    .all(|c| c.is_alphanumeric() || c == '_' || c == '-') =>
        {
            (Some(name.trim()), source.trim())
        }
        _ => (None, database.trim()),
    };
    if source.is_empty() {
        return Err(ZqlzError::Configuration(format!(
            "Attached database {database} has no path"
        )));
    }
    Ok((name, expand_home(source)?))
}

fn attach_statement(database: &str, read_only: bool) -> Result<String> {
    let (name, source) = attached(database)?;
    let name = name
        .map(|name| format!(" AS {}", quote(name)))
        .unwrap_or_default();
    let options = if read_only { " (READ_ONLY)" } else { "" };
    Ok(format!(
        "ATTACH IF NOT EXISTS {}{name}{options}",
        literal(&source)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attached_databases_take_an_optional_name() {
        let statement = |text| attach_statement(text, false).expect(text);
        assert_eq!(
            statement("sales=/data/s's.duckdb"),
            "ATTACH IF NOT EXISTS '/data/s''s.duckdb' AS \"sales\""
        );
        assert_eq!(
            statement("sqlite:/data/app.db"),
            "ATTACH IF NOT EXISTS 'sqlite:/data/app.db'"
        );
        // The equals sign belongs to the connection text, not to a name.
        assert_eq!(
            statement("postgres:dbname=app host=db"),
            "ATTACH IF NOT EXISTS 'postgres:dbname=app host=db'"
        );
        assert!(attach_statement("sales=", false).is_err());
    }

    #[test]
    fn an_encrypted_file_is_named_as_duckdb_names_it() {
        assert_eq!(database_name("/data/my.sales.duckdb"), "my");
        assert_eq!(database_name("C:\\data\\sales.db"), "sales");
    }
}
