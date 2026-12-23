//! SQLite settings (PRAGMAs) and what the bundled engine was built with.

use zqlz_core::{Connection, Result, ZqlzError};

use crate::SqliteConnection;
use crate::maintenance::text;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingKind {
    Switch,
    Number,
    /// `(value as SQLite reports it, label)` pairs.
    Choice(&'static [(&'static str, &'static str)]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingScope {
    /// Stored in the database file.
    File,
    /// Lasts until this connection closes.
    Connection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Setting {
    /// [`TIME_LIMIT`] is the one name that is not a PRAGMA.
    pub pragma: &'static str,
    pub label: &'static str,
    pub kind: SettingKind,
    pub scope: SettingScope,
}

const fn file(pragma: &'static str, label: &'static str, kind: SettingKind) -> Setting {
    Setting {
        pragma,
        label,
        kind,
        scope: SettingScope::File,
    }
}

const fn connection(pragma: &'static str, label: &'static str, kind: SettingKind) -> Setting {
    Setting {
        pragma,
        label,
        kind,
        scope: SettingScope::Connection,
    }
}

const TIME_LIMIT: &str = "time_limit";

/// Only these can be written, so no PRAGMA name ever comes from user input.
pub const SETTINGS: &[Setting] = &[
    file(
        "journal_mode",
        "Journal mode",
        SettingKind::Choice(&[
            ("wal", "WAL"),
            ("delete", "Delete"),
            ("truncate", "Truncate"),
            ("persist", "Persist"),
        ]),
    ),
    file(
        "auto_vacuum",
        "Auto vacuum",
        SettingKind::Choice(&[("0", "None"), ("1", "Full"), ("2", "Incremental")]),
    ),
    file("user_version", "User version", SettingKind::Number),
    file("application_id", "Application ID", SettingKind::Number),
    connection(
        TIME_LIMIT,
        "Query time limit (seconds)",
        SettingKind::Number,
    ),
    connection("foreign_keys", "Foreign keys", SettingKind::Switch),
    connection("query_only", "Block writes", SettingKind::Switch),
    connection(
        "ignore_check_constraints",
        "Ignore CHECK constraints",
        SettingKind::Switch,
    ),
    connection(
        "recursive_triggers",
        "Recursive triggers",
        SettingKind::Switch,
    ),
    connection("trusted_schema", "Trusted schema", SettingKind::Switch),
    connection("secure_delete", "Secure delete", SettingKind::Switch),
    connection("cell_size_check", "Cell size check", SettingKind::Switch),
    connection(
        "case_sensitive_like",
        "Case-sensitive LIKE",
        SettingKind::Switch,
    ),
    connection(
        "reverse_unordered_selects",
        "Reverse unordered results",
        SettingKind::Switch,
    ),
    connection(
        "synchronous",
        "Synchronous",
        SettingKind::Choice(&[("0", "Off"), ("1", "Normal"), ("2", "Full"), ("3", "Extra")]),
    ),
    connection(
        "locking_mode",
        "Locking mode",
        SettingKind::Choice(&[("normal", "Normal"), ("exclusive", "Exclusive")]),
    ),
    connection(
        "temp_store",
        "Temporary storage",
        SettingKind::Choice(&[("0", "Default"), ("1", "File"), ("2", "Memory")]),
    ),
    connection("busy_timeout", "Busy timeout (ms)", SettingKind::Number),
    connection("cache_size", "Cache size", SettingKind::Number),
    connection("mmap_size", "Memory map (bytes)", SettingKind::Number),
    connection(
        "wal_autocheckpoint",
        "WAL auto-checkpoint (pages)",
        SettingKind::Number,
    ),
    connection(
        "journal_size_limit",
        "Journal size limit (bytes)",
        SettingKind::Number,
    ),
    connection("max_page_count", "Maximum pages", SettingKind::Number),
    connection(
        "analysis_limit",
        "Analysis limit (rows)",
        SettingKind::Number,
    ),
    connection("threads", "Worker threads", SettingKind::Number),
];

/// Current value, as SQLite reports it. A pragma with no value reads as an empty string.
pub async fn read_setting(connection: &dyn Connection, setting: &Setting) -> Result<String> {
    let sql = match setting.pragma {
        TIME_LIMIT => return Ok(SqliteConnection::of(connection)?.time_limit().to_string()),
        // The one PRAGMA here that cannot be read.
        "case_sensitive_like" => "SELECT 'a' NOT LIKE 'A'".to_string(),
        pragma => format!("PRAGMA {pragma}"),
    };
    let result = connection.query(&sql, &[]).await?;
    Ok(result
        .rows
        .first()
        .map(|row| text(row, 0))
        .unwrap_or_default())
}

/// Sets `setting` and returns the value SQLite ended up with, which may differ for a
/// number SQLite clamps.
pub async fn write_setting(
    connection: &dyn Connection,
    setting: &Setting,
    value: &str,
) -> Result<String> {
    let value = value.trim();
    let is_valid = match setting.kind {
        SettingKind::Switch => matches!(value, "0" | "1"),
        SettingKind::Number => value.parse::<i64>().is_ok(),
        SettingKind::Choice(choices) => choices.iter().any(|(choice, _)| *choice == value),
    };
    if !is_valid {
        return Err(ZqlzError::Other(match setting.kind {
            SettingKind::Number => format!("{} needs a whole number", setting.label),
            _ => format!("{} cannot be set to {value}", setting.label),
        }));
    }

    if setting.pragma == TIME_LIMIT {
        let seconds = value
            .parse()
            .map_err(|_| ZqlzError::Other(format!("{} cannot be negative", setting.label)))?;
        SqliteConnection::of(connection)?.set_time_limit(seconds);
    } else {
        connection
            .query(&format!("PRAGMA {} = {value}", setting.pragma), &[])
            .await?;
    }
    if setting.pragma == "auto_vacuum" {
        // The page layout only changes when the file is rewritten.
        connection.execute("VACUUM", &[]).await?;
    }

    let actual = read_setting(connection, setting).await?;
    let applied = match setting.kind {
        SettingKind::Number => true,
        SettingKind::Switch => (actual != "0") == (value != "0"),
        SettingKind::Choice(_) => actual == value,
    };
    if applied {
        Ok(actual)
    } else {
        Err(ZqlzError::Other(format!(
            "SQLite did not change {}. A transaction or another connection may be in the way",
            setting.label
        )))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineInfo {
    pub version: String,
    pub source: String,
    pub compile_options: Vec<String>,
    pub modules: Vec<String>,
    pub functions: Vec<String>,
    pub collations: Vec<String>,
    pub limits: Vec<(&'static str, i32)>,
}

pub async fn engine_info(connection: &dyn Connection) -> Result<EngineInfo> {
    let mut lists = Vec::with_capacity(6);
    for sql in [
        "SELECT sqlite_version()",
        "SELECT sqlite_source_id()",
        "SELECT compile_options FROM pragma_compile_options ORDER BY 1",
        // Every PRAGMA this connection has read as a table shows up here too.
        "SELECT DISTINCT name FROM pragma_module_list
         WHERE name NOT LIKE 'pragma\\_%' ESCAPE '\\' ORDER BY 1",
        "SELECT DISTINCT name FROM pragma_function_list ORDER BY 1",
        "SELECT DISTINCT name FROM pragma_collation_list ORDER BY 1",
    ] {
        let result = connection.query(sql, &[]).await?;
        lists.push(result.rows.iter().map(|row| text(row, 0)).collect());
    }
    let mut lists = lists.into_iter();
    let mut next = || -> Vec<String> { lists.next().unwrap_or_default() };
    Ok(EngineInfo {
        version: next().into_iter().next().unwrap_or_default(),
        source: next().into_iter().next().unwrap_or_default(),
        compile_options: next(),
        modules: next(),
        functions: next(),
        collations: next(),
        limits: SqliteConnection::of(connection)?.limits(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn every_setting_can_be_read_and_written_back() {
        let path = std::env::temp_dir().join(format!("zqlz-{}.db", uuid::Uuid::new_v4()));
        let connection = SqliteConnection::open(path.to_str().expect("path")).expect("open");
        for setting in SETTINGS {
            let value = read_setting(&connection, setting).await.expect("read");
            assert!(!value.is_empty(), "{} has no value", setting.pragma);
            if let SettingKind::Choice(choices) = setting.kind {
                assert!(
                    choices.iter().any(|(choice, _)| *choice == value),
                    "{} is {value}, which is not offered",
                    setting.pragma
                );
            }
            write_setting(&connection, setting, &value)
                .await
                .unwrap_or_else(|error| panic!("{}: {error}", setting.pragma));
        }

        let setting = |pragma: &str| {
            SETTINGS
                .iter()
                .find(|setting| setting.pragma == pragma)
                .expect("known setting")
        };
        for (pragma, value) in [
            ("journal_mode", "delete"),
            ("auto_vacuum", "2"),
            ("user_version", "7"),
            ("secure_delete", "1"),
            ("case_sensitive_like", "1"),
            ("time_limit", "30"),
            ("query_only", "1"),
        ] {
            let actual = write_setting(&connection, setting(pragma), value)
                .await
                .unwrap_or_else(|error| panic!("{pragma}: {error}"));
            assert_eq!(actual, value, "{pragma}");
        }
        assert!(
            connection.execute("CREATE TABLE t (a)", &[]).await.is_err(),
            "query_only blocks writes"
        );

        for (pragma, value) in [
            ("user_version", "1; DROP TABLE t"),
            ("journal_mode", "off"),
            ("foreign_keys", "maybe"),
            ("time_limit", "-1"),
        ] {
            assert!(
                write_setting(&connection, setting(pragma), value)
                    .await
                    .is_err(),
                "{pragma} accepted {value}"
            );
        }
        drop(connection);
        for suffix in ["", "-wal", "-shm", "-journal"] {
            if let Err(error) = std::fs::remove_file(format!("{}{suffix}", path.display()))
                && error.kind() != std::io::ErrorKind::NotFound
            {
                eprintln!("could not delete test database: {error}");
            }
        }
    }

    #[tokio::test]
    async fn a_change_sqlite_ignores_is_an_error() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        connection.execute("BEGIN", &[]).await.expect("begin");
        let foreign_keys = SETTINGS
            .iter()
            .find(|setting| setting.pragma == "foreign_keys")
            .expect("foreign_keys");
        assert!(write_setting(&connection, foreign_keys, "0").await.is_err());
    }

    #[tokio::test]
    async fn engine_info_lists_the_bundled_extensions() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        let engine = engine_info(&connection).await.expect("engine info");
        assert!(engine.version.starts_with("3."));
        assert!(engine.modules.iter().any(|module| module == "fts5"));
        assert!(
            engine
                .functions
                .iter()
                .any(|function| function == "json_extract")
        );
        assert!(
            engine
                .collations
                .iter()
                .any(|collation| collation == "NOCASE")
        );
        assert!(!engine.compile_options.is_empty());
    }
}
