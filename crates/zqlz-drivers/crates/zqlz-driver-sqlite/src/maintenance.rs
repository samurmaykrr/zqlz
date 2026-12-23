//! Operations on the SQLite database file: size and space usage, health checks,
//! maintenance, backup and attached databases.
//!
//! These take any [`Connection`] rather than `SqliteConnection` because the app only
//! holds connections as trait objects. They block while SQLite works, so run them off
//! the UI thread.

use std::path::Path;

use zqlz_core::{Connection, Result, Row, Value, ZqlzError, format_byte_size};

const MAX_FOREIGN_KEY_PROBLEMS: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileInfo {
    /// `None` for an in-memory or temporary database.
    pub path: Option<String>,
    pub size_bytes: i64,
    /// Space held by free pages, which a vacuum gives back.
    pub free_bytes: i64,
    /// Size of the write-ahead log waiting to be written back.
    pub wal_bytes: i64,
    pub journal_mode: String,
    pub encoding: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectStorage {
    pub name: String,
    pub is_index: bool,
    /// Table an index belongs to; the object itself for a table.
    pub table: String,
    pub size_bytes: i64,
    pub unused_bytes: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckKind {
    /// Skips comparing indexes against their tables.
    Quick,
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceTask {
    Optimize,
    Vacuum,
    /// Gives free pages back without rewriting the file; needs incremental auto vacuum.
    ReclaimSpace,
    Reindex,
    Checkpoint,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachedDatabase {
    pub name: String,
    pub path: String,
}

/// Changes when the database is written to by anyone but this connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeToken {
    pub data: i64,
    pub schema: i64,
}

pub(crate) fn text(row: &Row, index: usize) -> String {
    row.get(index).map(ToString::to_string).unwrap_or_default()
}

pub(crate) fn integer(row: &Row, index: usize) -> i64 {
    row.get(index).and_then(Value::as_i64).unwrap_or(0)
}

async fn first_row(connection: &dyn Connection, sql: &str) -> Result<Row> {
    connection
        .query(sql, &[])
        .await?
        .rows
        .into_iter()
        .next()
        .ok_or_else(|| ZqlzError::Query(format!("No result from {sql}")))
}

async fn main_path(connection: &dyn Connection) -> Result<Option<String>> {
    let row = first_row(
        connection,
        "SELECT file FROM pragma_database_list WHERE name = 'main'",
    )
    .await?;
    Ok(Some(text(&row, 0)).filter(|path| !path.is_empty()))
}

pub async fn file_info(connection: &dyn Connection) -> Result<FileInfo> {
    let row = first_row(
        connection,
        "SELECT page_count * page_size, freelist_count * page_size, journal_mode, encoding
         FROM pragma_page_count, pragma_page_size, pragma_freelist_count,
              pragma_journal_mode, pragma_encoding",
    )
    .await?;
    let path = main_path(connection).await?;
    let wal_bytes = path
        .as_ref()
        .and_then(|path| std::fs::metadata(format!("{path}-wal")).ok())
        .map_or(0, |metadata| metadata.len() as i64);

    Ok(FileInfo {
        size_bytes: integer(&row, 0),
        free_bytes: integer(&row, 1),
        journal_mode: text(&row, 2),
        encoding: text(&row, 3),
        path,
        wal_bytes,
    })
}

/// Space used by each table and index, largest first. Reads every page of the file.
pub async fn storage(connection: &dyn Connection) -> Result<Vec<ObjectStorage>> {
    let result = connection
        .query(
            "SELECT usage.name, COALESCE(object.type = 'index', 0),
                    COALESCE(object.tbl_name, usage.name), usage.pgsize, usage.unused
             FROM dbstat AS usage
             LEFT JOIN sqlite_master AS object ON object.name = usage.name
             WHERE usage.aggregate = TRUE
             ORDER BY usage.pgsize DESC, usage.name",
            &[],
        )
        .await?;
    Ok(result
        .rows
        .iter()
        .map(|row| ObjectStorage {
            name: text(row, 0),
            is_index: integer(row, 1) != 0,
            table: text(row, 2),
            size_bytes: integer(row, 3),
            unused_bytes: integer(row, 4),
        })
        .collect())
}

/// Problems found in the database; empty when it is healthy.
pub async fn check(connection: &dyn Connection, kind: CheckKind) -> Result<Vec<String>> {
    let pragma = match kind {
        CheckKind::Quick => "PRAGMA quick_check",
        CheckKind::Full => "PRAGMA integrity_check",
    };
    let mut problems: Vec<String> = connection
        .query(pragma, &[])
        .await?
        .rows
        .iter()
        .flat_map(|row| text(row, 0).lines().map(str::to_string).collect::<Vec<_>>())
        // Heads each database's problems; this only checks one.
        .filter(|line| line != "ok" && !line.starts_with("***"))
        .collect();

    let foreign_keys = connection
        .query(
            &format!(
                "SELECT \"table\", rowid, parent FROM pragma_foreign_key_check
                 LIMIT {MAX_FOREIGN_KEY_PROBLEMS}"
            ),
            &[],
        )
        .await;
    match foreign_keys {
        Ok(result) => problems.extend(result.rows.iter().map(|row| {
            let (table, parent) = (text(row, 0), text(row, 2));
            // A WITHOUT ROWID table has no row number to report.
            match row.get(1).and_then(Value::as_i64) {
                Some(row_id) => {
                    format!("Row {row_id} of {table} refers to a missing row in {parent}")
                }
                None => format!("A row of {table} refers to a missing row in {parent}"),
            }
        })),
        // The schema itself is wrong: a foreign key points at columns that are not unique.
        Err(error) if error.to_string().contains("foreign key mismatch") => {
            problems.push(error.to_string())
        }
        Err(error) => return Err(error),
    }
    Ok(problems)
}

/// Runs one maintenance task and returns what it did.
pub async fn maintain(connection: &dyn Connection, task: MaintenanceTask) -> Result<String> {
    match task {
        MaintenanceTask::Optimize => {
            // 0x10000 looks at every table, not only those this connection has queried.
            connection.query("PRAGMA optimize(0x10002)", &[]).await?;
            Ok("Query statistics are up to date".to_string())
        }
        MaintenanceTask::Vacuum | MaintenanceTask::ReclaimSpace => {
            let before = file_info(connection).await?.size_bytes;
            let sql = match task {
                MaintenanceTask::Vacuum => "VACUUM",
                _ => "PRAGMA incremental_vacuum",
            };
            connection.query(sql, &[]).await?;
            let after = file_info(connection).await?.size_bytes;
            Ok(format!(
                "Freed {}",
                format_byte_size((before - after).max(0))
            ))
        }
        MaintenanceTask::Reindex => {
            connection.execute("REINDEX", &[]).await?;
            Ok("Indexes rebuilt".to_string())
        }
        MaintenanceTask::Checkpoint => {
            let row = first_row(connection, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
            if integer(&row, 0) != 0 {
                return Err(ZqlzError::Other(
                    "Another connection is using the write-ahead log".to_string(),
                ));
            }
            if integer(&row, 1) < 0 {
                return Err(ZqlzError::Other(
                    "This database does not use a write-ahead log".to_string(),
                ));
            }
            Ok("Write-ahead log written to the database".to_string())
        }
    }
}

/// Rebuilds one index, or every index of a table.
pub async fn reindex(connection: &dyn Connection, name: &str) -> Result<String> {
    let quoted = connection.quote_identifier(name);
    connection
        .execute(&format!("REINDEX main.{quoted}"), &[])
        .await?;
    Ok(format!("Rebuilt {name}"))
}

/// Updates the query statistics of one index, or of a table and its indexes.
pub async fn analyze(connection: &dyn Connection, name: &str) -> Result<String> {
    let quoted = connection.quote_identifier(name);
    connection
        .execute(&format!("ANALYZE main.{quoted}"), &[])
        .await?;
    Ok(format!("Updated statistics for {name}"))
}

/// Writes a consistent copy of the live database to `destination`, replacing an
/// existing file only once the copy is complete.
pub async fn backup(connection: &dyn Connection, destination: &Path) -> Result<()> {
    if let Some(source) = main_path(connection).await?
        && let (Ok(source), Ok(target)) = (
            std::fs::canonicalize(source),
            std::fs::canonicalize(destination),
        )
        && source == target
    {
        return Err(ZqlzError::Other(
            "Choose a different file: this is the database itself".to_string(),
        ));
    }
    let write_block = first_row(connection, "PRAGMA query_only").await?;
    if integer(&write_block, 0) != 0 {
        return Err(ZqlzError::Other(
            "Turn off Block writes first: SQLite counts a backup as a write".to_string(),
        ));
    }
    let sibling = |suffix: &str| {
        let mut path = destination.as_os_str().to_os_string();
        path.push(suffix);
        std::path::PathBuf::from(path)
    };
    // SQLite would replay a leftover journal into the new file.
    if ["-wal", "-journal"]
        .into_iter()
        .any(|suffix| sibling(suffix).exists())
    {
        return Err(ZqlzError::Other(format!(
            "{} is open in another program",
            destination.display()
        )));
    }

    let partial = sibling(&format!(".{}.partial", uuid::Uuid::new_v4()));
    let Some(partial_text) = partial.to_str() else {
        return Err(ZqlzError::Other(
            "The file name is not valid Unicode".to_string(),
        ));
    };
    let copied = match connection
        .execute("VACUUM INTO ?", &[Value::String(partial_text.to_string())])
        .await
    {
        Ok(_) => std::fs::rename(&partial, destination).map_err(ZqlzError::from),
        Err(error) => Err(error),
    };
    if copied.is_err()
        && let Err(error) = std::fs::remove_file(&partial)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %partial.display(), %error, "could not delete unfinished backup");
    }
    copied
}

pub async fn attached_databases(connection: &dyn Connection) -> Result<Vec<AttachedDatabase>> {
    let result = connection
        .query(
            "SELECT name, file FROM pragma_database_list WHERE name NOT IN ('main', 'temp')",
            &[],
        )
        .await?;
    Ok(result
        .rows
        .iter()
        .map(|row| AttachedDatabase {
            name: text(row, 0),
            path: text(row, 1),
        })
        .collect())
}

/// Attaches the database at `path` under a name taken from its file name, and returns
/// that name.
pub async fn attach(connection: &dyn Connection, path: &Path) -> Result<String> {
    let Some(path_text) = path.to_str() else {
        return Err(ZqlzError::Other(
            "The file name is not valid Unicode".to_string(),
        ));
    };
    let used: Vec<String> = connection
        .query("SELECT name FROM pragma_database_list", &[])
        .await?
        .rows
        .iter()
        .map(|row| text(row, 0))
        .collect();
    let name = attachment_name(path, &used);
    connection
        .execute(
            "ATTACH DATABASE ? AS ?",
            &[
                Value::String(path_text.to_string()),
                Value::String(name.clone()),
            ],
        )
        .await?;

    // SQLite accepts any file here and only reports a bad one when it is first read.
    let quoted = connection.quote_identifier(&name);
    if let Err(error) = connection
        .query(
            &format!("SELECT 1 FROM {quoted}.sqlite_master LIMIT 1"),
            &[],
        )
        .await
    {
        detach(connection, &name).await?;
        return Err(error);
    }
    Ok(name)
}

pub async fn detach(connection: &dyn Connection, name: &str) -> Result<()> {
    connection
        .execute("DETACH DATABASE ?", &[Value::String(name.to_string())])
        .await?;
    Ok(())
}

/// A name that can be typed without quotes and is not taken yet.
fn attachment_name(path: &Path, used: &[String]) -> String {
    let stem = path
        .file_stem()
        .map(|stem| stem.to_string_lossy().to_string())
        .unwrap_or_default();
    let mut base: String = stem
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
        .collect();
    if !base.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_') {
        base.insert_str(0, "db_");
    }
    let taken = |name: &str| {
        ["main", "temp"]
            .into_iter()
            .chain(used.iter().map(String::as_str))
            .any(|other| other.eq_ignore_ascii_case(name))
    };
    let mut name = base.clone();
    let mut number = 2;
    while taken(&name) {
        name = format!("{base}_{number}");
        number += 1;
    }
    name
}

pub async fn change_token(connection: &dyn Connection) -> Result<ChangeToken> {
    let row = first_row(
        connection,
        "SELECT data_version, schema_version FROM pragma_data_version, pragma_schema_version",
    )
    .await?;
    Ok(ChangeToken {
        data: integer(&row, 0),
        schema: integer(&row, 1),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteConnection;

    struct TempDirectory(std::path::PathBuf);

    impl TempDirectory {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("zqlz-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&path).expect("create temp directory");
            Self(path)
        }

        fn file(&self, name: &str) -> std::path::PathBuf {
            self.0.join(name)
        }

        fn open(&self, name: &str) -> SqliteConnection {
            SqliteConnection::open(self.file(name).to_str().expect("path")).expect("open")
        }
    }

    impl Drop for TempDirectory {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                eprintln!("could not delete {}: {error}", self.0.display());
            }
        }
    }

    async fn run(connection: &SqliteConnection, statements: &[&str]) {
        for statement in statements {
            connection.execute(statement, &[]).await.expect(statement);
        }
    }

    const SEED: &[&str] = &[
        "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
        "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id), body BLOB)",
        "CREATE INDEX child_parent ON child(parent_id)",
        "INSERT INTO parent VALUES (1)",
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500)
         INSERT INTO child (parent_id, body) SELECT 1, randomblob(500) FROM n",
    ];

    #[tokio::test]
    async fn check_reports_rows_that_break_a_foreign_key() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        run(&connection, SEED).await;
        assert!(
            check(&connection, CheckKind::Full)
                .await
                .expect("check")
                .is_empty()
        );

        run(
            &connection,
            &[
                "PRAGMA foreign_keys = OFF",
                "INSERT INTO child (id, parent_id) VALUES (9000, 42)",
            ],
        )
        .await;
        assert_eq!(
            check(&connection, CheckKind::Quick).await.expect("check"),
            ["Row 9000 of child refers to a missing row in parent"]
        );
    }

    #[tokio::test]
    async fn check_lists_damage_one_line_each() {
        let directory = TempDirectory::new();
        let connection = directory.open("app.db");
        run(&connection, SEED).await;
        run(&connection, &["PRAGMA wal_checkpoint(TRUNCATE)"]).await;
        drop(connection);
        let path = directory.file("app.db");
        let mut bytes = std::fs::read(&path).expect("read");
        bytes
            .get_mut(4096 * 3 + 20..4096 * 3 + 2000)
            .expect("fourth page")
            .fill(0xff);
        std::fs::write(&path, bytes).expect("write");

        let damaged = directory.open("app.db");
        let problems = check(&damaged, CheckKind::Full).await.expect("check");
        assert!(!problems.is_empty());
        assert!(
            problems
                .iter()
                .all(|problem| !problem.contains('\n') && !problem.starts_with("***")),
            "{problems:?}"
        );
    }

    #[tokio::test]
    async fn check_reports_a_foreign_key_that_cannot_work() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        run(
            &connection,
            &[
                "CREATE TABLE parent (name TEXT)",
                "CREATE TABLE child (name TEXT REFERENCES parent(name))",
                "PRAGMA foreign_keys = OFF",
                "INSERT INTO child VALUES ('a')",
            ],
        )
        .await;
        let problems = check(&connection, CheckKind::Quick).await.expect("check");
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("mismatch"), "{problems:?}");
    }

    #[tokio::test]
    async fn maintenance_frees_space_and_empties_the_log() {
        let directory = TempDirectory::new();
        let connection = directory.open("app.db");
        run(&connection, SEED).await;
        assert!(file_info(&connection).await.expect("info").wal_bytes > 0);

        maintain(&connection, MaintenanceTask::Checkpoint)
            .await
            .expect("checkpoint");
        assert_eq!(file_info(&connection).await.expect("info").wal_bytes, 0);

        run(&connection, &["DELETE FROM child"]).await;
        let before = file_info(&connection).await.expect("info");
        assert!(before.free_bytes > 0);
        maintain(&connection, MaintenanceTask::Vacuum)
            .await
            .expect("vacuum");
        let after = file_info(&connection).await.expect("info");
        assert_eq!(after.free_bytes, 0);
        assert!(after.size_bytes < before.size_bytes);

        for task in [MaintenanceTask::Optimize, MaintenanceTask::Reindex] {
            maintain(&connection, task).await.expect("maintain");
        }
        for name in ["child", "child_parent"] {
            reindex(&connection, name).await.expect("reindex");
            analyze(&connection, name).await.expect("analyze");
        }

        run(&connection, &["PRAGMA auto_vacuum = 2", "VACUUM"]).await;
        run(&connection, SEED.get(4..).expect("rows")).await;
        run(&connection, &["DELETE FROM child"]).await;
        assert!(file_info(&connection).await.expect("info").free_bytes > 0);
        maintain(&connection, MaintenanceTask::ReclaimSpace)
            .await
            .expect("reclaim");
        assert_eq!(file_info(&connection).await.expect("info").free_bytes, 0);
    }

    #[tokio::test]
    async fn storage_lists_tables_and_their_indexes_by_size() {
        let connection = SqliteConnection::open(":memory:").expect("open");
        run(&connection, SEED).await;
        let objects = storage(&connection).await.expect("storage");
        assert_eq!(objects[0].name, "child");
        let index = objects
            .iter()
            .find(|object| object.name == "child_parent")
            .expect("index listed");
        assert!(index.is_index);
        assert_eq!(index.table, "child");
    }

    #[tokio::test]
    async fn backup_copies_the_database_and_never_overwrites_itself() {
        let directory = TempDirectory::new();
        let connection = directory.open("app.db");
        run(&connection, SEED).await;

        let copy = directory.file("copy.db");
        std::fs::write(&copy, "old backup").expect("write old backup");
        backup(&connection, &copy).await.expect("backup");
        let rows = directory
            .open("copy.db")
            .query("SELECT COUNT(*) FROM child", &[])
            .await
            .expect("read backup");
        assert_eq!(integer(&rows.rows[0], 0), 500);

        assert!(
            backup(&connection, &directory.file("app.db"))
                .await
                .is_err()
        );

        let mut options = crate::SqliteOpenOptions::new(
            directory.file("app.db").to_str().expect("path").to_string(),
        );
        options.open_mode = crate::SqliteOpenMode::ReadOnly;
        let read_only = SqliteConnection::open_with_options(options).expect("open read-only");
        backup(&read_only, &directory.file("copy-2.db"))
            .await
            .expect("a read-only connection can be backed up");

        run(&connection, &["PRAGMA query_only = ON"]).await;
        let blocked = backup(&connection, &copy).await.expect_err("blocked");
        assert!(blocked.to_string().contains("Block writes"), "{blocked}");
        let leftovers = std::fs::read_dir(&directory.0)
            .expect("list")
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".partial"))
            .count();
        assert_eq!(leftovers, 0);
    }

    #[tokio::test]
    async fn attached_databases_can_be_queried_until_detached() {
        let directory = TempDirectory::new();
        run(&directory.open("2024 archive.db"), SEED).await;
        let connection = SqliteConnection::open(":memory:").expect("open");

        let path = directory.file("2024 archive.db");
        let name = attach(&connection, &path).await.expect("attach");
        assert_eq!(name, "db_2024_archive");
        connection
            .query("SELECT * FROM db_2024_archive.child", &[])
            .await
            .expect("query attached");
        assert_eq!(
            attach(&connection, &path).await.expect("attach again"),
            "db_2024_archive_2"
        );

        detach(&connection, "db_2024_archive_2")
            .await
            .expect("detach");
        let names: Vec<String> = attached_databases(&connection)
            .await
            .expect("list")
            .into_iter()
            .map(|database| database.name)
            .collect();
        assert_eq!(names, ["db_2024_archive"]);

        let not_a_database = directory.file("notes.db");
        std::fs::write(&not_a_database, "x".repeat(4096)).expect("write");
        assert!(attach(&connection, &not_a_database).await.is_err());
        assert_eq!(
            attached_databases(&connection).await.expect("list").len(),
            1
        );
    }

    #[tokio::test]
    async fn change_token_moves_only_for_outside_writes() {
        let directory = TempDirectory::new();
        let connection = directory.open("app.db");
        run(&connection, SEED).await;
        let start = change_token(&connection).await.expect("token");

        run(&connection, &["INSERT INTO parent VALUES (2)"]).await;
        assert_eq!(change_token(&connection).await.expect("token"), start);

        let outside = directory.open("app.db");
        run(&outside, &["INSERT INTO parent VALUES (3)"]).await;
        let written = change_token(&connection).await.expect("token");
        assert_ne!(written.data, start.data);
        assert_eq!(written.schema, start.schema);

        run(&outside, &["CREATE TABLE extra (id)"]).await;
        let altered = change_token(&connection).await.expect("token");
        assert_ne!(altered.schema, start.schema);
    }
}
