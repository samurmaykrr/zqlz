use std::path::Path;

use rusqlite::backup::{Backup, StepResult};
use rusqlite::{Connection as RusqliteConnection, OpenFlags};
use zqlz_core::{Result, ZqlzError};

use crate::SqliteConnection;

fn failed(error: rusqlite::Error) -> ZqlzError {
    ZqlzError::Other(format!("Could not restore: {error}"))
}

fn pragma<T: rusqlite::types::FromSql>(conn: &RusqliteConnection, name: &str) -> Result<T> {
    conn.pragma_query_value(None, name, |row| row.get(0))
        .map_err(failed)
}

impl SqliteConnection {
    /// Replaces everything in the open database with the contents of `source`. Nothing
    /// changes unless all of it can be copied.
    pub fn restore(&self, source: &Path) -> Result<()> {
        let backup = RusqliteConnection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(failed)?;
        let health: String = backup
            .query_row("PRAGMA quick_check(1)", [], |row| row.get(0))
            .map_err(failed)?;
        if health != "ok" {
            return Err(ZqlzError::Other(format!(
                "Could not restore: the backup is damaged ({})",
                // The line before it only names the database.
                health.lines().next_back().unwrap_or_default()
            )));
        }

        let mut conn = self.conn.lock();
        if let Some(target) = conn.path().filter(|path| !path.is_empty())
            && let (Ok(target), Ok(source)) =
                (std::fs::canonicalize(target), std::fs::canonicalize(source))
            && target == source
        {
            return Err(ZqlzError::Other(
                "Choose a different file: this is the database itself".to_string(),
            ));
        }
        if !conn.is_autocommit() {
            return Err(ZqlzError::Other(
                "Commit or roll back the open transaction first".to_string(),
            ));
        }
        // The backup API copies pages underneath this setting.
        if pragma::<i64>(&conn, "query_only")? != 0 {
            return Err(ZqlzError::Other("Turn off Block writes first".to_string()));
        }

        let journal_mode: String = pragma(&conn, "journal_mode")?;
        // SQLite cannot change the page size of a database in WAL mode.
        let leave_wal = journal_mode == "wal"
            && pragma::<i64>(&conn, "page_size")? != pragma::<i64>(&backup, "page_size")?;
        if leave_wal {
            conn.pragma_update(None, "journal_mode", "delete")
                .map_err(failed)?;
        }
        let copied = copy(&backup, &mut conn);
        if leave_wal {
            conn.pragma_update(None, "journal_mode", "wal")
                .map_err(failed)?;
        }
        copied
    }
}

fn copy(from: &RusqliteConnection, to: &mut RusqliteConnection) -> Result<()> {
    let backup = Backup::new(from, to).map_err(failed)?;
    match backup.step(-1).map_err(failed)? {
        StepResult::Done => Ok(()),
        _ => Err(ZqlzError::Other(
            "Could not restore: another program is using the database".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zqlz_core::Connection;

    async fn run(connection: &SqliteConnection, statements: &[&str]) {
        for statement in statements {
            connection.execute(statement, &[]).await.expect(statement);
        }
    }

    async fn names(connection: &SqliteConnection) -> Vec<String> {
        connection
            .query("SELECT name FROM sqlite_schema ORDER BY name", &[])
            .await
            .expect("query")
            .rows
            .iter()
            .map(|row| crate::maintenance::text(row, 0))
            .collect()
    }

    #[tokio::test]
    async fn restore_replaces_the_contents_or_leaves_them_alone() {
        let directory = tempfile::tempdir().expect("temp directory");
        let file = |name: &str| directory.path().join(name);
        let open =
            |name: &str| SqliteConnection::open(file(name).to_str().expect("path")).expect("open");

        let live = open("live.db");
        run(&live, &["CREATE TABLE old (a)"]).await;
        std::fs::write(file("notes.txt"), "x".repeat(4096)).expect("write");
        for bad in ["notes.txt", "missing.db", "live.db"] {
            assert!(live.restore(&file(bad)).is_err(), "{bad}");
        }
        assert!(!file("missing.db").exists());
        let other = open("live.db");
        run(&other, &["BEGIN IMMEDIATE"]).await;
        run(&open("good.db"), &["CREATE TABLE new (a)"]).await;
        live.conn
            .lock()
            .busy_timeout(std::time::Duration::from_millis(10))
            .expect("timeout");
        assert!(live.restore(&file("good.db")).is_err(), "in use");
        run(&other, &["ROLLBACK"]).await;
        drop(other);
        assert_eq!(names(&live).await, ["old"]);

        run(&live, &["PRAGMA query_only = ON"]).await;
        assert!(live.restore(&file("good.db")).is_err(), "writes blocked");
        run(&live, &["PRAGMA query_only = OFF"]).await;

        live.restore(&file("good.db")).expect("restore");
        assert_eq!(names(&live).await, ["new"]);
        let conn = live.conn.lock();
        assert_eq!(
            pragma::<String>(&conn, "journal_mode").expect("mode"),
            "wal"
        );
    }

    #[tokio::test]
    async fn restore_accepts_another_page_size() {
        let directory = tempfile::tempdir().expect("temp directory");
        let small = directory.path().join("small.db");
        RusqliteConnection::open(&small)
            .expect("open")
            .execute_batch("PRAGMA page_size = 1024; CREATE TABLE new (a);")
            .expect("seed");
        let live_path = directory.path().join("live.db");
        let live = SqliteConnection::open(live_path.to_str().expect("path")).expect("open");
        run(&live, &["CREATE TABLE old (a)"]).await;
        live.restore(&small).expect("restore");
        assert_eq!(names(&live).await, ["new"]);
        let conn = live.conn.lock();
        assert_eq!(
            pragma::<String>(&conn, "journal_mode").expect("mode"),
            "wal"
        );
    }
}
