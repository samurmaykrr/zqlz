use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use rusqlite::Connection as RusqliteConnection;
use rusqlite::DatabaseName;
use rusqlite::types::ValueRef;
use zqlz_core::{Result, ZqlzError};

use crate::SqliteConnection;

struct SchemaObject {
    kind: String,
    name: String,
    table: String,
    sql: String,
}

fn failed(error: impl std::fmt::Display) -> ZqlzError {
    ZqlzError::Other(format!("Could not dump: {error}"))
}

fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// A statement ending in a `--` comment would swallow its own terminator.
fn statement(sql: &str) -> String {
    let ends_in_comment = sql
        .lines()
        .next_back()
        .is_some_and(|line| line.contains("--"));
    format!("{sql}{};", if ends_in_comment { "\n" } else { "" })
}

impl SqliteConnection {
    /// Writes SQL that rebuilds the whole database to `destination`, replacing an existing
    /// file only once the dump is complete.
    pub fn dump_sql(&self, destination: &Path) -> Result<()> {
        let mut partial = destination.as_os_str().to_os_string();
        partial.push(format!(".{}.partial", uuid::Uuid::new_v4()));
        let partial = PathBuf::from(partial);

        let write = || -> Result<()> {
            let mut writer = BufWriter::new(std::fs::File::create(&partial)?);
            self.write_dump(&mut writer)?;
            let file = writer.into_inner().map_err(failed)?;
            file.sync_all()?;
            Ok(std::fs::rename(&partial, destination)?)
        };
        let written = write();
        if written.is_err()
            && let Err(error) = std::fs::remove_file(&partial)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %partial.display(), %error, "could not delete unfinished dump");
        }
        written
    }

    fn write_dump(&self, writer: &mut impl Write) -> Result<()> {
        let conn = self.conn.lock();
        // Reads one moment of the database even while other programs write to it, and
        // works whether or not a transaction is already open.
        conn.execute_batch("SAVEPOINT zqlz_dump").map_err(failed)?;
        let written = write_database(&conn, writer);
        let released = conn.execute_batch("RELEASE zqlz_dump").map_err(failed);
        written.and(released)
    }
}

fn write_database(conn: &RusqliteConnection, writer: &mut impl Write) -> Result<()> {
    let objects = conn
        .prepare(
            "SELECT type, name, tbl_name, sql FROM main.sqlite_schema
             WHERE sql IS NOT NULL ORDER BY rowid",
        )
        .and_then(|mut query| {
            query
                .query_map([], |row| {
                    Ok(SchemaObject {
                        kind: row.get(0)?,
                        name: row.get(1)?,
                        table: row.get(2)?,
                        sql: row.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(failed)?;
    let is_table = |object: &&SchemaObject| object.kind == "table";
    let is_virtual = |object: &SchemaObject| {
        object
            .sql
            .get(..20)
            .is_some_and(|start| start.eq_ignore_ascii_case("CREATE VIRTUAL TABLE"))
    };
    let has_virtual = objects.iter().any(is_virtual);

    writeln!(writer, "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;")?;
    if has_virtual {
        writeln!(writer, "PRAGMA writable_schema=ON;")?;
    }
    for object in objects.iter().filter(is_table) {
        if object.name.starts_with("sqlite_") {
            continue;
        }
        if is_virtual(object) {
            // Creating it would also create the tables that hold its contents, which
            // are dumped as ordinary tables.
            writeln!(
                writer,
                "INSERT INTO sqlite_schema(type,name,tbl_name,rootpage,sql) VALUES('table',{},{},0,{});",
                literal(&object.name),
                literal(&object.table),
                literal(&object.sql)
            )?;
            continue;
        }
        writeln!(writer, "{}", statement(&object.sql))?;
        write_rows(conn, &object.name, writer)?;
    }
    if objects
        .iter()
        .any(|object| object.name == "sqlite_sequence")
    {
        writeln!(writer, "DELETE FROM sqlite_sequence;")?;
        write_rows(conn, "sqlite_sequence", writer)?;
    }
    for object in objects.iter().filter(|object| !is_table(object)) {
        writeln!(writer, "{}", statement(&object.sql))?;
    }
    for pragma in ["user_version", "application_id"] {
        let value: i64 = conn
            .pragma_query_value(None, pragma, |row| row.get(0))
            .map_err(failed)?;
        if value != 0 {
            writeln!(writer, "PRAGMA {pragma}={value};")?;
        }
    }
    writeln!(writer, "COMMIT;")?;
    if has_virtual {
        // Also makes the connection notice the virtual tables.
        writeln!(writer, "PRAGMA writable_schema=RESET;")?;
    }
    Ok(())
}

fn uses_implicit_rowid(
    conn: &RusqliteConnection,
    table: &str,
    has_primary_key: bool,
) -> rusqlite::Result<bool> {
    let mut is_rowid_table = false;
    conn.pragma(Some(DatabaseName::Main), "table_list", table, |row| {
        is_rowid_table = row.get::<_, String>("type")? == "table" && !row.get::<_, bool>("wr")?;
        Ok(())
    })?;
    if !is_rowid_table || !has_primary_key {
        return Ok(is_rowid_table);
    }

    // SQLite creates a primary-key index only when the key does not alias the rowid.
    let mut has_primary_key_index = false;
    conn.pragma(Some(DatabaseName::Main), "index_list", table, |row| {
        has_primary_key_index |= row.get::<_, String>("origin")? == "pk";
        Ok(())
    })?;
    Ok(has_primary_key_index)
}

fn write_rows(conn: &RusqliteConnection, table: &str, writer: &mut impl Write) -> Result<()> {
    let columns = conn
        .prepare("SELECT name, hidden, pk FROM pragma_table_xinfo(?, 'main') ORDER BY cid")
        .and_then(|mut query| {
            query
                .query_map([table], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, bool>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(failed)?;
    let mut names = Vec::new();
    if table != "sqlite_sequence"
        && let Some(alias) = ["rowid", "_rowid_", "oid"].into_iter().find(|alias| {
            !columns
                .iter()
                .any(|(name, _, _)| name.eq_ignore_ascii_case(alias))
        })
        && uses_implicit_rowid(conn, table, columns.iter().any(|(_, _, pk)| *pk)).map_err(failed)?
    {
        names.push(identifier(alias));
    }
    // Generated columns shadow rowid aliases but cannot be inserted.
    names.extend(
        columns
            .iter()
            .filter(|(_, hidden, _)| !hidden)
            .map(|(name, _, _)| identifier(name)),
    );
    let values: Vec<String> = names
        .iter()
        .map(|name| {
            // quote() stops at a NUL character.
            format!(
                "CASE WHEN typeof({name})='text' AND instr({name},char(0)) \
                 THEN 'CAST(x'''||hex({name})||''' AS TEXT)' ELSE quote({name}) END"
            )
        })
        .collect();
    let insert = format!(
        "INSERT INTO {}({}) VALUES",
        identifier(table),
        names.join(",")
    );

    let mut query = conn
        .prepare(&format!(
            "SELECT {} FROM main.{}",
            values.join(","),
            identifier(table)
        ))
        .map_err(failed)?;
    let mut rows = query.query([]).map_err(failed)?;
    while let Some(row) = rows.next().map_err(failed)? {
        writer.write_all(insert.as_bytes())?;
        for index in 0..values.len() {
            writer.write_all(if index == 0 { b"(" } else { b"," })?;
            match row.get_ref(index).map_err(failed)? {
                ValueRef::Text(value) => writer.write_all(value)?,
                other => return Err(failed(format!("unexpected {} value", other.data_type()))),
            }
        }
        writer.write_all(b");\n")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEED: &str = r#"
        PRAGMA foreign_keys = OFF;
        PRAGMA user_version = 7;
        CREATE TABLE "odd ""name" (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            "select" TEXT DEFAULT 'a;b',
            doubled INTEGER GENERATED ALWAYS AS (id * 2) STORED,
            body BLOB, ratio REAL -- trailing
        ) -- end;
        ;
        INSERT INTO "odd ""name"("select", body, ratio) VALUES
            ('it''s; -- é', x'00ff', 0.1),
            (CAST(x'610062' AS TEXT), NULL, 1e308),
            ('line
break', x'', -0.0);
        DELETE FROM "odd ""name" WHERE id = 3;
        CREATE TABLE child (a REFERENCES parent(id), b);
        INSERT INTO child VALUES (1, 9007199254740993);
        CREATE TABLE parent (id INTEGER PRIMARY KEY);
        INSERT INTO parent VALUES (1);
        CREATE TABLE keyed (k TEXT PRIMARY KEY, v) WITHOUT ROWID;
        INSERT INTO keyed VALUES ('x', NULL);
        CREATE UNIQUE INDEX child_b ON child(b) WHERE b > 0;
        CREATE VIEW joined AS SELECT * FROM child JOIN parent ON a = id;
        CREATE TABLE log (what);
        CREATE TRIGGER noted AFTER INSERT ON child BEGIN INSERT INTO log VALUES (new.b); END;
        CREATE VIRTUAL TABLE docs USING fts5(title);
        INSERT INTO docs VALUES ('hello world');
        ANALYZE;
    "#;

    #[test]
    fn a_dump_preserves_implicit_rowids() {
        let directory = tempfile::tempdir().expect("temp directory");
        let source = SqliteConnection::open(":memory:").expect("open");
        source
            .conn
            .lock()
            .execute_batch(
                "
                CREATE TABLE ordinary (value TEXT);
                INSERT INTO ordinary(rowid, value) VALUES (1, 'first'), (5, 'second'), (10, 'third');
                CREATE TABLE empty (value TEXT);
                CREATE TABLE pragma_table_list (RoWiD TEXT);
                INSERT INTO pragma_table_list(_rowid_, RoWiD) VALUES (11, 'named');
                CREATE TABLE shadowed (RoWiD TEXT, _RoWiD_ TEXT GENERATED ALWAYS AS (RoWiD));
                INSERT INTO shadowed(oid, RoWiD) VALUES (12, 'named');
                CREATE TABLE all_shadowed (rowid TEXT, _rowid_ TEXT, oid TEXT);
                INSERT INTO all_shadowed VALUES ('a', 'b', 'c');
                CREATE TABLE keyed (id INTEGER PRIMARY KEY, value TEXT);
                INSERT INTO keyed VALUES (23, 'alias');
                CREATE TABLE without_rowid (id INTEGER PRIMARY KEY, value TEXT) WITHOUT ROWID;
                INSERT INTO without_rowid VALUES (24, 'no rowid');
                CREATE TABLE pragma_index_list (id INT PRIMARY KEY);
                INSERT INTO pragma_index_list(rowid, id) VALUES (30, 2);
                CREATE TABLE composite_key (id INTEGER, part INTEGER, PRIMARY KEY (id, part));
                INSERT INTO composite_key(rowid, id, part) VALUES (40, 2, 3);
                CREATE TABLE text_key (id TEXT PRIMARY KEY);
                INSERT INTO text_key(rowid, id) VALUES (50, 'text');
                CREATE TABLE descending_key (id INTEGER PRIMARY KEY DESC);
                INSERT INTO descending_key(rowid, id) VALUES (60, 2);
                ",
            )
            .expect("seed");
        let path = directory.path().join("dump.sql");
        source.dump_sql(&path).expect("dump");
        let dump = std::fs::read_to_string(&path).expect("read");

        let copy = SqliteConnection::open(":memory:").expect("open");
        let copy = copy.conn.lock();
        copy.execute_batch(&dump).expect("restore");
        let source = source.conn.lock();
        for (sql, expected) in [
            (
                "SELECT group_concat(rowid || ':' || value) FROM
                 (SELECT rowid, value FROM ordinary ORDER BY rowid)",
                "1:first,5:second,10:third",
            ),
            ("SELECT CAST(count(*) AS TEXT) FROM empty", "0"),
            (
                "SELECT _rowid_ || ':' || rowid FROM pragma_table_list",
                "11:named",
            ),
            (
                "SELECT oid || ':' || rowid || ':' || _rowid_ FROM shadowed",
                "12:named:named",
            ),
            ("SELECT rowid || _rowid_ || oid FROM all_shadowed", "abc"),
            ("SELECT rowid || ':' || value FROM keyed", "23:alias"),
            (
                "SELECT id || ':' || value FROM without_rowid",
                "24:no rowid",
            ),
            ("SELECT rowid || ':' || id FROM pragma_index_list", "30:2"),
            (
                "SELECT rowid || ':' || id || ':' || part FROM composite_key",
                "40:2:3",
            ),
            ("SELECT rowid || ':' || id FROM text_key", "50:text"),
            ("SELECT rowid || ':' || id FROM descending_key", "60:2"),
        ] {
            let value = |conn: &RusqliteConnection| {
                conn.query_row(sql, [], |row| row.get::<_, String>(0))
                    .expect(sql)
            };
            assert_eq!(value(&source), expected, "source: {sql}");
            assert_eq!(value(&copy), expected, "restored: {sql}");
        }
        assert!(dump.contains(r#"INSERT INTO "keyed"("id","value") VALUES(23,'alias');"#));
        assert!(
            dump.contains(r#"INSERT INTO "without_rowid"("id","value") VALUES(24,'no rowid');"#)
        );
        assert!(dump.contains(
            r#"INSERT INTO "all_shadowed"("rowid","_rowid_","oid") VALUES('a','b','c');"#
        ));
    }

    #[test]
    fn a_dump_keeps_the_destination_when_rowid_metadata_cannot_be_read() {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

        let directory = tempfile::tempdir().expect("temp directory");
        let source = SqliteConnection::open(":memory:").expect("open");
        {
            let conn = source.conn.lock();
            conn.execute_batch("CREATE TABLE items (value);")
                .expect("seed");
            conn.authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Pragma {
                    pragma_name: "table_list",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }));
        }
        let path = directory.path().join("dump.sql");
        std::fs::write(&path, "old").expect("write");
        let error = source.dump_sql(&path).expect_err("metadata is unavailable");
        assert!(error.to_string().contains("not authorized"), "{error}");
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "old");
        assert_eq!(
            std::fs::read_dir(directory.path()).expect("list").count(),
            1
        );
    }

    #[test]
    fn a_dump_rebuilds_the_same_database() {
        let directory = tempfile::tempdir().expect("temp directory");
        let source = SqliteConnection::open(":memory:").expect("open");
        source.conn.lock().execute_batch(SEED).expect("seed");
        let path = directory.path().join("dump.sql");
        std::fs::write(&path, "old").expect("write");
        source.dump_sql(&path).expect("dump");
        let dump = std::fs::read_to_string(&path).expect("read");
        assert_eq!(
            std::fs::read_dir(directory.path()).expect("list").count(),
            1,
            "no partial file is left"
        );

        let copy = SqliteConnection::open(":memory:").expect("open");
        copy.conn.lock().execute_batch(&dump).expect(&dump);
        let again = directory.path().join("again.sql");
        copy.dump_sql(&again).expect("dump the copy");
        assert_eq!(
            std::fs::read_to_string(&again).expect("read"),
            dump,
            "dumping the copy gives the same SQL"
        );

        let conn = copy.conn.lock();
        let value = |sql: &str| -> String {
            conn.query_row(&format!("SELECT CAST(({sql}) AS TEXT)"), [], |row| {
                row.get(0)
            })
            .expect(sql)
        };
        for (sql, expected) in [
            (
                "SELECT hex(\"select\") FROM \"odd \"\"name\" WHERE id = 2",
                "610062",
            ),
            ("SELECT doubled FROM \"odd \"\"name\" WHERE id = 2", "4"),
            ("SELECT seq FROM sqlite_sequence", "3"),
            ("SELECT b FROM joined", "9007199254740993"),
            ("SELECT COUNT(*) FROM log", "0"),
            (
                "SELECT title FROM docs WHERE docs MATCH 'world'",
                "hello world",
            ),
            ("SELECT user_version FROM pragma_user_version", "7"),
        ] {
            assert_eq!(value(sql), expected, "{sql}");
        }
        assert_eq!(
            value("SELECT integrity_check FROM pragma_integrity_check"),
            "ok"
        );
    }
}
