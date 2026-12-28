//! End-to-end checks of `zqlz --standalone query` against a throwaway SQLite
//! database, run with a private home directory so the real storage is never touched.
// Blocking on the CLI binary is the point of these tests; no UI thread to stall.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Sandbox {
    home: PathBuf,
}

impl Sandbox {
    fn new() -> Self {
        let home = std::env::temp_dir().join(format!("zqlz-cli-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&home).unwrap();
        let sandbox = Self { home };
        let db = sandbox.home.join("test.sqlite");
        let added = sandbox.run(&[
            "connections",
            "add",
            "--name",
            "t",
            "--driver",
            "sqlite",
            "--path",
            db.to_str().unwrap(),
        ]);
        assert!(added.status.success(), "{}", text(&added.stderr));
        sandbox
    }

    fn run(&self, args: &[&str]) -> Output {
        self.run_with_store(args, None)
    }

    /// `store` sets ZQLZ_CREDENTIAL_STORE; tests never use the keychain.
    fn run_with_store(&self, args: &[&str], store: Option<&str>) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_zqlz"));
        command.env_remove("ZQLZ_CREDENTIAL_STORE");
        if let Some(store) = store {
            command.env("ZQLZ_CREDENTIAL_STORE", store);
        }
        command
            .env("HOME", &self.home)
            .env("USERPROFILE", &self.home)
            .env_remove("ZQLZ_IPC_SOCKET")
            .arg("--standalone")
            .args(args)
            .output()
            .unwrap()
    }

    /// Stores the Agent Access level exactly as the app does.
    fn set_access(&self, level: &str) {
        self.set_access_for("t", level);
    }

    fn set_access_for(&self, connection: &str, level: &str) {
        let id = self.connection_id(connection);
        self.set_setting(&format!("agent_access:{id}"), level);
    }

    fn storage(&self) -> zqlz_internal_storage::rusqlite::Connection {
        zqlz_internal_storage::rusqlite::Connection::open(self.home.join(".config/zqlz/storage.db"))
            .unwrap()
    }

    fn connection_id(&self, connection: &str) -> String {
        self.storage()
            .query_row(
                "SELECT id FROM connections WHERE name = ?1",
                [connection],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// Stores an app setting exactly as the app does.
    fn set_setting(&self, key: &str, value: &str) {
        let db = self.storage();
        db.execute(
            "CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT)",
            [],
        )
        .unwrap();
        db.execute(
            "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?1, ?2, '')",
            [key, value],
        )
        .unwrap();
    }

    fn query(&self, extra: &[&str], sql: &str) -> Output {
        let mut args = vec!["query", "-c", "t"];
        args.extend_from_slice(extra);
        args.push(sql);
        self.run(&args)
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        remove(&self.home);
    }
}

fn remove(path: &Path) {
    let _ = std::fs::remove_dir_all(path);
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn a_failing_statement_stops_the_run_and_exits_non_zero() {
    let sandbox = Sandbox::new();
    let out = sandbox.query(
        &[],
        "SELECT 1 AS one; SELECT * FROM no_such_table; SELECT 3 AS three",
    );

    assert_eq!(out.status.code(), Some(1));
    let stdout = text(&out.stdout);
    assert!(stdout.contains("one"), "{stdout}");
    assert!(
        stdout.contains("Error:") && stdout.contains("no_such_table"),
        "{stdout}"
    );
    assert!(stdout.contains("Skipped: SELECT 3 AS three"), "{stdout}");
    assert!(
        !stdout.contains("three  ") && !stdout.contains("│ 3"),
        "{stdout}"
    );
}

#[test]
fn continue_on_error_runs_the_rest_but_still_exits_non_zero() {
    let sandbox = Sandbox::new();
    let out = sandbox.query(
        &["--continue-on-error"],
        "SELECT 1 AS one; SELECT * FROM no_such_table; SELECT 3 AS three",
    );

    assert_eq!(out.status.code(), Some(1));
    let stdout = text(&out.stdout);
    assert!(stdout.contains("three"), "{stdout}");
    assert!(!stdout.contains("Skipped"), "{stdout}");
}

#[test]
fn a_clean_run_exits_zero_and_json_is_one_object_per_statement() {
    let sandbox = Sandbox::new();
    let out = sandbox.query(
        &["-f", "json"],
        "SELECT NULL AS a, 'NULL' AS b; SELECT 2 AS c",
    );

    assert!(out.status.success(), "{}", text(&out.stderr));
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(parsed[0]["rows"][0]["a"], serde_json::Value::Null);
    assert_eq!(parsed[0]["rows"][0]["b"], "NULL");
    assert_eq!(parsed[1]["rows"][0]["c"], 2);
    assert_eq!(parsed[1]["skipped"], false);
}

#[test]
fn json_reports_skipped_statements() {
    let sandbox = Sandbox::new();
    let out = sandbox.query(&["-f", "json"], "SELECT * FROM no_such_table; SELECT 2");

    assert_eq!(out.status.code(), Some(1));
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(parsed[0]["error"].is_string());
    assert_eq!(parsed[1]["skipped"], true);
}

#[test]
fn single_transaction_rolls_back_when_a_statement_fails() {
    let sandbox = Sandbox::new();
    sandbox.set_access("auto");
    let out = sandbox.query(
        &["--single-transaction"],
        "CREATE TABLE tx (id INT); INSERT INTO tx VALUES (1); SELECT * FROM no_such_table",
    );
    assert_eq!(out.status.code(), Some(1));

    let out = sandbox.query(&[], "SELECT * FROM tx");
    assert_eq!(
        out.status.code(),
        Some(1),
        "the table must not have survived"
    );
}

#[test]
fn single_transaction_exits_non_zero_when_the_commit_fails() {
    let sandbox = Sandbox::new();
    sandbox.set_access("auto");
    let out = sandbox.query(
        &[],
        "CREATE TABLE parent (id INTEGER PRIMARY KEY); CREATE TABLE child \
         (parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
    );
    assert!(out.status.success(), "{}", text(&out.stderr));

    let out = sandbox.query(
        &["-f", "json", "--single-transaction"],
        "INSERT INTO child VALUES (42)",
    );
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stderr));
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(parsed[1]["sql"], "COMMIT", "{parsed}");
    assert!(
        parsed[1]["error"]
            .as_str()
            .is_some_and(|error| error.contains("FOREIGN KEY")),
        "{parsed}"
    );
    assert_eq!(parsed[0]["warnings"], serde_json::json!([]), "{parsed}");

    let out = sandbox.query(&["-f", "json"], "SELECT COUNT(*) AS n FROM child");
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(parsed[0]["rows"][0]["n"], 0, "{parsed}");

    let out = sandbox.query(
        &["--single-transaction"],
        "INSERT INTO parent VALUES (1); INSERT INTO child VALUES (1)",
    );
    assert!(out.status.success(), "{}", text(&out.stdout));
    let out = sandbox.query(&["-f", "json"], "SELECT COUNT(*) AS n FROM child");
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(parsed[0]["rows"][0]["n"], 1, "{parsed}");
}

#[test]
fn a_read_in_a_single_transaction_keeps_the_read_only_guard() {
    let sandbox = Sandbox::new();
    sandbox.set_access("read_only");
    for flags in [&[][..], &["--single-transaction"][..]] {
        let mut arguments = vec!["-f", "json"];
        arguments.extend(flags);
        let out = sandbox.query(&arguments, "SELECT query_only FROM pragma_query_only");
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert!(
            text(&out.stdout).contains('1'),
            "{flags:?}: {}",
            text(&out.stdout)
        );
    }
}

#[test]
fn agent_access_governs_the_cli_like_it_governs_mcp() {
    let sandbox = Sandbox::new();
    let refused = |out: &Output, needle: &str| {
        assert_eq!(out.status.code(), Some(1), "{}", text(&out.stdout));
        assert!(text(&out.stderr).contains(needle), "{}", text(&out.stderr));
    };

    // Ask Before Writes is the default: no GUI to ask, so writes are refused.
    let out = sandbox.query(&[], "SELECT 1; CREATE TABLE t (id INT)");
    refused(&out, "need approval in ZQLZ");
    assert!(sandbox.query(&[], "SELECT 1 AS one").status.success());

    sandbox.set_access("read_only");
    refused(&sandbox.query(&[], "CREATE TABLE t (id INT)"), "read-only");
    assert!(sandbox.query(&[], "SELECT 1 AS one").status.success());

    sandbox.set_access("auto");
    let out = sandbox.query(&[], "CREATE TABLE t (id INT); INSERT INTO t VALUES (1)");
    assert!(out.status.success(), "{}", text(&out.stderr));
    refused(
        &sandbox.query(&[], "DELETE FROM t"),
        "needs approval in ZQLZ",
    );
    refused(
        &sandbox.query(&["--continue-on-error"], "SELECT 1; DROP TABLE t"),
        "needs approval in ZQLZ",
    );
    refused(&sandbox.query(&[], "SET ROLE admin"), "not one");

    // The CLI's session is its own: transaction control runs, and one left open is rolled back.
    let out = sandbox.query(&[], "BEGIN; INSERT INTO t VALUES (2); COMMIT");
    assert!(out.status.success(), "{}", text(&out.stderr));
    let out = sandbox.query(&["-f", "json"], "BEGIN; INSERT INTO t VALUES (3)");
    assert!(out.status.success(), "{}", text(&out.stderr));
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        parsed[1]["warnings"][0]
            .as_str()
            .is_some_and(|warning| warning.contains("rolled it back")),
        "{parsed}"
    );
    let out = sandbox.query(&["-f", "json"], "SELECT COUNT(*) AS n FROM t");
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(parsed[0]["rows"][0]["n"], 2, "{parsed}");

    sandbox.set_access("off");
    refused(&sandbox.query(&[], "SELECT 1"), "hidden from agents");
    refused(
        &sandbox.run(&["schema", "-c", "t", "tables"]),
        "hidden from agents",
    );
    let listed = sandbox.run(&["connections", "list"]);
    assert!(listed.status.success());
    let listed = text(&listed.stdout);
    assert!(
        listed.contains('t') && listed.contains("hidden from agents"),
        "{listed}"
    );
    assert!(
        !listed.contains("test.sqlite") && !listed.contains("sqlite"),
        "{listed}"
    );
    for args in [&["connections", "show", "t"][..], &["connect", "t"]] {
        let out = sandbox.run(args);
        refused(&out, "hidden from agents");
        assert!(!text(&out.stdout).contains("test.sqlite"), "{args:?}");
    }
}

#[test]
fn history_tsv_keeps_each_entry_on_one_line() {
    let sandbox = Sandbox::new();
    let db = sandbox.storage();
    db.execute_batch(
        "CREATE TABLE query_history (id TEXT PRIMARY KEY, connection_id TEXT,
         query_text TEXT NOT NULL, executed_at TEXT NOT NULL, duration_ms INTEGER,
         row_count INTEGER, success INTEGER NOT NULL, error TEXT, source TEXT);
         INSERT INTO query_history (id, query_text, executed_at, row_count, success)
         VALUES ('00000000-0000-0000-0000-000000000001', 'SELECT 1', '2026-12-01T00:00:00Z', 1, 1);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO query_history (id, query_text, executed_at, success, error, source)
         VALUES ('00000000-0000-0000-0000-000000000002', ?1, '2026-12-02T00:00:00Z', 0, ?2, ?3)",
        [
            "SELECT\n\tmissing\r\nFROM t",
            "error\r\nnear\tmissing",
            "source\\name",
        ],
    )
    .unwrap();

    let out = sandbox.run(&["history", "list", "-f", "tsv"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        concat!(
            "id\tsql\tconnection_id\texecuted_at\tduration_ms\trow_count\tsuccess\terror\tsource\n",
            "00000000-0000-0000-0000-000000000002\tSELECT\\n\\tmissing\\r\\nFROM t\t\t",
            "2026-12-02T00:00:00+00:00\t0\t\tfalse\terror\\r\\nnear\\tmissing\tsource\\\\name\n",
            "00000000-0000-0000-0000-000000000001\tSELECT 1\t\t2026-12-01T00:00:00+00:00\t0\t1\ttrue\t\t\n",
        )
    );
}

#[test]
fn history_of_hidden_connections_and_paused_agents_stays_private() {
    let sandbox = Sandbox::new();
    let id = sandbox.connection_id("t");
    let entry = uuid::Uuid::new_v4().to_string();
    let db = sandbox.storage();
    db.execute(
        "CREATE TABLE IF NOT EXISTS query_history (id TEXT PRIMARY KEY, connection_id TEXT, \
         query_text TEXT NOT NULL, executed_at TEXT NOT NULL, duration_ms INTEGER, \
         row_count INTEGER, success INTEGER NOT NULL, error TEXT, source TEXT)",
        [],
    )
    .unwrap();
    db.execute(
        "INSERT INTO query_history (id, connection_id, query_text, executed_at, success) \
         VALUES (?1, ?2, 'SELECT secret_marker', '2026-12-01T00:00:00Z', 1)",
        [&entry, &id],
    )
    .unwrap();
    let shows_marker = |args: &[&str]| text(&sandbox.run(args).stdout).contains("secret_marker");
    assert!(shows_marker(&["history", "list"]));
    assert!(shows_marker(&["history", "show", &entry]));

    sandbox.set_access("off");
    assert!(!shows_marker(&["history", "list"]));
    assert!(!shows_marker(&["history", "list", "-c", "t"]));
    assert!(!shows_marker(&["history", "show", &entry]));

    sandbox.set_access("auto");
    sandbox.set_setting("agents_paused", "true");
    for args in [
        &["history", "list"][..],
        &["query", "-c", "t", "SELECT 1"],
        &["schema", "-c", "t", "tables"],
    ] {
        let out = sandbox.run(args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(
            text(&out.stderr).contains("paused agents"),
            "{args:?}: {}",
            text(&out.stderr)
        );
        assert!(!text(&out.stdout).contains("secret_marker"));
    }
    sandbox.set_setting("agents_paused", "false");
    assert!(sandbox.query(&[], "SELECT 1 AS one").status.success());
}

#[test]
fn empty_history_respects_output_format() {
    let sandbox = Sandbox::new();
    let db = sandbox.storage();
    db.execute(
        "CREATE TABLE IF NOT EXISTS query_history (id TEXT PRIMARY KEY, connection_id TEXT, \
         query_text TEXT NOT NULL, executed_at TEXT NOT NULL, duration_ms INTEGER, \
         row_count INTEGER, success INTEGER NOT NULL, error TEXT, source TEXT)",
        [],
    )
    .unwrap();

    let json_output = sandbox.run(&[
        "history",
        "list",
        "--search",
        "zz_nonexistent",
        "--format",
        "json",
    ]);
    assert!(
        json_output.status.success(),
        "{}",
        text(&json_output.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&json_output.stdout)
        .unwrap_or_else(|error| panic!("invalid JSON ({error}): {}", text(&json_output.stdout)));
    assert_eq!(parsed, serde_json::json!([]));

    let csv_output = sandbox.run(&[
        "history",
        "list",
        "--search",
        "zz_nonexistent",
        "--format",
        "csv",
    ]);
    assert!(csv_output.status.success(), "{}", text(&csv_output.stderr));
    assert_eq!(
        text(&csv_output.stdout),
        "id,sql,connection_id,executed_at,duration_ms,row_count,success,error,source\n"
    );

    let tsv_output = sandbox.run(&[
        "history",
        "list",
        "--search",
        "zz_nonexistent",
        "--format",
        "tsv",
    ]);
    assert!(tsv_output.status.success(), "{}", text(&tsv_output.stderr));
    assert_eq!(
        text(&tsv_output.stdout),
        "id\tsql\tconnection_id\texecuted_at\tduration_ms\trow_count\tsuccess\terror\tsource\n"
    );

    let table_output = sandbox.run(&[
        "history",
        "list",
        "--search",
        "zz_nonexistent",
        "--format",
        "table",
    ]);
    assert!(
        table_output.status.success(),
        "{}",
        text(&table_output.stderr)
    );
    assert_eq!(text(&table_output.stdout), "No history entries.\n");
}

#[test]
fn the_cli_cannot_loosen_a_connection_or_redirect_its_password() {
    let sandbox = Sandbox::new();
    let added = sandbox.run_with_store(
        &[
            "connections",
            "add",
            "--name",
            "m",
            "--driver",
            "mysql",
            "--host",
            "h",
            "--password",
            "hunter2",
        ],
        Some("file"),
    );
    assert!(added.status.success(), "{}", text(&added.stderr));
    let update = |args: &[&str]| {
        let mut full = vec!["connections", "update"];
        full.extend_from_slice(args);
        sandbox.run_with_store(&full, Some("file"))
    };
    let out = update(&["m", "--host", "elsewhere.example"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        text(&out.stderr).contains("saved password"),
        "{}",
        text(&out.stderr)
    );
    assert!(
        update(&["m", "--host", "elsewhere.example", "--password", "p"])
            .status
            .success()
    );

    sandbox.set_access_for("m", "read_only");
    let out = update(&["m", "--param", "environment=local"]);
    assert!(
        text(&out.stderr).contains("read-only for agents"),
        "{}",
        text(&out.stderr)
    );
    let out = sandbox.run_with_store(&["connections", "remove", "m"], Some("file"));
    assert!(
        text(&out.stderr).contains("read-only for agents"),
        "{}",
        text(&out.stderr)
    );
    assert!(update(&["m", "--folder", "work"]).status.success());
}

/// Live PostgreSQL, configured like the MySQL test below: `ZQLZ_PG_HOST` (127.0.0.1), `ZQLZ_PG_PORT`
/// (55432), `ZQLZ_PG_USER` (nimbus), `ZQLZ_PG_PASSWORD` (nimbus-demo) and `ZQLZ_PG_DATABASE`
/// (postgres). It only creates a TEMP table.
#[test]
#[ignore = "needs a live PostgreSQL (see ZQLZ_PG_* in the doc comment)"]
fn live_postgres_keeps_returning_rows_notices_and_connect_errors() {
    let env = |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.to_string());
    let sandbox = Sandbox::new();
    let add = |name: &str, database: &str| {
        let added = sandbox.run(&[
            "connections",
            "add",
            "--name",
            name,
            "--driver",
            "postgres",
            "--host",
            &env("ZQLZ_PG_HOST", "127.0.0.1"),
            "--port",
            &env("ZQLZ_PG_PORT", "55432"),
            "--username",
            &env("ZQLZ_PG_USER", "nimbus"),
            "--password",
            &env("ZQLZ_PG_PASSWORD", "nimbus-demo"),
            "--database",
            database,
        ]);
        assert!(added.status.success());
    };
    add("pg", &env("ZQLZ_PG_DATABASE", "postgres"));
    sandbox.set_access_for("pg", "auto");
    add("nodb", "zqlz_no_such_db");

    let out = sandbox.run(&[
        "query",
        "-c",
        "pg",
        "-f",
        "json",
        "CREATE TEMP TABLE t (id int, s text); \
         INSERT INTO t VALUES (1, NULL), (2, 'NULL') RETURNING id, s; \
         CREATE TEMP TABLE IF NOT EXISTS t (id int)",
    ]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        parsed[1]["rows"][0],
        serde_json::json!({"id": 1, "s": null})
    );
    assert_eq!(
        parsed[1]["rows"][1],
        serde_json::json!({"id": 2, "s": "NULL"})
    );
    assert!(
        parsed[2]["warnings"].to_string().contains("already exists"),
        "{parsed}"
    );

    for script in ["BEGIN; CREATE TEMP TABLE t (id int)", "BEGIN; SELECT 1 / 0"] {
        let out = sandbox.run(&[
            "query",
            "-c",
            "pg",
            "-f",
            "json",
            "--continue-on-error",
            script,
        ]);
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert!(
            parsed[1]["warnings"].to_string().contains("rolled it back"),
            "{script}: {parsed}"
        );
    }

    let out = sandbox.run(&["connect", "nodb"]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("does not exist (SQLSTATE 3D000)"),
        "{stderr}"
    );
}

#[cfg(unix)]
#[test]
fn a_damaged_saved_connection_does_not_hide_the_others() {
    let sandbox = Sandbox::new();
    let storage = sandbox.home.join(".config/zqlz/storage.db");
    let db = zqlz_internal_storage::rusqlite::Connection::open(&storage).unwrap();
    db.execute(
        "INSERT INTO connections (id, name, driver, params_json, created_at, updated_at)
         VALUES ('not-a-uuid', 'broken', 'mysql', '{}', '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')",
        [],
    )
    .unwrap();
    drop(db);

    let out = sandbox.query(&[], "SELECT 1 AS one");
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stderr).contains("skipping saved connection 'broken'"));
}

#[cfg(unix)]
#[test]
fn updating_a_connection_keeps_its_environment() {
    let sandbox = Sandbox::new();
    let tagged = sandbox.run(&[
        "connections",
        "update",
        "t",
        "--param",
        "environment=production",
    ]);
    assert!(tagged.status.success(), "{}", text(&tagged.stderr));
    let renamed = sandbox.run(&["connections", "update", "t", "--folder", "work"]);
    assert!(renamed.status.success(), "{}", text(&renamed.stderr));

    let storage = sandbox.home.join(".config/zqlz/storage.db");
    let db = zqlz_internal_storage::rusqlite::Connection::open(&storage).unwrap();
    let params_json: String = db
        .query_row(
            "SELECT params_json FROM connections WHERE name = 't'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        params_json.contains("\"environment\":\"production\""),
        "{params_json}"
    );
}

#[cfg(unix)]
#[test]
fn passwords_are_stored_plaintext_in_development_builds() {
    let sandbox = Sandbox::new();
    let added = sandbox.run(&[
        "connections",
        "add",
        "--name",
        "m",
        "--driver",
        "mysql",
        "--host",
        "h",
        "--password",
        "hunter2",
    ]);
    assert!(added.status.success(), "{}", text(&added.stderr));
    assert!(stored_params(&sandbox, "m").contains("\"password\":\"hunter2\""));
    assert!(
        !sandbox
            .home
            .join(".config/zqlz/dev-credentials.key")
            .exists()
    );
}

#[cfg(unix)]
#[test]
fn sealed_passwords_open_with_the_key_file_and_lock_without_it() {
    let sandbox = Sandbox::new();
    let added = sandbox.run_with_store(
        &[
            "connections",
            "add",
            "--name",
            "m",
            "--driver",
            "mysql",
            "--host",
            "h",
            "--password",
            "hunter2",
        ],
        Some("file"),
    );
    assert!(added.status.success(), "{}", text(&added.stderr));
    let sealed = stored_params(&sandbox, "m");
    assert!(
        sealed.contains("enc:v1:") && !sealed.contains("hunter2"),
        "{sealed}"
    );

    let listed = sandbox.run_with_store(&["connections", "list"], Some("file"));
    assert!(listed.status.success(), "{}", text(&listed.stderr));
    assert_eq!(stored_params(&sandbox, "m"), sealed);

    std::fs::remove_file(sandbox.home.join(".config/zqlz/dev-credentials.key")).unwrap();
    let locked = sandbox.run_with_store(&["query", "-c", "m", "SELECT 1"], Some("file"));
    assert_eq!(locked.status.code(), Some(1));
    assert!(
        text(&locked.stderr).contains("The password for 'm' is locked in the keychain"),
        "{}",
        text(&locked.stderr)
    );
    assert_eq!(stored_params(&sandbox, "m"), sealed);
}

fn stored_params(sandbox: &Sandbox, name: &str) -> String {
    let storage = sandbox.home.join(".config/zqlz/storage.db");
    let db = zqlz_internal_storage::rusqlite::Connection::open(&storage).unwrap();
    db.query_row(
        "SELECT params_json FROM connections WHERE name = ?1",
        [name],
        |row| row.get(0),
    )
    .unwrap()
}

/// Live MySQL, configured like the other opt-in tests: `ZQLZ_MYSQL_HOST`
/// (127.0.0.1), `ZQLZ_MYSQL_PORT` (3307), `ZQLZ_MYSQL_USER` (root),
/// `ZQLZ_MYSQL_PASSWORD` (root) and `ZQLZ_MYSQL_DATABASE` (prefix of the scratch database this
/// test creates, default `zqlz_cli_test`). The agent-level connection cannot create databases or
/// procedures or set session variables without approval, so the test does that through a direct
/// connection and drops the database itself.
#[test]
#[ignore = "needs a live MySQL (see ZQLZ_MYSQL_* in the doc comment)"]
fn live_mysql_scripts_values_views_and_unknown_databases() {
    let env = |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.to_string());
    let database = format!(
        "{}_{}",
        env("ZQLZ_MYSQL_DATABASE", "zqlz_cli_test"),
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    );
    let mut direct = zqlz_core::ConnectionConfig::new("mysql", "direct");
    direct.host = env("ZQLZ_MYSQL_HOST", "127.0.0.1");
    direct.port = env("ZQLZ_MYSQL_PORT", "3307").parse().unwrap();
    direct.username = Some(env("ZQLZ_MYSQL_USER", "root"));
    direct.password = Some(env("ZQLZ_MYSQL_PASSWORD", "root"));
    let direct = |statements: &[String]| {
        let direct = direct.clone();
        let statements = statements.to_vec();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let driver = zqlz_drivers::DriverRegistry::with_defaults()
                        .get("mysql")
                        .unwrap();
                    let connection = driver.connect(&direct).await.unwrap();
                    for statement in &statements {
                        connection.execute(statement, &[]).await.unwrap();
                    }
                })
        })
        .join()
        .unwrap();
    };
    struct DropDatabase<'a>(&'a dyn Fn(&[String]), String);
    impl Drop for DropDatabase<'_> {
        fn drop(&mut self) {
            (self.0)(&[format!("DROP DATABASE IF EXISTS `{}`", self.1)]);
        }
    }
    direct(&[format!("CREATE DATABASE `{database}`")]);
    let _cleanup = DropDatabase(&direct, database.clone());

    let sandbox = Sandbox::new();
    let added = sandbox.run(&[
        "connections",
        "add",
        "--name",
        "my",
        "--driver",
        "mysql",
        "--host",
        &env("ZQLZ_MYSQL_HOST", "127.0.0.1"),
        "--port",
        &env("ZQLZ_MYSQL_PORT", "3307"),
        "--username",
        &env("ZQLZ_MYSQL_USER", "root"),
        "--password",
        &env("ZQLZ_MYSQL_PASSWORD", "root"),
    ]);
    assert!(added.status.success(), "{}", text(&added.stderr));
    sandbox.set_access_for("my", "auto");
    let my = |args: &[&str]| {
        let mut full = vec![args[0], "-c", "my"];
        full.extend_from_slice(&args[1..]);
        sandbox.run(&full)
    };
    let json = |out: &Output| -> serde_json::Value {
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{e}: {}", text(&out.stdout)))
    };

    // Creating databases and procedures and setting session variables are not routine writes:
    // each needs approval, and nothing of the script runs.
    for refused in [
        "CREATE DATABASE `zqlz_cli_refused`",
        "SET @x = 1",
        &format!(
            "CREATE TABLE `{database}`.t (id INT); CREATE PROCEDURE `{database}`.p() SELECT 1"
        ),
    ] {
        let out = my(&["query", refused]);
        assert_eq!(out.status.code(), Some(1), "{refused}");
        assert!(
            text(&out.stderr).contains("approval in ZQLZ"),
            "{refused}: {}",
            text(&out.stderr)
        );
    }
    let tables = my(&["schema", "tables", "-d", &database]);
    assert_eq!(
        text(&tables.stdout),
        "",
        "a refused script must not run any of its statements"
    );

    // A `#` comment inside a routine-writes script. A script with `DELIMITER` or a backslash
    // is ambiguous to the classifier and needs approval.
    let out = my(&["query", "-d", &database, "-f", "json",
        "CREATE TABLE `select` (`from` INT PRIMARY KEY, big BIGINT UNSIGNED, d DECIMAL(10,2), n TEXT, b VARBINARY(4), j JSON);
         INSERT INTO `select` VALUES (1, 18446744073709551615, 1.50, NULL, X'DEADBEEF', JSON_OBJECT('a', 1));
         # not a statement; it is a comment
         CREATE VIEW `View With Spaces` AS SELECT `from` FROM `select`;
         SELECT * FROM `select`"
    ]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let statements = json(&out);
    let statements = statements.as_array().unwrap();
    let last = statements.last().unwrap();
    let mut row = last["rows"][0].clone();
    // The JSON column is an object or its text, depending on how the server types it.
    if let Some(text) = row["j"].as_str() {
        row["j"] = serde_json::from_str(text).unwrap();
    }
    assert_eq!(
        row,
        serde_json::json!({
            "from": 1, "big": "18446744073709551615", "d": "1.50", "n": null,
            "b": "\\xdeadbeef", "j": {"a": 1},
        })
    );
    // A backslash escape reads differently under NO_BACKSLASH_ESCAPES, so it needs approval.
    let out = my(&["query", "-d", &database, "SELECT 'a\\'b'"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(text(&out.stderr).contains("approval in ZQLZ"));

    // Tables, and with --views the views and their kind.
    let tables = my(&["schema", "tables", "-d", &database]);
    assert_eq!(text(&tables.stdout), "select\n");
    let relations = my(&["schema", "tables", "-d", &database, "--views"]);
    assert_eq!(
        text(&relations.stdout),
        "select\ttable\nView With Spaces\tview\n"
    );

    // An unknown database is an error, not the default database.
    let out = my(&["query", "-d", "zqlz_no_such_database", "SELECT DATABASE()"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        text(&out.stderr).contains("Unknown database"),
        "{}",
        text(&out.stderr)
    );

    // Dropping stays approval-only.
    let out = my(&["query", &format!("DROP DATABASE `{database}`")]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        text(&out.stderr).contains("approval in ZQLZ"),
        "{}",
        text(&out.stderr)
    );
}
