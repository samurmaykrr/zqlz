//! Per-connection Agent Access: the level, how it is resolved for a saved
//! connection, and whether a piece of SQL may run at that level. The app (MCP
//! and IPC) and the standalone CLI all decide through here so they cannot drift.

use crate::{Connection, Environment, QueryEngine, ZqlzError};

/// How much an external AI agent (or the `zqlz` CLI) may do on a connection.
/// `Off` hides the connection entirely; the other levels allow reads and
/// govern writes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AgentAccess {
    /// The connection is invisible to agents and every tool refuses it.
    Off,
    /// Writes are refused.
    ReadOnly,
    /// Every write waits for the user to approve it in a dialog.
    #[default]
    Ask,
    /// Everyday writes run immediately; destructive ones and anything beyond plain
    /// data and table changes still ask.
    Auto,
}

impl AgentAccess {
    pub const ALL: [Self; 4] = [Self::Off, Self::ReadOnly, Self::Ask, Self::Auto];

    pub fn label(self) -> &'static str {
        match self {
            Self::Off => "Hidden from Agents",
            Self::ReadOnly => "Read-only",
            Self::Ask => "Ask Before Writes",
            Self::Auto => "Allow Writes",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::ReadOnly => "read_only",
            Self::Ask => "ask",
            Self::Auto => "auto",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|access| access.as_str() == value)
    }

    /// Key under which the level is persisted in the app settings table.
    pub fn setting_key(connection_id: uuid::Uuid) -> String {
        format!("agent_access:{connection_id}")
    }

    /// The level in force: an explicit user choice wins; otherwise Production
    /// is read-only and everything else asks.
    pub fn effective(explicit: Option<Self>, environment: Environment) -> Self {
        explicit.unwrap_or(if environment == Environment::Production {
            Self::ReadOnly
        } else {
            Self::default()
        })
    }
}

/// What to do with SQL sent by an agent or the CLI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlDecision {
    /// Provably read-only, or a routine, non-destructive write under Allow Writes.
    Run,
    /// A write the user must approve in ZQLZ first.
    Approve,
    /// Not allowed at this level.
    Refuse,
}

/// Which session agent SQL runs on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AgentSession {
    /// The connection's session that the user's editors also run on. A `COMMIT` or
    /// `ROLLBACK` there can end a transaction the user opened, and `BEGIN` can pull the
    /// user's next statements into the agent's transaction (or, on MySQL, commit theirs).
    #[default]
    Shared,
    /// A session opened for this call alone and closed after it, as the standalone CLI and
    /// a request for another database do. Transaction control and `USE`/`SET search_path`
    /// there touch nobody else, so Allow Writes runs them unasked.
    Own,
}

/// May `sql` run on a connection with this level and dialect? Decided on the
/// whole text and on each statement the executors will split it into, taking the
/// strictest answer, so a split that differs from the parse cannot smuggle a
/// write past the read-only proof. Assumes the session the user shares; see
/// [`sql_decision_for_session`].
pub fn sql_decision(access: AgentAccess, dialect: Option<&str>, sql: &str) -> SqlDecision {
    sql_decision_for_session(access, dialect, sql, AgentSession::Shared)
}

/// [`sql_decision`] for SQL that runs on `session`. Only Allow Writes differs: on
/// [`AgentSession::Own`], `BEGIN; ...; COMMIT` around routine writes runs unasked.
pub fn sql_decision_for_session(
    access: AgentAccess,
    dialect: Option<&str>,
    sql: &str,
    session: AgentSession,
) -> SqlDecision {
    sql_decision_in_database(access, dialect, sql, session, None)
}

/// [`sql_decision_for_session`] for SQL that runs in `database`, which decides what an
/// unqualified name means: `UPDATE user` in MySQL's `mysql` database changes accounts.
/// Pass the database the statement will run in, the connection's own when none was named.
pub fn sql_decision_in_database(
    access: AgentAccess,
    dialect: Option<&str>,
    sql: &str,
    session: AgentSession,
    database: Option<&str>,
) -> SqlDecision {
    let lex_dialect = crate::sql_lexing::SqlLexDialect::from_profile_id(dialect);
    let statements = crate::sql_lexing::split_sql_statements_for_dialect(sql, lex_dialect);
    std::iter::once(sql)
        .chain(statements.iter().map(|statement| statement.trim()))
        .filter(|text| !text.is_empty())
        .map(|text| statement_decision(access, dialect, text, session, database))
        .max_by_key(|decision| match decision {
            SqlDecision::Run => 0,
            SqlDecision::Approve => 1,
            SqlDecision::Refuse => 2,
        })
        .unwrap_or_else(|| statement_decision(access, dialect, sql, session, database))
}

fn statement_decision(
    access: AgentAccess,
    dialect: Option<&str>,
    sql: &str,
    session: AgentSession,
    database: Option<&str>,
) -> SqlDecision {
    let engine = QueryEngine::new();
    if access != AgentAccess::Off && engine.is_read_only_for_dialect(sql, dialect) {
        return SqlDecision::Run;
    }
    match access {
        AgentAccess::Off | AgentAccess::ReadOnly => SqlDecision::Refuse,
        AgentAccess::Ask => SqlDecision::Approve,
        AgentAccess::Auto => {
            let scope = crate::query_engine::RoutineScope {
                own_session: session == AgentSession::Own,
                database,
            };
            if crate::query_engine::is_routine_write(sql, dialect, scope)
                && engine
                    .analyze_for_destructive_operations_for_dialect(sql, dialect)
                    .is_none()
            {
                SqlDecision::Run
            } else {
                SqlDecision::Approve
            }
        }
    }
}

pub fn hidden_message(connection_name: &str) -> String {
    format!(
        "'{connection_name}' is hidden from agents. The user can change this by right-clicking \
         the connection in the ZQLZ sidebar → Agent Access."
    )
}

pub fn read_only_message(connection_name: &str) -> String {
    format!(
        "'{connection_name}' is read-only for agents. The user can change this by \
         right-clicking the connection in the ZQLZ sidebar → Agent Access."
    )
}

/// Statements that put the session into the database's own read-only mode for
/// one agent read (`begin`) and take it out again (`end`). `None` where that
/// cannot be done safely, which then relies on the static
/// `QueryEngine::is_read_only` check alone.
///
/// MySQL needs the driver to keep every call of the connection on one server
/// session; a transaction on a pooled connection would not stay on the
/// connection the query lands on. The MySQL driver pins that session for user
/// queries.
pub fn read_only_guard(driver_name: &str) -> Option<(&'static str, &'static [&'static str])> {
    match driver_name {
        "postgresql" => Some(("BEGIN READ ONLY", &["ROLLBACK"])),
        // Writes inside fail with error 1792, including those done by a stored
        // function the static check cannot see into.
        "mysql" => Some(("START TRANSACTION READ ONLY", &["ROLLBACK"])),
        "sqlite" => Some(("PRAGMA query_only = ON", &["PRAGMA query_only = OFF"])),
        _ => None,
    }
}

const AGENT_SAVEPOINT: &str = "SAVEPOINT zqlz_agent_read";
pub const AGENT_SAVEPOINT_END: &[&str] = &[
    "ROLLBACK TO SAVEPOINT zqlz_agent_read",
    "RELEASE SAVEPOINT zqlz_agent_read",
];

/// Starts the read-only scope for one agent read and returns the statements
/// that end it.
///
/// On Postgres the user may already be inside a transaction on this shared
/// session (an explicit BEGIN in an editor, an import in progress). A second
/// BEGIN would be a no-op and our ROLLBACK would then end *their* transaction,
/// so the read runs inside a savepoint instead: it cannot be made read-only
/// mid-transaction, but rolling back to the savepoint undoes anything a
/// function the static check missed did, and an error in the read does not
/// leave the user's transaction aborted. `SAVEPOINT` doubles as the probe: it
/// only succeeds inside a transaction block.
///
/// MySQL does the same, with a different probe because `SAVEPOINT` succeeds
/// outside a transaction there. `START TRANSACTION READ ONLY` inside the
/// user's transaction would silently commit it, and `SET TRANSACTION READ ONLY`
/// is refused mid-transaction, so in that case only the savepoint (and the
/// static check) protect the read. If the session cannot say whether it is in
/// a transaction, the read is refused: either guess could do harm.
///
/// Residual limitation: the scope lives on the connection's one session, so a
/// write another tab sends while an agent read is in flight sees the read-only
/// transaction and fails (and a transaction another tab starts in that window
/// is rolled back). The window is the length of the agent's query.
pub async fn enter_read_only(
    connection: &dyn Connection,
) -> Result<&'static [&'static str], ZqlzError> {
    let driver_name = connection.driver_name();
    let Some((begin, end)) = read_only_guard(driver_name) else {
        tracing::debug!(
            driver_name,
            "agent read runs without a server-side read-only guard; only the static check applies"
        );
        return Ok(&[]);
    };
    match driver_name {
        "postgresql" if connection.transaction_open().await == Some(false) => {}
        "postgresql" => match connection.execute(AGENT_SAVEPOINT, &[]).await {
            Ok(_) => return Ok(AGENT_SAVEPOINT_END),
            Err(error) if is_no_active_transaction(&error) => {}
            Err(error) => return Err(error),
        },
        "mysql" => match crate::mysql_in_transaction(connection).await {
            Some(true) => {
                connection.execute(AGENT_SAVEPOINT, &[]).await?;
                return Ok(AGENT_SAVEPOINT_END);
            }
            Some(false) => {}
            None => {
                // Guessing wrong either commits the user's work or runs the read unguarded.
                return Err(ZqlzError::NotSupported(
                    "cannot tell whether this MySQL session has a transaction open, so the read \
                     was not run. Turn autocommit on, or commit or roll back first."
                        .into(),
                ));
            }
        },
        "sqlite" => {
            // The user may have blocked writes themselves; ending the guard would lift that.
            let blocked = connection.query("PRAGMA query_only", &[]).await?;
            if blocked
                .rows
                .first()
                .and_then(|row| row.get(0))
                .and_then(crate::Value::as_i64)
                == Some(1)
            {
                return Ok(&[]);
            }
        }
        _ => {}
    }
    connection.execute(begin, &[]).await?;
    Ok(end)
}

/// SQLSTATE 25P01: `SAVEPOINT` outside a transaction block. The driver only
/// exposes the code inside the message text.
fn is_no_active_transaction(error: &ZqlzError) -> bool {
    error.to_string().contains("25P01")
}

/// Runs the statements that end a read-only scope, retrying each once. All of
/// them are attempted; the first failure is reported.
pub async fn leave_read_only(connection: &dyn Connection, leave: &[&str]) -> Result<(), ZqlzError> {
    let mut first_error = None;
    for statement in leave {
        let mut result = connection.execute(statement, &[]).await;
        if result.is_err() {
            result = connection.execute(statement, &[]).await;
        }
        if let Err(error) = result {
            tracing::error!(%error, statement, "could not leave read-only mode after agent query");
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    const READ: &str = "SELECT 1";
    const WRITE: &str = "UPDATE t SET a = 1 WHERE id = 2";
    const DESTRUCTIVE: &str = "DELETE FROM t";
    const MIXED: &str = "SELECT 1; DROP TABLE t";

    #[test]
    fn every_level_by_read_write_destructive() {
        use SqlDecision::{Approve, Refuse, Run};
        let cases = [
            (AgentAccess::Off, [Refuse, Refuse, Refuse, Refuse]),
            (AgentAccess::ReadOnly, [Run, Refuse, Refuse, Refuse]),
            (AgentAccess::Ask, [Run, Approve, Approve, Approve]),
            (AgentAccess::Auto, [Run, Run, Approve, Approve]),
        ];
        for (access, expected) in cases {
            let got = [READ, WRITE, DESTRUCTIVE, MIXED]
                .map(|sql| sql_decision(access, Some("postgresql"), sql));
            assert_eq!(got, expected, "{access:?}");
        }
    }

    #[test]
    fn allow_writes_runs_only_routine_writes_unasked() {
        use SqlDecision::{Approve, Run};
        let cases = [
            (
                "mysql",
                "INSERT INTO t (a) VALUES ('x''y', 'C:\\\\dir')",
                Run,
            ),
            (
                "postgresql",
                "WITH s AS (SELECT 1 AS id) INSERT INTO t SELECT id FROM s",
                Run,
            ),
            (
                "postgresql",
                "WITH s AS (SELECT 1 AS id) UPDATE t SET a = 1 WHERE id IN (SELECT id FROM s)",
                Run,
            ),
            ("postgresql", "INSERT INTO t VALUES (1) RETURNING id", Run),
            (
                "postgresql",
                "UPDATE t SET a = u.a FROM u WHERE t.id = u.id",
                Run,
            ),
            ("postgresql", "DELETE FROM t USING u WHERE t.id = u.id", Run),
            ("postgresql", "CREATE TABLE x AS SELECT * FROM t", Run),
            ("postgresql", "CREATE INDEX CONCURRENTLY i ON t (a)", Run),
            (
                "postgresql",
                "INSERT INTO pg_temp_t SELECT * FROM pg_class",
                Approve,
            ),
            (
                "postgresql",
                "UPDATE pg_authid SET rolsuper = true WHERE rolname = 'x'",
                Approve,
            ),
            (
                "postgresql",
                "WITH s AS (SELECT 1) UPDATE pg_catalog.pg_authid SET rolsuper = true WHERE oid = 1",
                Approve,
            ),
            (
                "postgresql",
                "CREATE SCHEMA s AUTHORIZATION postgres",
                Approve,
            ),
            (
                "postgresql",
                "BEGIN; INSERT INTO t VALUES (1); COMMIT;",
                Approve,
            ),
            ("postgresql", "COMMIT", Approve),
            (
                "postgresql",
                "SET search_path TO public; INSERT INTO t VALUES (1)",
                Approve,
            ),
            (
                "mysql",
                "UPDATE mysql.user SET authentication_string = '' WHERE user = 'root'",
                Approve,
            ),
            (
                "mysql",
                "UPDATE t JOIN mysql.user u ON 1 SET u.x = 1 WHERE t.id = 1",
                Approve,
            ),
            (
                "mysql",
                "INSERT INTO performance_schema.setup_actors VALUES ('%', '%', '%', 'NO', 'NO')",
                Approve,
            ),
            ("mysql", "USE shop", Approve),
            (
                "sqlite",
                "UPDATE sqlite_master SET sql = 'x' WHERE name = 't'",
                Approve,
            ),
            // With NO_BACKSLASH_ESCAPES the server ends the string at `\'` and runs the DROP.
            (
                "mysql",
                "INSERT INTO t (a) VALUES ('x\\'); DROP TABLE t; -- ')",
                Approve,
            ),
            ("mysql", "INSERT INTO t (a) VALUES ('x\\'y')", Approve),
            // With standard_conforming_strings off the server reads `\'` as a quote.
            (
                "postgresql",
                "INSERT INTO t VALUES ('a\\', '); DROP TABLE t; --')",
                Approve,
            ),
            (
                "duckdb",
                "INSERT INTO t SELECT * FROM '/etc/passwd'",
                Approve,
            ),
            (
                "duckdb",
                "CREATE TABLE t AS SELECT * FROM read_csv('/etc/passwd')",
                Approve,
            ),
            ("redis", "PUBLISH jobs run", Approve),
            ("redis", "SET k v PX 1", Approve),
            ("redis", "XGROUP DESTROY s g", Approve),
            (
                "mongodb",
                r#"{"insert":"system.users","documents":[{"user":"x"}]}"#,
                Approve,
            ),
            (
                "mysql",
                "UPDATE t SET a = REPLACE(a, 'x', 'y') WHERE id = 1",
                Run,
            ),
            (
                "mysql",
                "INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE a = 1",
                Run,
            ),
            ("mysql", "CREATE OR REPLACE VIEW v AS SELECT 1", Run),
            ("mysql", "ALTER TABLE t ADD COLUMN c INT", Run),
            (
                "postgresql",
                "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1",
                Run,
            ),
            ("postgresql", "INSERT INTO t (a) VALUES (nextval('s'))", Run),
            (
                "postgresql",
                "DELETE FROM t WHERE id IN (SELECT id FROM u WHERE b = 2)",
                Run,
            ),
            ("redis", "HSET h f v", Run),
            ("redis", "MULTI\nSET a 1\nEXEC", Run),
            ("mongodb", r#"{"insert":"c","documents":[{"a":1}]}"#, Run),
            ("mysql", "REPLACE INTO t VALUES (1)", Approve),
            ("mariadb", "/* x */ replace t SET a = 1", Approve),
            ("mysql", "LOAD DATA INFILE '/tmp/x' INTO TABLE t", Approve),
            (
                "mysql",
                "LOAD DATA LOCAL INFILE '/tmp/x' REPLACE INTO TABLE t",
                Approve,
            ),
            ("mysql", "CREATE OR REPLACE TABLE t (id INT)", Approve),
            ("mysql", "/*M!100000 DROP TABLE t */", Approve),
            ("mysql", "SET GLOBAL read_only = 0", Approve),
            ("sqlite", "INSERT OR REPLACE INTO t VALUES (1)", Approve),
            (
                "sqlite",
                "UPDATE OR REPLACE t SET a = 1 WHERE id = 1",
                Approve,
            ),
            ("sqlite", "ATTACH DATABASE '/tmp/x.db' AS x", Approve),
            ("sqlite", "PRAGMA writable_schema = 1", Approve),
            ("postgresql", "COPY t FROM PROGRAM 'rm -rf /'", Approve),
            ("postgresql", "COPY t FROM '/tmp/x'", Approve),
            (
                "postgresql",
                "MERGE INTO t USING s ON true WHEN MATCHED THEN UPDATE SET a = s.a",
                Approve,
            ),
            (
                "postgresql",
                "DO $$ BEGIN EXECUTE 'DR' || 'OP TABLE t'; END $$",
                Approve,
            ),
            ("postgresql", "CALL p()", Approve),
            ("postgresql", "SET ROLE postgres", Approve),
            ("postgresql", "ALTER SYSTEM SET work_mem = '1GB'", Approve),
            (
                "postgresql",
                "ALTER TABLE t ALTER COLUMN a TYPE int",
                Approve,
            ),
            ("postgresql", "SELECT lo_unlink(1)", Approve),
            (
                "postgresql",
                "WITH d AS (UPDATE t SET a = 1 RETURNING *) SELECT * FROM d",
                Approve,
            ),
            ("postgresql", "EXPLAIN ANALYZE UPDATE t SET a = 1", Approve),
            ("mssql", "EXEC xp_cmdshell 'dir'", Approve),
            ("redis", "CONFIG SET dir /tmp", Approve),
            ("redis", "ACL SETUSER bob on", Approve),
            ("redis", "MODULE LOAD /tmp/x.so", Approve),
            ("redis", "fluſhall", Approve),
            ("mongodb", r#"{"convertToCapped":"c","size":1}"#, Approve),
        ];
        let wrong: Vec<_> = cases
            .iter()
            .filter(|(dialect, sql, expected)| {
                sql_decision(AgentAccess::Auto, Some(dialect), sql) != *expected
            })
            .map(|(dialect, sql, expected)| format!("{dialect}: {sql} (expected {expected:?})"))
            .collect();
        assert!(wrong.is_empty(), "misclassified:\n{}", wrong.join("\n"));
    }

    #[test]
    fn statements_the_parser_does_not_know_are_routine_only_when_safe() {
        use SqlDecision::{Approve, Run};
        let cases = [
            (
                "postgresql",
                "INSERT INTO t (a) SELECT a FROM u RETURNING id",
                Run,
            ),
            (
                "postgresql",
                "INSERT INTO t (a) SELECT a FROM u WHERE b = 1 RETURNING id, a",
                Run,
            ),
            ("mysql", "UPDATE t SET a = 1 WHERE id > 3 LIMIT 5", Run),
            ("mysql", "DELETE FROM t WHERE id > 3 LIMIT 5", Run),
            (
                "mysql",
                "DELETE FROM t WHERE id > 3 ORDER BY id LIMIT 5",
                Run,
            ),
            ("postgresql", "CREATE UNLOGGED TABLE t (id int)", Run),
            (
                "postgresql",
                "CREATE UNLOGGED TABLE IF NOT EXISTS t AS SELECT 1",
                Run,
            ),
            ("mysql", "DELETE FROM t LIMIT 5", Approve),
            ("mysql", "UPDATE t SET a = 1 LIMIT 5", Approve),
            (
                "mysql",
                "UPDATE mysql.user SET a = 1 WHERE id = 1 LIMIT 1",
                Approve,
            ),
            (
                "mysql",
                "DELETE FROM t WHERE id > 3 LIMIT 5; DROP TABLE t",
                Approve,
            ),
            (
                "postgresql",
                "INSERT INTO pg_catalog.pg_authid SELECT * FROM u RETURNING oid",
                Approve,
            ),
            (
                "postgresql",
                "INSERT INTO t SELECT a FROM u RETURNING id; DROP TABLE t",
                Approve,
            ),
            (
                "postgresql",
                "CREATE UNLOGGED TABLE pg_catalog.x (id int)",
                Approve,
            ),
            (
                "postgresql",
                "CREATE OR REPLACE UNLOGGED TABLE t (id int)",
                Approve,
            ),
            ("postgresql", "DELETE FROM t LIMIT 5", Approve),
        ];
        let wrong: Vec<_> = cases
            .iter()
            .filter(|(dialect, sql, expected)| {
                sql_decision(AgentAccess::Auto, Some(dialect), sql) != *expected
            })
            .map(|(dialect, sql, expected)| format!("{dialect}: {sql} (expected {expected:?})"))
            .collect();
        assert!(wrong.is_empty(), "misclassified:\n{}", wrong.join("\n"));
    }

    #[test]
    fn transaction_control_runs_unasked_only_on_a_session_of_its_own() {
        use AgentSession::{Own, Shared};
        use SqlDecision::{Approve, Refuse, Run};
        let cases = [
            (
                AgentAccess::Auto,
                "postgresql",
                "BEGIN; INSERT INTO t VALUES (1); COMMIT;",
                [Approve, Run],
            ),
            (
                AgentAccess::Auto,
                "mysql",
                "START TRANSACTION; UPDATE t SET a = 1 WHERE id = 1; COMMIT",
                [Approve, Run],
            ),
            (
                AgentAccess::Auto,
                "sqlite",
                "BEGIN; INSERT INTO t VALUES (1); ROLLBACK",
                [Approve, Run],
            ),
            (AgentAccess::Auto, "postgresql", "COMMIT", [Approve, Run]),
            (
                AgentAccess::Auto,
                "postgresql",
                "SAVEPOINT a; INSERT INTO t VALUES (1); RELEASE SAVEPOINT a",
                [Approve, Run],
            ),
            (
                AgentAccess::Auto,
                "postgresql",
                "BEGIN; DELETE FROM t; COMMIT",
                [Approve, Approve],
            ),
            (
                AgentAccess::Auto,
                "postgresql",
                "BEGIN; DROP TABLE t; COMMIT",
                [Approve, Approve],
            ),
            (
                AgentAccess::Auto,
                "postgresql",
                "SET search_path TO app; INSERT INTO t VALUES (1)",
                [Approve, Run],
            ),
            (
                AgentAccess::Auto,
                "postgresql",
                "SET ROLE postgres",
                [Approve, Approve],
            ),
            (
                AgentAccess::Auto,
                "mysql",
                "USE shop; INSERT INTO t VALUES (1)",
                [Approve, Run],
            ),
            // A COMMIT would end the read-only transaction that guards the rest.
            (
                AgentAccess::ReadOnly,
                "postgresql",
                "COMMIT; SELECT 1",
                [Refuse, Refuse],
            ),
            (AgentAccess::ReadOnly, "mysql", "USE shop", [Refuse, Refuse]),
            (
                AgentAccess::Ask,
                "postgresql",
                "BEGIN; INSERT INTO t VALUES (1); COMMIT",
                [Approve, Approve],
            ),
        ];
        for (access, dialect, sql, expected) in cases {
            let got = [Shared, Own]
                .map(|session| sql_decision_for_session(access, Some(dialect), sql, session));
            assert_eq!(got, expected, "{access:?} {dialect}: {sql}");
        }
    }

    #[test]
    fn ordinary_reads_stay_reads_at_every_level() {
        let reads = [
            (
                "postgresql",
                "SELECT lower(name), count(*) FROM t GROUP BY 1",
            ),
            ("postgresql", "WITH x AS (SELECT 1) SELECT * FROM x"),
            ("postgresql", "SHOW search_path"),
            ("postgresql", "EXPLAIN SELECT * FROM t"),
            ("postgresql", "TABLE t"),
            // The guard's ROLLBACK undoes it, so it cannot leak into the user's session.
            ("postgresql", "SET search_path TO app, public"),
            ("mysql", "SHOW TABLES"),
            ("mysql", "DESCRIBE t"),
            ("mysql", "EXPLAIN SELECT * FROM t"),
            ("sqlite", "PRAGMA table_info(t)"),
            ("sqlite", "PRAGMA main.index_list('t');"),
            ("sqlite", "PRAGMA foreign_keys"),
            ("redis", "GET k"),
            ("redis", "ZREVRANGEBYSCORE z +inf -inf"),
            ("redis", "OBJECT ENCODING k"),
            ("redis", "SINTER a b"),
            (
                "mongodb",
                r#"{"aggregate":"c","pipeline":[{"$match":{}}],"cursor":{}}"#,
            ),
        ];
        for (dialect, sql) in reads {
            assert_eq!(
                sql_decision(AgentAccess::ReadOnly, Some(dialect), sql),
                SqlDecision::Run,
                "{dialect}: {sql}"
            );
        }
        let not_reads = [
            (
                "postgresql",
                "SET search_path TO app; DELETE FROM t WHERE id = 1",
            ),
            ("postgresql", "SET ROLE postgres"),
            ("postgresql", "EXPLAIN (ANALYZE) DELETE FROM t WHERE id = 1"),
            ("postgresql", "SELECT * INTO t2 FROM t"),
            (
                "postgresql",
                "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
            ),
            ("sqlite", "PRAGMA journal_mode(WAL)"),
            ("sqlite", "PRAGMA user_version = 3"),
            ("sqlite", "PRAGMA optimize"),
            ("sqlite", "PRAGMA table_info(t); DROP TABLE t"),
            ("redis", "OBJECT HELP\nSET k v"),
            ("redis", "XREADGROUP GROUP g c STREAMS s >"),
        ];
        for (dialect, sql) in not_reads {
            assert_eq!(
                sql_decision(AgentAccess::ReadOnly, Some(dialect), sql),
                SqlDecision::Refuse,
                "{dialect}: {sql}"
            );
        }
    }

    #[test]
    fn production_defaults_to_read_only_unless_chosen() {
        assert_eq!(
            AgentAccess::effective(None, Environment::Production),
            AgentAccess::ReadOnly
        );
        assert_eq!(
            AgentAccess::effective(None, Environment::Staging),
            AgentAccess::Ask
        );
        assert_eq!(
            AgentAccess::effective(Some(AgentAccess::Auto), Environment::Production),
            AgentAccess::Auto
        );
        assert_eq!(
            AgentAccess::effective(Some(AgentAccess::Off), Environment::Local),
            AgentAccess::Off
        );
    }

    #[test]
    fn read_only_guard_covers_single_session_drivers_only() {
        assert_eq!(
            read_only_guard("postgresql"),
            Some(("BEGIN READ ONLY", &["ROLLBACK"][..]))
        );
        assert!(read_only_guard("sqlite").is_some());
        assert_eq!(
            read_only_guard("mysql"),
            Some(("START TRANSACTION READ ONLY", &["ROLLBACK"][..]))
        );
        assert_eq!(read_only_guard("redis"), None);
    }
    #[test]
    fn sql_server_text_without_semicolons_never_hides_a_second_statement() {
        let second = [
            "DELETE FROM t",
            "ROLLBACK",
            "SHUTDOWN",
            "GRANT SELECT ON t TO u",
            "REVOKE SELECT ON t FROM u",
            "DENY SELECT ON t TO u",
            "KILL 5",
            "BACKUP DATABASE d TO DISK = 'x'",
            "RESTORE DATABASE d FROM DISK = 'x'",
            "DBCC CHECKDB",
            "WAITFOR DELAY '00:00:05'",
            "USE other",
            "TRUNCATE TABLE t",
            "ALTER TABLE t ADD c int",
            "CREATE TABLE x (a int)",
            "DROP TABLE t",
            "MERGE t USING u ON 1 = 1 WHEN MATCHED THEN DELETE",
            "COMMIT",
            "BEGIN TRAN",
            "SAVE TRAN s",
            "RECONFIGURE",
            "PRINT 'x'",
        ];
        let mut wrong = Vec::new();
        for statement in second {
            for lead in ["SELECT 1", "INSERT INTO a SELECT 1"] {
                let sql = format!("{lead} {statement}");
                for (access, expected) in [
                    (AgentAccess::ReadOnly, SqlDecision::Refuse),
                    (AgentAccess::Ask, SqlDecision::Approve),
                    (AgentAccess::Auto, SqlDecision::Approve),
                ] {
                    for session in [AgentSession::Shared, AgentSession::Own] {
                        let got = sql_decision_for_session(access, Some("mssql"), &sql, session);
                        if got != expected {
                            wrong.push(format!("{access:?} {session:?} {sql} => {got:?}"));
                        }
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        assert_eq!(
            sql_decision(
                AgentAccess::Auto,
                Some("mssql"),
                "INSERT INTO a (x) SELECT 1"
            ),
            SqlDecision::Run
        );
    }

    #[test]
    fn one_decision_judges_every_piece_the_executor_will_run() {
        for (dialect, sql) in [
            ("redis", "GET a;SET b 1"),
            ("mongodb", "db.c.find({});{\"drop\":\"c\"}"),
            ("turso", "SELECT 1 /* /* */ ; DELETE FROM t; -- */"),
            ("sqlite", "SELECT 1 /* /* */ ; DELETE FROM t; -- */"),
            ("postgresql", "SELECT 1 /* /* */ ; DELETE FROM t; -- */"),
        ] {
            assert_eq!(
                sql_decision(AgentAccess::ReadOnly, Some(dialect), sql),
                SqlDecision::Refuse,
                "{dialect}: {sql}"
            );
        }
    }

    #[test]
    fn session_temporary_objects_and_catalog_databases_ask() {
        use SqlDecision::{Approve, Run};
        let cases = [
            (
                "postgresql",
                "CREATE TEMP TABLE x (a int)",
                None,
                [Approve, Run],
            ),
            (
                "postgresql",
                "CREATE TEMPORARY TABLE x AS SELECT 1",
                None,
                [Approve, Run],
            ),
            (
                "mysql",
                "CREATE TEMPORARY TABLE x (a int)",
                None,
                [Approve, Run],
            ),
            (
                "postgresql",
                "CREATE TEMP VIEW v AS SELECT 1",
                None,
                [Approve, Run],
            ),
            ("postgresql", "CREATE TABLE x (a int)", None, [Run, Run]),
            (
                "mysql",
                "UPDATE user SET plugin = 'x' WHERE user = 'a'",
                Some("mysql"),
                [Approve, Approve],
            ),
            (
                "mysql",
                "UPDATE user SET plugin = 'x' WHERE user = 'a'",
                Some("MySQL"),
                [Approve, Approve],
            ),
            (
                "mysql",
                "DELETE FROM setup_actors WHERE host = 'a'",
                Some("performance_schema"),
                [Approve, Approve],
            ),
            (
                "mysql",
                "UPDATE t SET a = 1 WHERE id = 1",
                Some("sys"),
                [Approve, Approve],
            ),
            (
                "mysql",
                "UPDATE t SET a = 1 WHERE id = 1",
                Some("information_schema"),
                [Approve, Approve],
            ),
            (
                "mysql",
                "UPDATE t SET a = 1 WHERE id = 1",
                Some("shop"),
                [Run, Run],
            ),
            ("mysql", "UPDATE t SET a = 1 WHERE id = 1", None, [Run, Run]),
            (
                "mysql",
                "USE mysql; UPDATE user SET plugin = 'x' WHERE user = 'a'",
                None,
                [Approve, Approve],
            ),
            (
                "mysql",
                "USE shop; UPDATE t SET a = 1 WHERE id = 1",
                None,
                [Approve, Run],
            ),
        ];
        for (dialect, sql, database, expected) in cases {
            let got = [AgentSession::Shared, AgentSession::Own].map(|session| {
                sql_decision_in_database(AgentAccess::Auto, Some(dialect), sql, session, database)
            });
            assert_eq!(got, expected, "{dialect} {database:?}: {sql}");
        }
    }

    #[test]
    fn filters_that_cannot_tell_rows_apart_ask() {
        use SqlDecision::{Approve, Run};
        let cases = [
            ("DELETE FROM t WHERE 1 IN (1)", Approve),
            ("DELETE FROM t WHERE 1 BETWEEN 0 AND 2", Approve),
            ("DELETE FROM t WHERE id IS NOT NULL OR id IS NULL", Approve),
            ("DELETE FROM t WHERE id IS NOT NULL", Approve),
            ("DELETE FROM t WHERE id = id", Approve),
            ("DELETE FROM t WHERE id = 1 OR 1 = 1", Approve),
            ("DELETE FROM t WHERE id = id + 0", Approve),
            ("DELETE FROM t WHERE name LIKE '%'", Approve),
            ("DELETE FROM t WHERE EXISTS (SELECT 1)", Approve),
            ("DELETE FROM t WHERE 'a' = 'a' AND 2 > 1", Approve),
            (
                "UPDATE t SET a = 1 WHERE now() > now() - interval '1 day'",
                Approve,
            ),
            ("DELETE FROM t WHERE id = 5", Run),
            ("DELETE FROM t WHERE id = $1", Run),
            ("DELETE FROM t WHERE status IN ('a', 'b')", Run),
            (
                "DELETE FROM t WHERE created_at < now() - interval '1 day'",
                Run,
            ),
            ("DELETE FROM t WHERE a = 1 OR b = 2", Run),
            ("DELETE FROM t WHERE a = 1 AND 1 = 1", Run),
            ("DELETE FROM t WHERE lower(name) = 'x'", Run),
            ("DELETE FROM t WHERE deleted_at IS NULL", Run),
            ("DELETE FROM t WHERE t.id = u.t_id AND u.k = 1", Run),
            ("DELETE FROM t WHERE x BETWEEN 1 AND 5", Run),
            (
                "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.t_id = t.id)",
                Run,
            ),
            ("DELETE FROM t WHERE id IN (SELECT t_id FROM u)", Run),
            ("UPDATE t SET a = 1 WHERE id > 1 AND true", Run),
        ];
        let wrong: Vec<_> = cases
            .iter()
            .filter(|(sql, expected)| {
                sql_decision(AgentAccess::Auto, Some("postgresql"), sql) != *expected
            })
            .map(|(sql, expected)| format!("{sql} (expected {expected:?})"))
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn redis_expiry_that_deletes_a_key_asks() {
        use SqlDecision::{Approve, Run};
        for (sql, expected) in [
            ("EXPIRE k 600", Approve),
            ("PEXPIREAT k 99999999999999", Approve),
            ("GETEX k EX 100", Approve),
            ("SET k v PX 500", Approve),
            ("SETEX k 1 v", Approve),
            ("PSETEX k 900 v", Approve),
            ("SET k v EX 60", Run),
            ("SETEX k 60 v", Run),
            ("PERSIST k", Run),
        ] {
            assert_eq!(
                sql_decision(AgentAccess::Auto, Some("redis"), sql),
                expected,
                "{sql}"
            );
        }
    }
}
