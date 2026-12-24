//! Identifier quoting, and the names this driver gives DuckDB's namespaces.
//!
//! DuckDB nests deeper than the shared `schema.object` model: an attached database holds
//! schemas, and since 2.0 a schema can hold schemas. A namespace is therefore named by its
//! dotted path: `lab`, `lab.inner` or, in an attached database, `sales.main`. A part that
//! itself contains a dot or a quote is written quoted, so the path reads back unambiguously.

use duckdb::Connection;
use zqlz_core::{Result, SqlObjectName, ZqlzError};

pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

pub(crate) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// `namespace.name` as SQL, each part quoted.
pub(crate) fn qualified(namespace: Option<&str>, name: &str) -> String {
    match namespace.filter(|namespace| !namespace.is_empty()) {
        Some(namespace) => format!("{}.{}", quote_path(namespace), quote(name)),
        None => quote(name),
    }
}

pub(crate) fn render(name: &SqlObjectName) -> String {
    qualified(name.namespace.as_deref(), &name.name)
}

/// A namespace path as SQL, each part quoted.
pub(crate) fn quote_path(path: &str) -> String {
    split_path(path)
        .iter()
        .map(|part| quote(part))
        .collect::<Vec<_>>()
        .join(".")
}

pub(crate) fn join_path<'a>(parts: impl IntoIterator<Item = &'a str>) -> String {
    parts
        .into_iter()
        .map(|part| {
            if part.contains(['.', '"']) {
                quote(part)
            } else {
                part.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

pub(crate) fn split_path(path: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut part = String::new();
    let mut quoted = false;
    let mut chars = path.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                part.push('"');
                chars.next();
            }
            '"' => quoted = !quoted,
            '.' if !quoted => parts.push(std::mem::take(&mut part)),
            c => part.push(c),
        }
    }
    parts.push(part);
    parts
}

/// A schema of the open database or of an attached one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Namespace {
    /// How the app names it; see the module documentation.
    pub id: String,
    pub database: String,
    pub schema_oid: i64,
    /// The schema's own name, without its parents.
    pub schema: String,
    pub comment: Option<String>,
    /// Whether it belongs to the database the connection was opened on.
    pub home: bool,
}

/// Every namespace holding user objects: the opened database first, `main` before the rest.
pub(crate) fn namespaces(connection: &Connection, home: &str) -> Result<Vec<Namespace>> {
    let mut statement = connection
        .prepare(
            "WITH RECURSIVE schemas AS (
                SELECT database_name, oid, schema_name, comment, internal, [schema_name] AS path
                FROM duckdb_schemas() WHERE parent_schema_oid IS NULL
                UNION ALL
                SELECT child.database_name, child.oid, child.schema_name, child.comment,
                       child.internal, list_append(parent.path, child.schema_name)
                FROM duckdb_schemas() child
                JOIN schemas parent ON child.parent_schema_oid = parent.oid
                                   AND child.database_name = parent.database_name
             )
             SELECT database_name, oid, schema_name, comment, to_json(path)::VARCHAR
             FROM schemas
             WHERE database_name <> 'system'
               AND (NOT internal OR schema_name = 'main')
               AND (database_name <> 'temp' OR EXISTS (
                    SELECT 1 FROM duckdb_tables() WHERE database_name = 'temp'
                    UNION ALL
                    SELECT 1 FROM duckdb_views() WHERE database_name = 'temp' AND NOT internal
                    UNION ALL
                    SELECT 1 FROM duckdb_sequences() WHERE database_name = 'temp'))
             ORDER BY database_name <> ?1, database_name, path <> ['main'], path",
        )
        .map_err(|error| ZqlzError::Other(error.to_string()))?;
    let rows = statement
        .query_map([home], |row| {
            let database: String = row.get(0)?;
            let path: String = row.get(4)?;
            let path: Vec<String> = serde_json::from_str(&path).unwrap_or_default();
            let is_home = database == home;
            let parts = (!is_home)
                .then_some(database.as_str())
                .into_iter()
                .chain(path.iter().map(String::as_str));
            Ok(Namespace {
                id: join_path(parts),
                schema_oid: row.get(1)?,
                schema: row.get(2)?,
                comment: row.get(3)?,
                home: is_home,
                database,
            })
        })
        .map_err(|error| ZqlzError::Other(error.to_string()))?;
    rows.collect::<duckdb::Result<_>>()
        .map_err(|error| ZqlzError::Other(error.to_string()))
}

/// Finds the namespace a caller means: its id, a database's name for that database's `main`,
/// or an id with the opened database written out.
pub(crate) fn find_namespace<'a>(
    namespaces: &'a [Namespace],
    name: Option<&str>,
    home: &str,
) -> Option<&'a Namespace> {
    let name = name
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or("main");
    let by_id = |id: &str| {
        namespaces
            .iter()
            .find(|namespace| namespace.id == id)
            .or_else(|| {
                namespaces
                    .iter()
                    .find(|namespace| namespace.id.eq_ignore_ascii_case(id))
            })
    };
    by_id(name).or_else(|| {
        let parts = split_path(name);
        let (first, rest) = parts.split_first()?;
        let first_is_home = first.eq_ignore_ascii_case(home);
        match (first_is_home, rest) {
            (true, []) => by_id("main"),
            (true, rest) => by_id(&join_path(rest.iter().map(String::as_str))),
            (false, []) => by_id(&join_path([first.as_str(), "main"])),
            (false, _) => None,
        }
    })
}
