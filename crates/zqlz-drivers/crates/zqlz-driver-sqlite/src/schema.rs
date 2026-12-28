//! SQLite schema introspection adapter.
//!
//! [`SqliteCatalog`] implements [`CatalogSource`]: it runs sqlite_master
//! queries and PRAGMAs and reports raw catalog records. All normalization,
//! composition, and objects-panel derivation are handled by the shared
//! `zqlz-schema-engine`, so this file holds only SQLite-specific catalog
//! access.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use rusqlite::Connection as RusqliteConnection;
use zqlz_core::{
    AutoIncrementRules, CatalogCapabilities, CatalogSource, ColumnInfo, ConstraintInfo,
    DatabaseInfo, DatabaseObject, Dependency, ForeignKeyInfo, FunctionInfo, IndexInfo,
    NamespaceModel, ObjectFormDdlRequest, ObjectFormSpec, ObjectFormSpecRequest, ObjectKindSupport,
    ObjectType, ObjectsPanelData, ObjectsPanelManifest, PanelExtraColumn, PrimaryKeyInfo,
    ProcedureInfo, QueryResult, RawColumnRow, RawConstraintRow, RawForeignKeyRow, RawIdentity,
    RawIndexRow, RawRelationRow, RawTriggerRow, RelationRef, Result, Row, SchemaInfo,
    SchemaIntrospection, SequenceInfo, TableDetails, TableInfo, TableType, TriggerInfo, TypeInfo,
    Value, ViewInfo, ZqlzError,
};

use crate::connection::{SqliteConnection, object_type_to_sqlite, run_sqlite_query};
use crate::worker::Worker;

/// SQLite keeps CHECK constraints only inside the stored `CREATE TABLE` text, so they are
/// read back from it. Strings, quoted identifiers and comments are skipped so a `CHECK`
/// inside one is not mistaken for a constraint.
fn check_constraints_from_sql(create_sql: &str) -> Vec<(Option<String>, String)> {
    let chars: Vec<char> = create_sql.chars().collect();
    let mut checks = Vec::new();
    let mut previous_words: Vec<String> = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        let character = chars[index];
        match character {
            '\'' | '"' | '`' | '[' => {
                let closing = if character == '[' { ']' } else { character };
                let start = index + 1;
                index += 1;
                while index < chars.len() {
                    if chars[index] == closing {
                        if closing != ']' && chars.get(index + 1) == Some(&closing) {
                            index += 2;
                            continue;
                        }
                        break;
                    }
                    index += 1;
                }
                if character != '\'' {
                    let quoted: String = chars[start..index.min(chars.len())].iter().collect();
                    previous_words.push(quoted);
                }
                index += 1;
            }
            '-' if chars.get(index + 1) == Some(&'-') => {
                while index < chars.len() && chars[index] != '\n' {
                    index += 1;
                }
            }
            '/' if chars.get(index + 1) == Some(&'*') => {
                index += 2;
                while index + 1 < chars.len() && !(chars[index] == '*' && chars[index + 1] == '/') {
                    index += 1;
                }
                index += 2;
            }
            _ if character.is_alphanumeric() || character == '_' => {
                let start = index;
                while index < chars.len() && (chars[index].is_alphanumeric() || chars[index] == '_')
                {
                    index += 1;
                }
                let word: String = chars[start..index].iter().collect();
                let is_check = word.eq_ignore_ascii_case("check");
                previous_words.push(word);
                if !is_check {
                    continue;
                }
                let mut cursor = index;
                while chars.get(cursor).is_some_and(|c| c.is_whitespace()) {
                    cursor += 1;
                }
                if chars.get(cursor) != Some(&'(') {
                    continue;
                }
                let body_start = cursor + 1;
                let mut depth = 1;
                cursor += 1;
                while cursor < chars.len() && depth > 0 {
                    match chars[cursor] {
                        '(' => depth += 1,
                        ')' => depth -= 1,
                        '\'' => {
                            cursor += 1;
                            while cursor < chars.len() && chars[cursor] != '\'' {
                                cursor += 1;
                            }
                        }
                        _ => {}
                    }
                    cursor += 1;
                }
                if depth != 0 {
                    break;
                }
                let expression: String = chars[body_start..cursor - 1].iter().collect();
                let name = match previous_words.as_slice() {
                    [.., keyword, name, _check] if keyword.eq_ignore_ascii_case("constraint") => {
                        Some(name.clone())
                    }
                    _ => None,
                };
                checks.push((name, expression.trim().to_string()));
                index = cursor;
            }
            _ => index += 1,
        }
    }
    checks
}

fn sqlite_string_literal(value: &str) -> String {
    value.replace('\'', "''")
}

/// Excludes SQLite's internal objects. `_` is a LIKE wildcard, so it has to be
/// escaped or user tables such as `sqlite3_meta` disappear too.
const NOT_INTERNAL_NAME: &str = "NOT LIKE 'sqlite\\_%' ESCAPE '\\'";

/// Reads one `table_xinfo` row starting at `base`, which is the offset of the
/// `cid` column — 0 for the bare PRAGMA, 1 when the bulk query prefixes the
/// relation name. Returns the row together with its `hidden` flag.
fn column_row(row: &Row, base: usize) -> (RawColumnRow, i64) {
    let ordinal = row.get(base).and_then(|v| v.as_i64()).unwrap_or(0);
    let name = row
        .get(base + 1)
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let data_type = row
        .get(base + 2)
        .and_then(|v| v.as_str())
        .unwrap_or("TEXT")
        .to_string();
    let is_nullable = row.get(base + 3).and_then(|v| v.as_i64()).unwrap_or(0) == 0;
    let default_value = row.get(base + 4).and_then(|v| {
        if v.is_null() {
            None
        } else {
            Some(v.to_string())
        }
    });
    let pk_ordinal = row.get(base + 5).and_then(|v| v.as_i64()).unwrap_or(0);
    let hidden = row.get(base + 6).and_then(|v| v.as_i64()).unwrap_or(0);

    let column = RawColumnRow {
        name,
        ordinal,
        data_type,
        is_nullable,
        default_value,
        primary_key_ordinal: (pk_ordinal > 0).then_some(pk_ordinal),
        is_generated_stored: hidden == 3,
        ..Default::default()
    };
    (column, hidden)
}

/// Turns one relation's `table_xinfo` rows into catalog columns.
///
/// Hidden virtual-table columns (`hidden` 1) are dropped and generated columns
/// (2 virtual, 3 stored) get their expression from the CREATE TABLE text.
/// Only the sole `INTEGER PRIMARY KEY` of a rowid table aliases the rowid, so
/// every other column — composite-key members, `WITHOUT ROWID` keys (whose
/// primary key is backed by an index) — is reported as not auto-increment.
fn finish_columns(
    rows: Vec<(RawColumnRow, i64)>,
    create_sql: Option<&str>,
    has_primary_key_index: bool,
) -> Vec<RawColumnRow> {
    let primary_key_count = rows
        .iter()
        .filter(|(column, _)| column.primary_key_ordinal.is_some())
        .count();
    let may_alias_rowid = primary_key_count == 1 && !has_primary_key_index;

    rows.into_iter()
        .filter(|(_, hidden)| *hidden != 1)
        .map(|(mut column, hidden)| {
            column.identity = if may_alias_rowid && column.primary_key_ordinal.is_some() {
                RawIdentity::Unknown
            } else {
                RawIdentity::None
            };
            if matches!(hidden, 2 | 3) {
                column.generation_expression =
                    create_sql.and_then(|sql| generated_column_expression(sql, &column.name));
            }
            column
        })
        .collect()
}

/// Byte offset, character and parenthesis depth of every character of `sql`
/// outside string literals, quoted identifiers and comments. A `(` carries the
/// depth outside it and its matching `)` the same depth.
fn structural_chars(sql: &str) -> Vec<(usize, char, usize)> {
    let mut structural = Vec::new();
    let mut depth = 0usize;
    let mut chars = sql.char_indices().peekable();
    while let Some((index, ch)) = chars.next() {
        match ch {
            '\'' | '"' | '`' | '[' => {
                let close = if ch == '[' { ']' } else { ch };
                while let Some((_, inner)) = chars.next() {
                    if inner == close {
                        if close != ']' && chars.peek().is_some_and(|(_, next)| *next == close) {
                            chars.next();
                        } else {
                            break;
                        }
                    }
                }
            }
            '-' if chars.peek().is_some_and(|(_, next)| *next == '-') => {
                for (_, inner) in chars.by_ref() {
                    if inner == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek().is_some_and(|(_, next)| *next == '*') => {
                chars.next();
                let mut previous = ' ';
                for (_, inner) in chars.by_ref() {
                    if previous == '*' && inner == '/' {
                        break;
                    }
                    previous = inner;
                }
            }
            '(' => {
                structural.push((index, ch, depth));
                depth += 1;
            }
            ')' => {
                depth = depth.saturating_sub(1);
                structural.push((index, ch, depth));
            }
            _ => structural.push((index, ch, depth)),
        }
    }
    structural
}

fn is_identifier_char(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_' || ch == '$'
}

/// Byte offset of `keyword` as a whole word at parenthesis depth 0, outside
/// quotes and comments.
fn find_top_level_keyword(sql: &str, keyword: &str) -> Option<usize> {
    structural_chars(sql)
        .into_iter()
        .filter(|(_, _, depth)| *depth == 0)
        .map(|(index, _, _)| index)
        .find(|&index| {
            sql.get(index..index + keyword.len())
                .is_some_and(|word| word.eq_ignore_ascii_case(keyword))
                && !sql[..index]
                    .chars()
                    .next_back()
                    .is_some_and(is_identifier_char)
                && !sql[index + keyword.len()..]
                    .chars()
                    .next()
                    .is_some_and(is_identifier_char)
        })
}

/// The comma-separated items of the first top-level parenthesized list in
/// `sql`, and the text after its closing parenthesis.
fn first_paren_list(sql: &str) -> Option<(Vec<&str>, &str)> {
    let structural = structural_chars(sql);
    let open = structural
        .iter()
        .find(|(_, ch, depth)| *ch == '(' && *depth == 0)?
        .0;
    let close = structural
        .iter()
        .find(|(index, ch, depth)| *index > open && *ch == ')' && *depth == 0)?
        .0;

    let mut items = Vec::new();
    let mut item_start = open + 1;
    for (index, _, _) in structural
        .iter()
        .filter(|(index, ch, depth)| *index > open && *index < close && *ch == ',' && *depth == 1)
    {
        items.push(sql[item_start..*index].trim());
        item_start = index + 1;
    }
    items.push(sql[item_start..close].trim());
    Some((items, &sql[close + 1..]))
}

/// Key parts and `WHERE` predicate of a `CREATE INDEX` statement.
fn parse_index_definition(sql: &str) -> Option<(Vec<String>, Option<String>)> {
    let (parts, tail) = first_paren_list(sql)?;
    let where_clause = find_top_level_keyword(tail, "WHERE").map(|index| {
        tail[index + "WHERE".len()..]
            .trim()
            .trim_end_matches(';')
            .trim()
            .to_string()
    });
    Some((
        parts.into_iter().map(ToString::to_string).collect(),
        where_clause,
    ))
}

/// The expression of generated column `column` in a `CREATE TABLE` statement.
fn generated_column_expression(create_sql: &str, column: &str) -> Option<String> {
    let (definitions, _) = first_paren_list(create_sql)?;
    let definition = definitions.into_iter().find(|definition| {
        let name = match definition.chars().next() {
            Some(quote @ ('"' | '`' | '[')) => {
                let close = if quote == '[' { ']' } else { quote };
                definition[1..]
                    .split(close)
                    .next()
                    .unwrap_or_default()
                    .to_string()
            }
            _ => definition
                .split(|c: char| c.is_whitespace())
                .next()
                .unwrap_or_default()
                .to_string(),
        };
        name.eq_ignore_ascii_case(column)
    })?;

    let after_as = &definition[find_top_level_keyword(definition, "AS")? + "AS".len()..];
    let (expression, _) = first_paren_list(after_as.trim_start())
        .filter(|_| after_as.trim_start().starts_with('('))?;
    Some(expression.join(", "))
}

/// Groups `foreign_key_list` rows into one key per constraint `id` (read at
/// `id_column`); `base` is the offset of the referenced-table column. A key that
/// references the parent's primary key implicitly (`REFERENCES parent`) has a
/// NULL `to` and comes back with no referenced columns for the caller to fill.
fn group_foreign_keys<'a>(
    table: &str,
    rows: impl IntoIterator<Item = &'a Row>,
    id_column: usize,
    base: usize,
) -> Vec<RawForeignKeyRow> {
    let mut groups: Vec<(i64, RawForeignKeyRow, bool)> = Vec::new();
    for row in rows {
        let id = row.get(id_column).and_then(|v| v.as_i64()).unwrap_or(0);
        let from_column = row
            .get(base + 1)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let to_column = row
            .get(base + 2)
            .and_then(|v| v.as_str())
            .map(ToString::to_string);

        let group_index = match groups.iter().position(|(group_id, _, _)| *group_id == id) {
            Some(index) => index,
            None => {
                groups.push((
                    id,
                    RawForeignKeyRow {
                        referenced_schema: Some("main".to_string()),
                        referenced_table: row
                            .get(base)
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string(),
                        on_update: row
                            .get(base + 3)
                            .and_then(|v| v.as_str())
                            .map(ToString::to_string),
                        on_delete: row
                            .get(base + 4)
                            .and_then(|v| v.as_str())
                            .map(ToString::to_string),
                        ..Default::default()
                    },
                    false,
                ));
                groups.len() - 1
            }
        };
        let (_, foreign_key, implicit) = &mut groups[group_index];
        foreign_key.columns.push(from_column);
        match to_column {
            Some(to_column) => foreign_key.referenced_columns.push(to_column),
            None => *implicit = true,
        }
    }

    let referenced_table_counts = groups.iter().fold(
        HashMap::<&str, usize>::new(),
        |mut counts, (_, foreign_key, _)| {
            *counts
                .entry(foreign_key.referenced_table.as_str())
                .or_default() += 1;
            counts
        },
    );
    let names: Vec<String> = groups
        .iter()
        .map(|(id, foreign_key, _)| {
            let referenced_table = foreign_key.referenced_table.as_str();
            if referenced_table_counts
                .get(referenced_table)
                .copied()
                .unwrap_or(0)
                > 1
            {
                format!("fk_{}_{}_{}", table, referenced_table, id)
            } else {
                format!("fk_{}_{}", table, referenced_table)
            }
        })
        .collect();

    groups
        .into_iter()
        .zip(names)
        .map(|((_, mut foreign_key, implicit), name)| {
            foreign_key.name = name;
            if implicit {
                foreign_key.referenced_columns.clear();
            }
            foreign_key
        })
        .collect()
}

fn classify_sqlite_table_type(create_sql: Option<&str>) -> TableType {
    match create_sql {
        Some(sql)
            if sql
                .trim_start()
                .to_ascii_uppercase()
                .starts_with("CREATE VIRTUAL TABLE") =>
        {
            TableType::VirtualTable
        }
        _ => TableType::Table,
    }
}

type TableSizes = HashMap<String, i64>;

/// SQLite implementation of the raw-catalog port.
pub struct SqliteCatalog {
    conn: Arc<Mutex<RusqliteConnection>>,
    worker: Worker,
    capabilities: CatalogCapabilities,
    /// Table sizes and the change stamp they were measured at.
    size_cache: Mutex<Option<(Vec<i64>, TableSizes)>>,
}

/// Measuring table sizes reads the whole file while holding the connection, so a
/// huge database must not stall connecting to it.
const SIZE_SCAN_BUDGET: Duration = Duration::from_secs(3);

impl SqliteCatalog {
    pub(crate) fn new(conn: Arc<Mutex<RusqliteConnection>>, worker: Worker) -> Self {
        let capabilities = CatalogCapabilities {
            driver_id: "sqlite".to_string(),
            server_version: None,
            namespaces: NamespaceModel::SingleNamespace {
                name: "main".to_string(),
            },
            objects: ObjectKindSupport {
                tables: true,
                views: true,
                triggers: true,
                ..ObjectKindSupport::NONE
            },
            auto_increment: AutoIncrementRules {
                default_markers: Vec::new(),
                integer_primary_key: true,
            },
            stored_source: vec![ObjectType::Table, ObjectType::View, ObjectType::Trigger],
            deferrable_constraints: false,
            panel_extras: vec![PanelExtraColumn {
                kind_id: "table".to_string(),
                extra_key: "size".to_string(),
                title: "Size".to_string(),
                align_right: true,
            }],
        };
        Self {
            conn,
            worker,
            capabilities,
            size_cache: Mutex::new(None),
        }
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let conn = self.conn.clone();
        let (sql, params) = (sql.to_string(), params.to_vec());
        self.worker
            .run(move || run_sqlite_query(&conn.lock(), &sql, &params))
            .await
    }

    async fn count_map(&self, sql: &str) -> HashMap<String, i64> {
        match self.query(sql, &[]).await {
            Ok(result) => result
                .rows
                .iter()
                .filter_map(|row| Some((row.get(0)?.as_str()?.to_string(), row.get(1)?.as_i64()?)))
                .collect(),
            Err(_) => HashMap::new(),
        }
    }

    async fn row_estimates(&self) -> HashMap<String, i64> {
        let stat1_missing = self
            .query(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_stat1' LIMIT 1",
                &[],
            )
            .await
            .map(|result| result.rows.is_empty())
            .unwrap_or(true);
        if stat1_missing {
            return HashMap::new();
        }
        self.count_map(
            "SELECT tbl, MAX(CAST(substr(stat, 1, instr(stat || ' ', ' ') - 1) AS INTEGER))
             FROM sqlite_stat1
             GROUP BY tbl",
        )
        .await
    }

    async fn index_counts(&self) -> HashMap<String, i64> {
        self.count_map(
            "SELECT tbl_name, COUNT(*)
             FROM sqlite_master
             WHERE type = 'index'
               AND name NOT LIKE 'sqlite\\_autoindex\\_%' ESCAPE '\\'
             GROUP BY tbl_name",
        )
        .await
    }

    async fn trigger_counts(&self) -> HashMap<String, i64> {
        self.count_map(
            "SELECT tbl_name, COUNT(*)
             FROM sqlite_master
             WHERE type = 'trigger'
             GROUP BY tbl_name",
        )
        .await
    }

    /// Bytes each table occupies on disk, its indexes included.
    ///
    /// `dbstat` reports every b-tree page in the file, so this is the real
    /// footprint rather than an estimate. Loading the panel asks for the sizes
    /// several times over, so the result is kept until the database changes.
    async fn table_sizes(&self) -> Result<HashMap<String, i64>> {
        let stamp = self.change_stamp().await?;
        if let Some((cached_stamp, sizes)) = self.size_cache.lock().as_ref()
            && *cached_stamp == stamp
        {
            return Ok(sizes.clone());
        }

        let sizes = self.scan_table_sizes().await?;
        *self.size_cache.lock() = Some((stamp, sizes.clone()));
        Ok(sizes)
    }

    /// Differs whenever the contents may have: `total_changes` covers this
    /// connection's writes, `data_version` everyone else's, and `schema_version`
    /// DDL and VACUUM.
    async fn change_stamp(&self) -> Result<Vec<i64>> {
        let result = self
            .query(
                "SELECT total_changes(),
                    (SELECT data_version FROM pragma_data_version),
                    (SELECT schema_version FROM pragma_schema_version)",
                &[],
            )
            .await?;
        Ok(result
            .rows
            .first()
            .map(|row| {
                (0..3)
                    .filter_map(|index| row.get(index)?.as_i64())
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn scan_table_sizes(&self) -> Result<HashMap<String, i64>> {
        // Virtual tables keep their data in shadow tables, whose pages count
        // towards the virtual table that owns them.
        let shadow_owners = self.shadow_table_owners().await;
        let table_by_tree: HashMap<String, String> = self
            .query(
                &format!(
                    "SELECT name, tbl_name FROM sqlite_master
                     WHERE type IN ('table', 'index') AND tbl_name {NOT_INTERNAL_NAME}"
                ),
                &[],
            )
            .await?
            .rows
            .iter()
            .filter_map(|row| {
                let table = row.get(1)?.as_str()?;
                let owner = shadow_owners.get(table).map_or(table, String::as_str);
                Some((row.get(0)?.as_str()?.to_string(), owner.to_string()))
            })
            .collect();

        let conn = self.conn.clone();
        self.worker
            .run(move || {
                let query_error = |error: rusqlite::Error| ZqlzError::Query(error.to_string());
                let conn = conn.lock();
                let mut statement = conn
                    .prepare("SELECT name, pgsize FROM dbstat")
                    .map_err(query_error)?;
                let mut pages = statement.query([]).map_err(query_error)?;
                let started = Instant::now();
                let mut sizes = HashMap::new();
                while let Some(page) = pages.next().map_err(query_error)? {
                    // ponytail: past the budget sizes stay unknown; scan on a second
                    // connection if users need them on databases this large.
                    if started.elapsed() > SIZE_SCAN_BUDGET {
                        tracing::warn!(
                            "Table sizes skipped: the database is too large to scan quickly"
                        );
                        return Ok(HashMap::new());
                    }
                    let tree: String = page.get(0).map_err(query_error)?;
                    let bytes: i64 = page.get(1).map_err(query_error)?;
                    if let Some(table) = table_by_tree.get(&tree) {
                        *sizes.entry(table.clone()).or_insert(0) += bytes;
                    }
                }
                Ok(sizes)
            })
            .await
    }

    /// Maps each virtual-table shadow table to the virtual table that owns it.
    ///
    /// `pragma_table_list` reports the type directly, so only the reported shadow
    /// tables and virtual tables are considered; the owner is then matched by the
    /// documented `<virtual>_<suffix>` naming.
    async fn shadow_table_owners(&self) -> HashMap<String, String> {
        let owners = match self
            .query("SELECT name, type FROM pragma_table_list", &[])
            .await
        {
            Ok(result) => result
                .rows
                .iter()
                .filter_map(|row| {
                    Some((
                        row.get(0)?.as_str()?.to_string(),
                        row.get(1)?.as_str()?.to_string(),
                    ))
                })
                .collect::<Vec<_>>(),
            Err(error) => {
                tracing::warn!(%error, "Failed to list SQLite shadow tables");
                return HashMap::new();
            }
        };

        let virtual_tables: Vec<&str> = owners
            .iter()
            .filter(|(_, kind)| kind == "virtual")
            .map(|(name, _)| name.as_str())
            .collect();

        owners
            .iter()
            .filter(|(_, kind)| kind == "shadow")
            .filter_map(|(shadow, _)| {
                virtual_tables
                    .iter()
                    .filter(|virtual_table| {
                        shadow
                            .strip_prefix(*virtual_table)
                            .is_some_and(|suffix| suffix.starts_with('_'))
                    })
                    // The longest prefix wins when one virtual table's name is a
                    // prefix of another's (`docs` vs `docs_extra`).
                    .max_by_key(|virtual_table| virtual_table.len())
                    .map(|virtual_table| (shadow.clone(), (*virtual_table).to_string()))
            })
            .collect()
    }

    async fn object_sql(&self, object_type: &str, name: &str) -> Result<Option<String>> {
        let result = self
            .query(
                "SELECT sql FROM sqlite_master WHERE type = ? AND name = ?",
                &[
                    Value::String(object_type.to_string()),
                    Value::String(name.to_string()),
                ],
            )
            .await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0).and_then(|v| v.as_str()).map(ToString::to_string)))
    }

    /// Fills the referenced columns of keys that name only the parent table,
    /// which SQLite resolves to the parent's primary key.
    async fn resolve_implicit_references(
        &self,
        foreign_keys: &mut [RawForeignKeyRow],
    ) -> Result<()> {
        for foreign_key in foreign_keys
            .iter_mut()
            .filter(|foreign_key| foreign_key.referenced_columns.is_empty())
        {
            let result = self
                .query(
                    "SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk",
                    &[Value::String(foreign_key.referenced_table.clone())],
                )
                .await?;
            foreign_key.referenced_columns = result
                .rows
                .iter()
                .filter_map(|row| row.get(0).and_then(|v| v.as_str()).map(ToString::to_string))
                .collect();
        }
        Ok(())
    }
}

#[async_trait]
impl CatalogSource for SqliteCatalog {
    fn capabilities(&self) -> &CatalogCapabilities {
        &self.capabilities
    }

    async fn fetch_relations(&self, _schema: Option<&str>) -> Result<Vec<RawRelationRow>> {
        let result = self.query(
            &format!(
                "SELECT name, type, sql FROM sqlite_master WHERE type IN ('table', 'view') AND name {NOT_INTERNAL_NAME} ORDER BY name"
            ),
            &[],
        ).await?;

        let row_estimates = self.row_estimates().await;
        let index_counts = self.index_counts().await;
        let trigger_counts = self.trigger_counts().await;

        let mut relations = Vec::with_capacity(result.rows.len());
        for row in &result.rows {
            let name = row
                .get(0)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let object_type = row.get(1).and_then(|v| v.as_str()).unwrap_or("table");
            let create_sql = row.get(2).and_then(|v| v.as_str());
            let table_type = if object_type == "view" {
                TableType::View
            } else {
                classify_sqlite_table_type(create_sql)
            };

            let mut relation = RawRelationRow::new(name.clone(), table_type);
            relation.schema = Some("main".to_string());
            relation.row_estimate = row_estimates.get(&name).copied();
            relation.index_count = index_counts.get(&name).copied();
            relation.trigger_count = trigger_counts.get(&name).copied();
            if object_type == "view" {
                relation.view_definition = create_sql.map(ToString::to_string);
            }
            relations.push(relation);
        }

        Ok(relations)
    }

    async fn fetch_relation_sizes(&self, _schema: Option<&str>) -> Result<HashMap<String, i64>> {
        // A missing size must not cost the user the whole table list.
        Ok(self.table_sizes().await.unwrap_or_else(|error| {
            tracing::warn!(%error, "Failed to measure SQLite table sizes");
            HashMap::new()
        }))
    }

    async fn fetch_columns(&self, relation: &RelationRef) -> Result<Vec<RawColumnRow>> {
        let result = self
            .query(
                &format!(
                    "PRAGMA table_xinfo('{}')",
                    sqlite_string_literal(&relation.name)
                ),
                &[],
            )
            .await?;
        let rows: Vec<(RawColumnRow, i64)> =
            result.rows.iter().map(|row| column_row(row, 0)).collect();

        let has_primary_key_index = !self
            .query(
                "SELECT 1 FROM pragma_index_list(?) WHERE origin = 'pk'",
                &[Value::String(relation.name.clone())],
            )
            .await?
            .rows
            .is_empty();
        let create_sql = if rows.iter().any(|(_, hidden)| matches!(hidden, 2 | 3)) {
            self.object_sql("table", &relation.name).await?
        } else {
            None
        };

        Ok(finish_columns(
            rows,
            create_sql.as_deref(),
            has_primary_key_index,
        ))
    }

    async fn fetch_all_columns(
        &self,
        _schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<RawColumnRow>>>> {
        // `pragma_table_xinfo` as a table-valued function turns what is otherwise one
        // PRAGMA per relation into a single statement. Available since SQLite 3.16;
        // the bundled build is far newer.
        //
        // Virtual tables are excluded deliberately: if their module isn't compiled
        // into this build (fts5 is not among the enabled features), the TVF raises
        // and aborts the WHOLE statement, which would leave every table without
        // columns. They keep using the per-relation path, which has a DDL-based
        // fallback for exactly this case.
        let result = match self.query(
            &format!(
                "SELECT m.name, p.cid, p.name, p.type, p.\"notnull\", p.dflt_value, p.pk, p.hidden,
                        CASE WHEN p.pk > 0
                             THEN EXISTS (SELECT 1 FROM pragma_index_list(m.name) i WHERE i.origin = 'pk')
                        END,
                        CASE WHEN p.hidden IN (2, 3) THEN m.sql END
                 FROM sqlite_master m
                 JOIN pragma_table_xinfo(m.name) p
                 WHERE m.type IN ('table', 'view')
                   AND m.name {NOT_INTERNAL_NAME}
                   AND (m.sql IS NULL OR upper(ltrim(m.sql)) NOT LIKE 'CREATE VIRTUAL TABLE%')
                 ORDER BY m.name, p.cid"
            ),
            &[],
        ).await {
            Ok(result) => result,
            // One unreadable relation fails the whole statement, so degrade to the
            // per-relation path rather than reporting a schema with no columns.
            Err(error) => {
                tracing::warn!(%error, "Bulk column fetch failed; falling back to per-table PRAGMA");
                return Ok(None);
            }
        };

        let mut rows_by_relation: HashMap<
            String,
            (Vec<(RawColumnRow, i64)>, Option<String>, bool),
        > = HashMap::new();
        for row in &result.rows {
            let Some(table) = row.get(0).and_then(|value| value.as_str()) else {
                continue;
            };
            let (rows, create_sql, has_primary_key_index) =
                rows_by_relation.entry(table.to_string()).or_default();
            rows.push(column_row(row, 1));
            *has_primary_key_index |= row.get(8).and_then(|v| v.as_i64()).unwrap_or(0) == 1;
            if create_sql.is_none() {
                *create_sql = row.get(9).and_then(|v| v.as_str()).map(ToString::to_string);
            }
        }

        Ok(Some(
            rows_by_relation
                .into_iter()
                .map(|(table, (rows, create_sql, has_primary_key_index))| {
                    let columns =
                        finish_columns(rows, create_sql.as_deref(), has_primary_key_index);
                    (table, columns)
                })
                .collect(),
        ))
    }

    async fn fetch_indexes(&self, relation: &RelationRef) -> Result<Vec<RawIndexRow>> {
        let result = self
            .query(
                &format!(
                    "PRAGMA index_list('{}')",
                    sqlite_string_literal(&relation.name)
                ),
                &[],
            )
            .await?;

        let mut indexes = Vec::new();
        for row in &result.rows {
            let name = match row.get(1).and_then(|v| v.as_str()) {
                Some(name) => name.to_string(),
                None => continue,
            };
            let is_unique = row.get(2).and_then(|v| v.as_i64()).unwrap_or(0) == 1;
            let origin = row.get(3).and_then(|v| v.as_str()).unwrap_or("c");
            let is_partial = row.get(4).and_then(|v| v.as_i64()).unwrap_or(0) == 1;

            let columns_result = self
                .query(
                    &format!("PRAGMA index_info('{}')", sqlite_string_literal(&name)),
                    &[],
                )
                .await?;
            // Expression key parts have no column name.
            let named_columns: Vec<Option<String>> = columns_result
                .rows
                .iter()
                .map(|row| row.get(2).and_then(|v| v.as_str()).map(ToString::to_string))
                .collect();

            let (columns, where_clause) = if is_partial || named_columns.iter().any(Option::is_none)
            {
                let definition = self
                    .object_sql("index", &name)
                    .await?
                    .and_then(|sql| parse_index_definition(&sql));
                let (parts, predicate) = definition.unwrap_or_default();
                // An expression part is reported by its text, which matches no
                // column, so the index is never taken as a row identity; when the
                // text is unavailable the key is reported empty for the same reason.
                let columns = named_columns
                    .into_iter()
                    .enumerate()
                    .map(|(position, column)| column.or_else(|| parts.get(position).cloned()))
                    .collect::<Option<Vec<String>>>()
                    .unwrap_or_default();
                // A partial index skips rows, so it must never read as a full key
                // even if its predicate cannot be recovered.
                let where_clause = is_partial.then(|| predicate.unwrap_or_default());
                (columns, where_clause)
            } else {
                (named_columns.into_iter().flatten().collect(), None)
            };

            indexes.push(RawIndexRow {
                name,
                columns,
                is_unique,
                is_primary: origin == "pk",
                method: Some("btree".to_string()),
                where_clause,
                ..Default::default()
            });
        }

        Ok(indexes)
    }

    async fn fetch_constraints(&self, relation: &RelationRef) -> Result<Vec<RawConstraintRow>> {
        let result = self
            .query(
                &format!(
                    "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = '{}'",
                    sqlite_string_literal(&relation.name)
                ),
                &[],
            )
            .await?;
        let Some(create_sql) = result
            .rows
            .first()
            .and_then(|row| row.get(0))
            .and_then(|value| value.as_str())
        else {
            return Ok(Vec::new());
        };
        Ok(check_constraints_from_sql(create_sql)
            .into_iter()
            .enumerate()
            .map(|(position, (name, expression))| RawConstraintRow {
                name: name.unwrap_or_else(|| format!("check_{}", position + 1)),
                kind: "CHECK".to_string(),
                columns: Vec::new(),
                definition: Some(expression),
            })
            .collect())
    }

    async fn fetch_foreign_keys(&self, relation: &RelationRef) -> Result<Vec<RawForeignKeyRow>> {
        let result = self
            .query(
                &format!(
                    "PRAGMA foreign_key_list('{}')",
                    sqlite_string_literal(&relation.name)
                ),
                &[],
            )
            .await?;

        let mut foreign_keys = group_foreign_keys(&relation.name, &result.rows, 0, 2);
        self.resolve_implicit_references(&mut foreign_keys).await?;
        Ok(foreign_keys)
    }

    async fn fetch_all_foreign_keys(
        &self,
        _schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<RawForeignKeyRow>>>> {
        let result = match self
            .query(
                &format!(
                "SELECT m.name, f.id, f.\"table\", f.\"from\", f.\"to\", f.on_update, f.on_delete
                 FROM sqlite_master m
                 JOIN pragma_foreign_key_list(m.name) f
                 WHERE m.type = 'table'
                   AND m.name {NOT_INTERNAL_NAME}
                   AND (m.sql IS NULL OR upper(ltrim(m.sql)) NOT LIKE 'CREATE VIRTUAL TABLE%')
                 ORDER BY m.name, f.id, f.seq"
            ),
                &[],
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                tracing::warn!(%error, "Bulk foreign key fetch failed; falling back to per-table PRAGMA");
                return Ok(None);
            }
        };

        let mut rows_by_relation: HashMap<&str, Vec<&Row>> = HashMap::new();
        for row in &result.rows {
            let Some(table) = row.get(0).and_then(|value| value.as_str()) else {
                continue;
            };
            rows_by_relation.entry(table).or_default().push(row);
        }

        let mut foreign_keys_by_relation = HashMap::with_capacity(rows_by_relation.len());
        for (table, rows) in rows_by_relation {
            let mut foreign_keys = group_foreign_keys(table, rows, 1, 2);
            self.resolve_implicit_references(&mut foreign_keys).await?;
            foreign_keys_by_relation.insert(table.to_string(), foreign_keys);
        }

        Ok(Some(foreign_keys_by_relation))
    }

    async fn fetch_triggers(
        &self,
        _schema: Option<&str>,
        table: Option<&str>,
    ) -> Result<Vec<RawTriggerRow>> {
        let sql = match table {
            Some(table) => format!(
                "SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = '{}' ORDER BY name",
                sqlite_string_literal(table)
            ),
            None => {
                "SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'trigger' ORDER BY name"
                    .to_string()
            }
        };
        let result = self.query(&sql, &[]).await?;

        Ok(result
            .rows
            .iter()
            .map(|row| RawTriggerRow {
                schema: Some("main".to_string()),
                name: row
                    .get(0)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                table_name: row
                    .get(1)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                timing: None,
                events: Vec::new(),
                for_each: None,
                definition: row.get(2).and_then(|v| v.as_str()).map(ToString::to_string),
                enabled: true,
            })
            .collect())
    }

    async fn fetch_object_source(&self, object: &DatabaseObject) -> Result<Option<String>> {
        let sqlite_type = match object_type_to_sqlite(&object.object_type) {
            Ok(sqlite_type) => sqlite_type,
            Err(_) => return Ok(None),
        };
        let result = self
            .query(
                "SELECT sql FROM sqlite_master WHERE name = ? AND type = ?",
                &[
                    Value::String(object.name.clone()),
                    Value::String(sqlite_type.to_string()),
                ],
            )
            .await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0).and_then(|v| v.as_str()).map(ToString::to_string)))
    }
}

/// Object kinds SQLite actually lists via `sqlite_master`: tables, views, and
/// triggers. Structured introspection is delegated to the shared
/// `zqlz-schema-engine`; only the runtime-refinement hooks are overridden here.
#[async_trait]
impl SchemaIntrospection for SqliteConnection {
    fn object_kind_support(&self) -> Option<ObjectKindSupport> {
        Some(crate::driver::OBJECT_KINDS)
    }

    fn default_schema_name(&self) -> Option<String> {
        Some("main".to_string())
    }

    async fn list_databases(&self) -> Result<Vec<DatabaseInfo>> {
        self.schema_engine.list_databases().await
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        self.schema_engine.list_schemas().await
    }

    async fn list_tables(&self, schema: Option<&str>) -> Result<Vec<TableInfo>> {
        self.schema_engine.list_tables(schema).await
    }

    async fn list_views(&self, schema: Option<&str>) -> Result<Vec<ViewInfo>> {
        self.schema_engine.list_views(schema).await
    }

    async fn list_materialized_views(&self, schema: Option<&str>) -> Result<Vec<ViewInfo>> {
        self.schema_engine.list_materialized_views(schema).await
    }

    async fn get_table(&self, schema: Option<&str>, name: &str) -> Result<TableDetails> {
        self.schema_engine.get_table(schema, name).await
    }

    async fn get_columns(&self, schema: Option<&str>, table: &str) -> Result<Vec<ColumnInfo>> {
        self.schema_engine.get_columns(schema, table).await
    }

    async fn list_all_columns(
        &self,
        schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<ColumnInfo>>>> {
        self.schema_engine.list_all_columns(schema).await
    }

    async fn list_all_foreign_keys(
        &self,
        schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<ForeignKeyInfo>>>> {
        self.schema_engine.list_all_foreign_keys(schema).await
    }

    async fn get_indexes(&self, schema: Option<&str>, table: &str) -> Result<Vec<IndexInfo>> {
        self.schema_engine.get_indexes(schema, table).await
    }

    async fn get_foreign_keys(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<ForeignKeyInfo>> {
        self.schema_engine.get_foreign_keys(schema, table).await
    }

    async fn get_primary_key(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Option<PrimaryKeyInfo>> {
        self.schema_engine.get_primary_key(schema, table).await
    }

    async fn get_constraints(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<ConstraintInfo>> {
        self.schema_engine.get_constraints(schema, table).await
    }

    async fn list_functions(&self, schema: Option<&str>) -> Result<Vec<FunctionInfo>> {
        self.schema_engine.list_functions(schema).await
    }

    async fn list_procedures(&self, schema: Option<&str>) -> Result<Vec<ProcedureInfo>> {
        self.schema_engine.list_procedures(schema).await
    }

    async fn list_triggers(
        &self,
        schema: Option<&str>,
        table: Option<&str>,
    ) -> Result<Vec<TriggerInfo>> {
        self.schema_engine.list_triggers(schema, table).await
    }

    async fn list_sequences(&self, schema: Option<&str>) -> Result<Vec<SequenceInfo>> {
        self.schema_engine.list_sequences(schema).await
    }

    async fn list_types(&self, schema: Option<&str>) -> Result<Vec<TypeInfo>> {
        self.schema_engine.list_types(schema).await
    }

    async fn generate_ddl(&self, object: &DatabaseObject) -> Result<String> {
        self.schema_engine.generate_ddl(object).await
    }

    async fn get_dependencies(&self, object: &DatabaseObject) -> Result<Vec<Dependency>> {
        self.schema_engine.get_dependencies(object).await
    }

    async fn list_tables_extended(&self, schema: Option<&str>) -> Result<ObjectsPanelData> {
        self.schema_engine.list_tables_extended(schema).await
    }

    async fn list_objects_panel_data_for_kind(
        &self,
        schema: Option<&str>,
        kind_id: &str,
    ) -> Result<ObjectsPanelData> {
        self.schema_engine
            .list_objects_panel_data_for_kind(schema, kind_id)
            .await
    }

    async fn list_objects_panel_manifest(
        &self,
        schema: Option<&str>,
    ) -> Result<ObjectsPanelManifest> {
        self.schema_engine.list_objects_panel_manifest(schema).await
    }

    async fn object_form_spec(
        &self,
        request: &ObjectFormSpecRequest,
    ) -> Result<Option<ObjectFormSpec>> {
        self.schema_engine.object_form_spec(request).await
    }

    async fn generate_object_form_ddl(
        &self,
        request: &ObjectFormDdlRequest,
    ) -> Result<Vec<String>> {
        self.schema_engine.generate_object_form_ddl(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zqlz_core::{Connection, unique_key_candidates};

    #[test]
    fn check_constraints_are_read_from_the_create_statement() {
        let sql = "CREATE TABLE t (id INTEGER, \"check (x)\" TEXT DEFAULT 'check (y)', \
                   qty INTEGER CHECK (qty >= 0 AND abs(qty) < (10)), \
                   CONSTRAINT price_positive CHECK(price > 0), price REAL -- check (z)\n)";
        assert_eq!(
            check_constraints_from_sql(sql),
            vec![
                (None, "qty >= 0 AND abs(qty) < (10)".to_string()),
                (Some("price_positive".to_string()), "price > 0".to_string()),
            ]
        );
    }

    async fn connection_with(statements: &[&str]) -> SqliteConnection {
        let connection = SqliteConnection::open(":memory:").expect("open sqlite memory db");
        for statement in statements {
            connection
                .execute(statement, &[])
                .await
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        connection
    }

    #[test]
    fn parses_index_parts_and_predicate() {
        let (parts, predicate) = parse_index_definition(
            "CREATE UNIQUE INDEX \"ux (odd)\" ON u(t, lower(e) DESC) WHERE deleted_at IS NULL AND note <> 'where'",
        )
        .expect("parse index");
        assert_eq!(parts, vec!["t", "lower(e) DESC"]);
        assert_eq!(
            predicate.as_deref(),
            Some("deleted_at IS NULL AND note <> 'where'")
        );
    }

    #[test]
    fn finds_generated_column_expression() {
        let sql = "CREATE TABLE g (a INT, \"b\" INTEGER GENERATED ALWAYS AS (a * 2, 1) VIRTUAL, c TEXT AS (upper('as')) STORED)";
        assert_eq!(
            generated_column_expression(sql, "b").as_deref(),
            Some("a * 2, 1")
        );
        assert_eq!(
            generated_column_expression(sql, "c").as_deref(),
            Some("upper('as')")
        );
        assert_eq!(generated_column_expression(sql, "a"), None);
    }

    #[tokio::test]
    async fn expression_and_partial_unique_indexes_are_not_row_keys() {
        let connection = connection_with(&[
            "CREATE TABLE u (t INT NOT NULL, e TEXT NOT NULL, deleted_at TEXT)",
            "CREATE UNIQUE INDEX ux_expr ON u (t, lower(e))",
            "CREATE UNIQUE INDEX ux_live ON u (e) WHERE deleted_at IS NULL",
        ])
        .await;
        let schema = connection.as_schema_introspection().expect("introspection");
        let indexes = schema.get_indexes(None, "u").await.expect("indexes");

        let expression = indexes
            .iter()
            .find(|index| index.name == "ux_expr")
            .expect("ux_expr");
        assert_eq!(expression.columns, vec!["t", "lower(e)"]);
        let partial = indexes
            .iter()
            .find(|index| index.name == "ux_live")
            .expect("ux_live");
        assert_eq!(partial.where_clause.as_deref(), Some("deleted_at IS NULL"));

        let key_columns: Vec<Vec<String>> = unique_key_candidates(&[], &indexes)
            .into_iter()
            .map(|(_, columns)| columns)
            .collect();
        assert_eq!(
            key_columns,
            vec![vec!["t".to_string(), "lower(e)".to_string()]]
        );
    }

    #[tokio::test]
    async fn only_a_rowid_alias_is_auto_increment() {
        let connection = connection_with(&[
            "CREATE TABLE plain (id INTEGER PRIMARY KEY, v TEXT)",
            "CREATE TABLE user_roles (user_id INTEGER NOT NULL, role_id INTEGER NOT NULL, PRIMARY KEY (user_id, role_id))",
            "CREATE TABLE wr (id INTEGER PRIMARY KEY, v TEXT) WITHOUT ROWID",
        ])
        .await;
        let schema = connection.as_schema_introspection().expect("introspection");

        let auto_increment = |columns: Vec<zqlz_core::ColumnInfo>| {
            columns
                .into_iter()
                .filter(|column| column.is_auto_increment)
                .map(|column| column.name)
                .collect::<Vec<_>>()
        };
        for (table, expected) in [
            ("plain", vec!["id"]),
            ("user_roles", vec![]),
            ("wr", vec![]),
        ] {
            let columns = schema.get_columns(None, table).await.expect("columns");
            assert_eq!(auto_increment(columns), expected, "per-table {table}");
        }

        let mut all = schema
            .list_all_columns(None)
            .await
            .expect("bulk columns")
            .expect("bulk supported");
        for (table, expected) in [
            ("plain", vec!["id"]),
            ("user_roles", vec![]),
            ("wr", vec![]),
        ] {
            let columns = all.remove(table).expect("table in bulk map");
            assert_eq!(auto_increment(columns), expected, "bulk {table}");
        }

        let wr_indexes = schema.get_indexes(None, "wr").await.expect("indexes");
        assert!(wr_indexes.iter().all(|index| index.is_primary));
    }

    #[tokio::test]
    async fn generated_columns_and_sqlite_prefixed_tables_are_listed() {
        let connection = connection_with(&[
            "CREATE TABLE g (a INT, b INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL, c INT AS (a + 1) STORED)",
            "CREATE TABLE sqlite3_meta (a)",
        ])
        .await;
        let schema = connection.as_schema_introspection().expect("introspection");

        let columns = schema.get_columns(None, "g").await.expect("columns");
        let generated: Vec<_> = columns
            .iter()
            .map(|column| {
                (
                    column.name.as_str(),
                    column.generation_expression.as_deref(),
                    column.is_generated_stored,
                )
            })
            .collect();
        assert_eq!(
            generated,
            vec![
                ("a", None, false),
                ("b", Some("a * 2"), false),
                ("c", Some("a + 1"), true)
            ]
        );
        let bulk = schema
            .list_all_columns(None)
            .await
            .expect("bulk columns")
            .expect("bulk supported");
        assert_eq!(bulk.get("g").map(Vec::len), Some(3));

        let tables = schema.list_tables(None).await.expect("tables");
        assert!(tables.iter().any(|table| table.name == "sqlite3_meta"));
    }

    #[tokio::test]
    async fn foreign_keys_are_grouped_and_implicit_references_resolved() {
        let connection = connection_with(&[
            "CREATE TABLE p (x INT, y INT, PRIMARY KEY (x, y))",
            "CREATE TABLE ch (id INTEGER PRIMARY KEY)",
            "CREATE TABLE c (px INT, py INT, a INT REFERENCES ch, b INT REFERENCES ch(id),
                FOREIGN KEY (px, py) REFERENCES p (x, y))",
        ])
        .await;
        let schema = connection.as_schema_introspection().expect("introspection");

        let mut per_table = schema
            .get_foreign_keys(None, "c")
            .await
            .expect("foreign keys");
        let mut bulk = schema
            .list_all_foreign_keys(None)
            .await
            .expect("bulk foreign keys")
            .expect("bulk supported")
            .remove("c")
            .expect("c in bulk map");
        for foreign_keys in [&mut per_table, &mut bulk] {
            foreign_keys.sort_by(|left, right| left.name.cmp(&right.name));
            let summary: Vec<_> = foreign_keys
                .iter()
                .map(|fk| {
                    (
                        fk.columns.clone(),
                        fk.referenced_table.clone(),
                        fk.referenced_columns.clone(),
                    )
                })
                .collect();
            assert_eq!(summary.len(), 3);
            assert!(summary.contains(&(
                vec!["px".into(), "py".into()],
                "p".into(),
                vec!["x".into(), "y".into()]
            )));
            assert!(summary.contains(&(vec!["a".into()], "ch".into(), vec!["id".into()])));
            assert!(summary.contains(&(vec!["b".into()], "ch".into(), vec!["id".into()])));
            let mut names: Vec<_> = foreign_keys.iter().map(|fk| fk.name.clone()).collect();
            names.dedup();
            assert_eq!(names.len(), 3, "names must be unique: {names:?}");
        }
    }

    fn catalog_with(sql: &str) -> SqliteCatalog {
        let conn = RusqliteConnection::open_in_memory().expect("open sqlite memory db");
        conn.execute_batch(sql).expect("seed");
        SqliteCatalog::new(Arc::new(Mutex::new(conn)), Worker::start().expect("worker"))
    }

    #[tokio::test]
    async fn virtual_table_sizes_include_their_shadow_tables() {
        let sizes = catalog_with(
            "CREATE TABLE plain (id INTEGER PRIMARY KEY, v TEXT);
             CREATE VIRTUAL TABLE docs USING fts5(body);
             INSERT INTO docs (body) VALUES ('hello');",
        )
        .table_sizes()
        .await
        .expect("sizes");

        assert!(sizes["docs"] > sizes["plain"], "{sizes:?}");
        assert!(!sizes.contains_key("docs_content"), "{sizes:?}");
    }

    #[tokio::test]
    async fn table_sizes_count_indexes_and_follow_writes() {
        let catalog = catalog_with(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
             CREATE TABLE indexed (id INTEGER PRIMARY KEY, v TEXT);
             CREATE INDEX indexed_v ON indexed (v);",
        );
        let before = catalog.table_sizes().await.expect("sizes");
        assert_eq!(before["indexed"], 2 * before["t"]);

        catalog
            .conn
            .lock()
            .execute_batch("INSERT INTO t (v) VALUES (hex(zeroblob(50000)))")
            .expect("insert");
        let after = catalog.table_sizes().await.expect("sizes");
        assert!(after["t"] > before["t"] + 100_000 - 4096, "{after:?}");
    }

    #[tokio::test]
    async fn table_sizes_are_remembered_until_the_database_changes() {
        let catalog = catalog_with("CREATE TABLE t (id INTEGER PRIMARY KEY)");
        catalog.table_sizes().await.expect("sizes");
        let remembered = HashMap::from([("t".to_string(), 1)]);
        if let Some((_, sizes)) = catalog.size_cache.lock().as_mut() {
            sizes.clone_from(&remembered);
        }
        assert_eq!(catalog.table_sizes().await.expect("sizes"), remembered);

        catalog
            .conn
            .lock()
            .execute_batch("CREATE TABLE u (id INTEGER PRIMARY KEY)")
            .expect("create");
        assert!(
            catalog
                .table_sizes()
                .await
                .expect("sizes")
                .contains_key("u")
        );
    }
}
