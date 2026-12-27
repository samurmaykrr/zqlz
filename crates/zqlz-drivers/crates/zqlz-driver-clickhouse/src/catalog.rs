//! Reads what tables are made of from the `system` database.

use std::collections::HashMap;

use async_trait::async_trait;
use zqlz_core::{
    AutoIncrementRules, CatalogCapabilities, CatalogSource, NamespaceModel, RawColumnRow,
    RawConstraintRow, RawForeignKeyRow, RawIndexRow, RawRelationRow, RelationRef, Result, Row,
    TableType, Value,
};

use crate::connection::CatalogReader;
use crate::types;

const COLUMNS: &str = "SELECT name, position, type, default_kind, default_expression, comment, \
     is_in_primary_key, table FROM system.columns WHERE database = ?";

const RELATIONS: &str = "SELECT name, engine, total_rows, total_bytes, comment, as_select \
     FROM system.tables WHERE database = ? AND is_temporary = 0";

pub(crate) struct ClickHouseCatalog {
    reader: CatalogReader,
    capabilities: CatalogCapabilities,
}

impl ClickHouseCatalog {
    pub(crate) fn new(reader: CatalogReader, version: String) -> Self {
        Self {
            reader,
            capabilities: CatalogCapabilities {
                driver_id: "clickhouse".to_string(),
                server_version: Some(version),
                namespaces: NamespaceModel::DatabasesOnly,
                objects: crate::driver::OBJECT_KINDS,
                auto_increment: AutoIncrementRules::default(),
                stored_source: Vec::new(),
                deferrable_constraints: false,
                panel_extras: Vec::new(),
            },
        }
    }

    fn database(&self, schema: Option<&str>) -> Value {
        Value::String(schema.unwrap_or(&self.reader.database).to_string())
    }

    async fn read_for(&self, sql: &str, relation: &RelationRef) -> Result<Vec<Row>> {
        let params = [
            self.database(relation.schema.as_deref()),
            Value::String(relation.name.clone()),
        ];
        Ok(self.reader.read(sql, &params).await?.rows)
    }
}

pub(crate) fn text(row: &Row, index: usize) -> String {
    row.get(index)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

pub(crate) fn some_text(row: &Row, index: usize) -> Option<String> {
    Some(text(row, index)).filter(|text| !text.is_empty())
}

/// A count, which the server keeps unsigned and the driver reads as a decimal when it is large.
pub(crate) fn count(row: &Row, index: usize) -> Option<i64> {
    let value = row.get(index)?;
    value
        .as_i64()
        .or_else(|| types::value_text(value).parse().ok())
}

fn is_set(row: &Row, index: usize) -> bool {
    count(row, index).unwrap_or(0) != 0
}

pub(crate) fn table_type(engine: &str) -> TableType {
    match engine {
        "View" => TableType::View,
        engine if engine.ends_with("View") => TableType::MaterializedView,
        engine if engine.starts_with("System") => TableType::System,
        _ => TableType::Table,
    }
}

fn relation_row(row: &Row, database: &str) -> RawRelationRow {
    let mut relation = RawRelationRow::new(text(row, 0), table_type(&text(row, 1)));
    relation.schema = Some(database.to_string());
    relation.row_estimate = count(row, 2);
    relation.size_bytes = count(row, 3);
    relation.comment = some_text(row, 4);
    relation.view_definition = some_text(row, 5);
    relation
}

fn column_row(row: &Row) -> RawColumnRow {
    let data_type = text(row, 2);
    let (inner, is_nullable) = types::unwrap_type(&data_type);
    let (precision, scale) = types::precision_and_scale(inner);
    let expression = some_text(row, 4);
    let default_kind = text(row, 3);
    let is_computed = matches!(default_kind.as_str(), "MATERIALIZED" | "ALIAS");
    let ordinal = count(row, 1).unwrap_or(0);
    RawColumnRow {
        name: text(row, 0),
        ordinal,
        is_nullable,
        default_value: expression.clone().filter(|_| !is_computed),
        generation_expression: expression.filter(|_| is_computed),
        is_generated_stored: default_kind == "MATERIALIZED",
        max_length: types::max_length(inner),
        precision,
        scale,
        enum_values: types::enum_values(inner),
        comment: some_text(row, 5),
        primary_key_ordinal: is_set(row, 6).then_some(ordinal.max(1)),
        data_type,
        ..Default::default()
    }
}

/// The `CHECK` and `ASSUME` constraints in the statement that made a table. Only the newest
/// versions list them in a table of their own.
fn declared_constraints(create_statement: &str) -> Vec<RawConstraintRow> {
    let Some(open) = create_statement.find('(') else {
        return Vec::new();
    };
    let body = &create_statement[open + 1..];
    types::split_arguments(body)
        .into_iter()
        .filter_map(|part| {
            let declared = part.trim().strip_prefix("CONSTRAINT ")?.trim_start();
            let (name, rest) = match declared.strip_prefix('`') {
                Some(quoted) => quoted.split_once('`')?,
                None => declared.split_once(' ')?,
            };
            let rest = rest.trim();
            let (kind, expression) = rest.split_once(' ')?;
            matches!(kind, "CHECK" | "ASSUME").then(|| RawConstraintRow {
                name: name.to_string(),
                kind: "CHECK".to_string(),
                columns: Vec::new(),
                definition: Some(format!("{kind} {}", clause_end(expression))),
            })
        })
        .collect()
}

/// The last constraint is followed by the end of the list and the rest of the statement.
fn clause_end(expression: &str) -> &str {
    let mut depth = 0_i32;
    let mut quote: Option<char> = None;
    let mut is_escaped = false;
    for (index, character) in expression.char_indices() {
        if is_escaped {
            is_escaped = false;
            continue;
        }
        match (quote, character) {
            (Some(_), '\\') => is_escaped = true,
            (Some(current), _) if current == character => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '`' | '"') => quote = Some(character),
            (None, '(' | '[') => depth += 1,
            (None, ')' | ']') if depth == 0 => return expression[..index].trim_end(),
            (None, ')' | ']') => depth -= 1,
            _ => {}
        }
    }
    expression.trim_end()
}

#[async_trait]
impl CatalogSource for ClickHouseCatalog {
    fn capabilities(&self) -> &CatalogCapabilities {
        &self.capabilities
    }

    async fn fetch_relations(&self, schema: Option<&str>) -> Result<Vec<RawRelationRow>> {
        let database = schema.unwrap_or(&self.reader.database);
        let result = self
            .reader
            .read(
                &format!("{RELATIONS} ORDER BY name"),
                &[self.database(schema)],
            )
            .await?;
        Ok(result
            .rows
            .iter()
            .map(|row| relation_row(row, database))
            .collect())
    }

    async fn fetch_columns(&self, relation: &RelationRef) -> Result<Vec<RawColumnRow>> {
        let rows = self
            .read_for(
                &format!("{COLUMNS} AND table = ? ORDER BY position"),
                relation,
            )
            .await?;
        Ok(rows.iter().map(column_row).collect())
    }

    async fn fetch_all_columns(
        &self,
        schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<RawColumnRow>>>> {
        let result = self
            .reader
            .read(
                &format!("{COLUMNS} ORDER BY table, position"),
                &[self.database(schema)],
            )
            .await?;
        let mut columns: HashMap<String, Vec<RawColumnRow>> = HashMap::new();
        for row in &result.rows {
            columns
                .entry(text(row, 7))
                .or_default()
                .push(column_row(row));
        }
        Ok(Some(columns))
    }

    async fn fetch_all_foreign_keys(
        &self,
        _schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<RawForeignKeyRow>>>> {
        // There are none, which is not the same as not knowing.
        Ok(Some(HashMap::new()))
    }

    async fn fetch_indexes(&self, relation: &RelationRef) -> Result<Vec<RawIndexRow>> {
        let rows = self
            .read_for(
                "SELECT name, expr, type_full, granularity FROM system.data_skipping_indices \
                 WHERE database = ? AND table = ? ORDER BY name",
                relation,
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| RawIndexRow {
                name: text(row, 0),
                // What it covers is an expression, of which a plain list of columns is one kind.
                columns: types::split_arguments(&text(row, 1))
                    .into_iter()
                    .map(|column| column.trim().to_string())
                    .collect(),
                method: some_text(row, 2),
                comment: count(row, 3).map(|granularity| format!("GRANULARITY {granularity}")),
                ..Default::default()
            })
            .collect())
    }

    async fn fetch_constraints(&self, relation: &RelationRef) -> Result<Vec<RawConstraintRow>> {
        let rows = self
            .read_for(
                "SELECT primary_key, create_table_query FROM system.tables \
                 WHERE database = ? AND name = ?",
                relation,
            )
            .await?;
        let Some(row) = rows.first() else {
            return Ok(Vec::new());
        };
        let mut constraints = Vec::new();
        if let Some(key) = some_text(row, 0) {
            constraints.push(RawConstraintRow {
                name: "PRIMARY KEY".to_string(),
                kind: "PRIMARY KEY".to_string(),
                columns: types::split_arguments(&key)
                    .into_iter()
                    .map(|column| column.trim().trim_matches('`').to_string())
                    .collect(),
                // It sorts the table and finds rows, but does not keep them apart.
                definition: Some(format!("PRIMARY KEY ({key})")),
            });
        }
        constraints.extend(declared_constraints(&text(row, 1)));
        Ok(constraints)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constraints_are_read_from_the_statement() {
        let constraints = declared_constraints(
            "CREATE TABLE d.t (`a` Int32, `b` String DEFAULT 'x, )', CONSTRAINT positive CHECK a > 0, CONSTRAINT `is it` ASSUME (a % 2) = length(')')) ENGINE = MergeTree ORDER BY a",
        );
        let found: Vec<_> = constraints
            .iter()
            .map(|constraint| {
                (
                    constraint.name.as_str(),
                    constraint.definition.as_deref().unwrap_or_default(),
                )
            })
            .collect();
        assert_eq!(
            found,
            [
                ("positive", "CHECK a > 0"),
                ("is it", "ASSUME (a % 2) = length(')')")
            ]
        );
    }

    #[test]
    fn computed_columns_are_not_defaults() {
        let row = |kind: &str, data_type: &str| {
            column_row(&Row::new(
                Vec::new(),
                vec![
                    Value::String("c".to_string()),
                    Value::Int64(1),
                    Value::String(data_type.to_string()),
                    Value::String(kind.to_string()),
                    Value::String("a + 1".to_string()),
                    Value::String(String::new()),
                    Value::Int64(0),
                    Value::String("t".to_string()),
                ],
            ))
        };
        let default = row("DEFAULT", "LowCardinality(Nullable(String))");
        assert_eq!(default.default_value.as_deref(), Some("a + 1"));
        assert!(default.is_nullable);
        assert_eq!(default.primary_key_ordinal, None);
        let stored = row("MATERIALIZED", "Decimal(10, 2)");
        assert_eq!(stored.default_value, None);
        assert_eq!(stored.generation_expression.as_deref(), Some("a + 1"));
        assert!(stored.is_generated_stored);
        assert_eq!((stored.precision, stored.scale), (Some(10), Some(2)));
        assert!(!row("ALIAS", "Int32").is_generated_stored);
    }
}
