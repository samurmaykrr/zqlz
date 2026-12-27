//! The objects panel: what it lists, and the rows of each kind.

mod kinds;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use zqlz_core::{
    ObjectsPanelAction, ObjectsPanelColumn, ObjectsPanelData, ObjectsPanelManifest,
    ObjectsPanelObjectKind, ObjectsPanelObjectRef, ObjectsPanelRow, Result, Value, ZqlzError,
    format_byte_size,
};

use crate::ClickHouseConnection;
use crate::sql::quote_identifier;
use kinds::{Action, CREATE, Column, KINDS, Kind, SERVER_ACTIONS, Scope, Shown};

const NOTHING: &str = "-";

/// The columns of each table in the `system` database, which differ between versions.
#[derive(Debug, Default)]
pub(crate) struct SystemTables(HashMap<String, HashSet<String>>);

impl SystemTables {
    fn has(&self, kind: &Kind) -> bool {
        self.0
            .get(kind.table)
            .is_some_and(|columns| kind.needs.is_empty() || columns.contains(kind.needs))
    }

    fn has_column(&self, table: &str, column: &str) -> bool {
        self.0
            .get(table)
            .is_some_and(|columns| columns.contains(column))
    }
}

/// A value as one line of plain text.
pub(crate) fn cell_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Array(items) => items.iter().map(cell_text).collect::<Vec<_>>().join(", "),
        value => crate::types::value_text(value),
    }
}

fn shown_text(value: &Value, shown: Shown) -> String {
    let text = cell_text(value);
    let text = match shown {
        Shown::YesNo => match text.as_str() {
            "0" | "false" => "No".to_string(),
            "1" | "true" => "Yes".to_string(),
            _ => text,
        },
        Shown::Bytes => text.parse().map(format_byte_size).unwrap_or(text),
        Shown::Text | Shown::Number => text.trim().to_string(),
    };
    // The start of time stands for never.
    if text.is_empty() || text.starts_with("1970-01-01 00:00:00") {
        NOTHING.to_string()
    } else {
        text
    }
}

fn panel_columns(kind: &Kind) -> Vec<ObjectsPanelColumn> {
    let mut columns = vec![
        ObjectsPanelColumn::new("name", kind.name_title)
            .width(260.0)
            .min_width(120.0)
            .resizable(true)
            .sortable(),
    ];
    columns.extend(kind.columns.iter().map(|column| {
        let panel_column = ObjectsPanelColumn::new(column.id, column.title)
            .width(column.width)
            .min_width(60.0)
            .resizable(true)
            .sortable();
        match column.shown {
            Shown::Number | Shown::Bytes => panel_column.text_right(),
            Shown::Text | Shown::YesNo => panel_column,
        }
    }));
    columns
}

fn panel_action(action: &Action) -> ObjectsPanelAction {
    let group = match action.id {
        "open" | "design" | "rename" | "duplicate" => "open",
        "copy_name" | "copy_qualified_name" => "clipboard",
        "import" | "export" | "dump_sql_structure_data" | "dump_sql_structure" => "transfer",
        _ if action.destructive => "danger",
        _ => "manage",
    };
    let mut panel_action = ObjectsPanelAction::new(action.id, action.label).group(group);
    if let Some((form, mode)) = action.form {
        panel_action = panel_action.object_form(form, mode);
    }
    if action.single {
        panel_action = panel_action.single_selection();
    }
    if action.destructive {
        panel_action = panel_action.destructive();
    }
    if let Some((column, values)) = action.only_when {
        panel_action = panel_action.only_when(column, values);
    }
    panel_action
}

fn panel_kind(kind: &Kind) -> ObjectsPanelObjectKind {
    let mut actions: Vec<_> = kind.actions.iter().map(panel_action).collect();
    actions.push(
        ObjectsPanelAction::new("refresh", "Refresh")
            .group("refresh")
            .refreshes_objects_panel(),
    );
    let default_action = actions
        .iter()
        .find(|action| {
            matches!(action.id.as_str(), "open" | "design") && action.only_when.is_none()
        })
        .map(|action| action.id.clone());
    let mut panel_kind = ObjectsPanelObjectKind::new(kind.id, kind.singular, kind.plural)
        .icon_key(kind.icon)
        .columns(panel_columns(kind))
        .row_actions(actions);
    if let Some(action) = default_action {
        panel_kind = panel_kind.default_row_action(action);
    }
    if kind.advanced {
        panel_kind = panel_kind.advanced();
    }
    panel_kind
}

/// What this server has, given the system tables it has.
pub(crate) fn manifest(tables: &SystemTables) -> ObjectsPanelManifest {
    // Without knowing the system tables, showing everything beats showing nothing.
    let is_there = |kind: &Kind| tables.0.is_empty() || tables.has(kind);
    let mut toolbar_actions = vec![
        ObjectsPanelAction::new("refresh", "Refresh")
            .icon_key("refresh")
            .refreshes_objects_panel(),
    ];
    toolbar_actions.extend(
        CREATE
            .iter()
            .filter(|(id, _)| KINDS.iter().any(|kind| kind.id == *id && is_there(kind)))
            .map(|(id, action)| ObjectsPanelAction {
                id: format!("new_{}", action.id),
                ..panel_action(action)
                    .icon_key("create")
                    .create_object_kind(*id)
            }),
    );
    toolbar_actions.extend(SERVER_ACTIONS.iter().map(panel_action));
    ObjectsPanelManifest {
        object_kinds: KINDS
            .iter()
            .filter(|kind| is_there(kind))
            .map(panel_kind)
            .collect(),
        toolbar_actions,
    }
}

/// Columns that name an object but that older versions do not have, and what stands in for them.
const SINCE_LATER: &[(&str, &str, &str)] = &[
    ("grants", "is_wildcard", "0"),
    ("settings_changes", "type", "''"),
];

fn select(kind: &Kind, tables: &SystemTables) -> String {
    let or_empty = |sql: &str| {
        if sql.is_empty() {
            "''".to_string()
        } else {
            sql.to_string()
        }
    };
    let identity = |sql: &str| {
        SINCE_LATER
            .iter()
            .filter(|(table, column, _)| kind.table == *table && !tables.has_column(table, column))
            .fold(or_empty(sql), |sql, (_, column, stand_in)| {
                sql.replace(column, stand_in)
            })
    };
    let mut selected = vec![
        identity(kind.name),
        or_empty(kind.database),
        identity(kind.signature),
    ];
    selected.extend(kind.columns.iter().map(|column: &Column| {
        if !tables.has_column(kind.table, column.needs) {
            "NULL".to_string()
        } else if column.sql == column.id {
            quote_identifier(column.sql)
        } else {
            column.sql.to_string()
        }
    }));
    let mut conditions = Vec::new();
    if kind.scope == Scope::Database {
        conditions.push("database = ?".to_string());
    }
    if !kind.filter.is_empty() {
        conditions.push(format!("({})", kind.filter));
    }
    let condition = if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    };
    format!(
        "SELECT {} FROM system.{}{condition} {}",
        selected.join(", "),
        quote_identifier(kind.table),
        kind.tail
    )
}

const NO_KEEPER: &str = "There is no Zookeeper configuration";

/// A kind that cannot be read, often for want of a privilege, says so instead of taking the
/// whole panel down.
fn unavailable_row(kind: &Kind, error: &ZqlzError) -> ObjectsPanelRow {
    let mut values: BTreeMap<String, String> = kind
        .columns
        .iter()
        .map(|column| (column.id.to_string(), NOTHING.to_string()))
        .collect();
    values.insert("name".to_string(), "Metadata unavailable".to_string());
    if let Some(widest) = kind
        .columns
        .iter()
        .max_by(|left, right| left.width.total_cmp(&right.width))
    {
        values.insert(widest.id.to_string(), error.to_string());
    }
    ObjectsPanelRow {
        name: "Metadata unavailable".to_string(),
        schema: None,
        object_type: kind.id.to_string(),
        object_ref: None,
        values,
        redis_database_index: None,
        key_value_info: None,
    }
}

impl ClickHouseConnection {
    pub(crate) async fn system_tables(&self) -> Result<Arc<SystemTables>> {
        if let Some(tables) = self.known_system_tables() {
            return Ok(tables);
        }
        self.read_system_tables().await
    }

    /// Reads them again: the server makes log tables when it first has something to log.
    pub(crate) async fn read_system_tables(&self) -> Result<Arc<SystemTables>> {
        let result = self
            .read_catalog(
                "SELECT table, name FROM system.columns WHERE database = 'system'",
                &[],
            )
            .await?;
        let mut tables = SystemTables::default();
        for row in &result.rows {
            if let (Some(table), Some(column)) = (
                row.get(0).and_then(Value::as_str),
                row.get(1).and_then(Value::as_str),
            ) {
                tables
                    .0
                    .entry(table.to_string())
                    .or_default()
                    .insert(column.to_string());
            }
        }
        let tables = Arc::new(tables);
        self.remember_system_tables(tables.clone());
        Ok(tables)
    }

    pub(crate) async fn panel_data(
        &self,
        schema: Option<&str>,
        kind_id: &str,
    ) -> Result<ObjectsPanelData> {
        let Some(kind) = KINDS.iter().find(|kind| kind.id == kind_id) else {
            return Ok(ObjectsPanelData::new(vec![ObjectsPanelColumn::new(
                "name", "Name",
            )]));
        };
        let mut data = ObjectsPanelData::new(panel_columns(kind));
        match self.panel_rows(schema, kind).await {
            Ok(rows) => data.rows = rows,
            // These are what a database is opened for, so their errors are for the app to show.
            Err(error) if matches!(kind.id, "database" | "table" | "view") => return Err(error),
            // Most servers run without Keeper, and then nothing can be queued in it.
            Err(error) if error.to_string().contains(NO_KEEPER) => {}
            Err(error) => {
                tracing::warn!(%error, kind = kind.id, "could not list ClickHouse objects");
                data.rows.push(unavailable_row(kind, &error));
            }
        }
        Ok(data)
    }

    async fn panel_rows(&self, schema: Option<&str>, kind: &Kind) -> Result<Vec<ObjectsPanelRow>> {
        let tables = self.system_tables().await?;
        if !tables.has(kind) {
            return Ok(Vec::new());
        }
        let params = match kind.scope {
            Scope::Database => vec![Value::String(schema.unwrap_or(self.database()).to_string())],
            Scope::Server => Vec::new(),
        };
        let result = self.read_catalog(&select(kind, &tables), &params).await?;
        Ok(result
            .rows
            .iter()
            .map(|row| {
                let text = |index: usize| row.get(index).map(cell_text).unwrap_or_default();
                let optional = |index: usize| Some(text(index)).filter(|text| !text.is_empty());
                let name = text(0);
                let database = optional(1);
                let mut values = BTreeMap::from([("name".to_string(), name.clone())]);
                for (index, column) in kind.columns.iter().enumerate() {
                    let value = row.get(index + 3).map_or_else(
                        || NOTHING.to_string(),
                        |value| shown_text(value, column.shown),
                    );
                    values.insert(column.id.to_string(), value);
                }
                ObjectsPanelRow {
                    object_ref: Some(
                        ObjectsPanelObjectRef::new(kind.id, name.clone())
                            .with_schema_option(database.clone())
                            .with_signature_option(optional(2)),
                    ),
                    name,
                    schema: database,
                    object_type: kind.id.to_string(),
                    values,
                    redis_database_index: None,
                    key_value_info: None,
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zqlz_core::ObjectFormMode;

    #[test]
    fn every_kind_is_consistent() {
        let manifest = manifest(&SystemTables::default());
        assert!(manifest.validate().is_ok());
        assert_eq!(manifest.object_kinds.len(), KINDS.len());
        for kind in KINDS {
            let mut seen = HashSet::from(["name"]);
            for column in kind.columns {
                assert!(
                    seen.insert(column.id),
                    "{} has {} twice",
                    kind.id,
                    column.id
                );
            }
        }
        for (id, _) in CREATE {
            assert!(KINDS.iter().any(|kind| kind.id == *id), "{id}");
        }
    }

    #[test]
    fn destructive_actions_go_through_a_form_that_asks() {
        for kind in KINDS {
            for action in kind.actions {
                assert_eq!(
                    action.destructive,
                    matches!(action.form, Some((_, ObjectFormMode::Drop))),
                    "{} {}",
                    kind.id,
                    action.id
                );
            }
        }
    }

    #[test]
    fn what_a_version_lacks_is_left_out() {
        let tables = SystemTables(HashMap::from([(
            "tables".to_string(),
            HashSet::from(["engine".to_string()]),
        )]));
        let kinds: Vec<_> = manifest(&tables)
            .object_kinds
            .into_iter()
            .map(|kind| kind.id)
            .collect();
        assert_eq!(kinds, ["table", "view", "materialized_view"]);
        let Some(view) = KINDS.iter().find(|kind| kind.id == "view") else {
            panic!("there are views");
        };
        assert!(select(view, &tables).starts_with("SELECT name, database, '', NULL, NULL"));
    }

    #[test]
    fn values_read_well() {
        assert_eq!(shown_text(&Value::Int64(1), Shown::YesNo), "Yes");
        assert_eq!(shown_text(&Value::Int64(2048), Shown::Bytes), "2.0 KB");
        assert_eq!(shown_text(&Value::Null, Shown::Bytes), "-");
        assert_eq!(
            shown_text(
                &Value::Array(vec![
                    Value::String("a".to_string()),
                    Value::String("b".to_string())
                ]),
                Shown::Text
            ),
            "a, b"
        );
    }
}
