//! The objects panel: which kinds of object DuckDB has, what is listed for each, and what can be
//! done with a row.
//!
//! A kind is a query over the catalog functions. Its columns are read by the panel column ids;
//! `database_name` and `schema_oid`, where a kind lives in a schema, name the schema, and
//! `signature` tells apart objects that share a name.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use zqlz_core::{
    ObjectFormMode, ObjectsPanelAction, ObjectsPanelColumn, ObjectsPanelData, ObjectsPanelManifest,
    ObjectsPanelObjectKind, ObjectsPanelObjectRef, ObjectsPanelRow, Result, Row, Value,
    format_byte_size,
};

use crate::connection::Session;
use crate::schema::{Cells, index_keys, index_method};

struct Kind {
    id: &'static str,
    singular: &'static str,
    plural: &'static str,
    icon: &'static str,
    advanced: bool,
    in_schema: bool,
    columns: &'static [Column],
    query: &'static str,
    actions: Vec<ObjectsPanelAction>,
    default_action: Option<&'static str>,
}

/// Id, title and width. Ids ending in `_bytes` hold sizes; those and `_count` align right.
type Column = (&'static str, &'static str, f32);

fn action(id: &str, label: &str, group: &str) -> ObjectsPanelAction {
    ObjectsPanelAction::new(id, label).group(group)
}

/// An action that opens one of the forms in `forms` for the selected row.
fn form(
    id: &str,
    label: &str,
    group: &str,
    kind: &str,
    mode: ObjectFormMode,
) -> ObjectsPanelAction {
    let action = action(id, label, group)
        .single_selection()
        .object_form(kind, mode);
    if mode == ObjectFormMode::Drop {
        action.destructive()
    } else {
        action
    }
}

fn copy_and_refresh() -> [ObjectsPanelAction; 3] {
    [
        action("copy_name", "Copy Name", "clipboard"),
        action("copy_qualified_name", "Copy Qualified Name", "clipboard"),
        action("refresh", "Refresh", "system"),
    ]
}

fn with_common(actions: Vec<ObjectsPanelAction>) -> Vec<ObjectsPanelAction> {
    actions.into_iter().chain(copy_and_refresh()).collect()
}

fn open_and_design() -> [ObjectsPanelAction; 2] {
    [
        action("open", "Open", "open"),
        action("design", "Design", "open").single_selection(),
    ]
}

fn comment_action() -> ObjectsPanelAction {
    form(
        "comment",
        "Comment…",
        "modify",
        "comment",
        ObjectFormMode::Edit,
    )
}

static KINDS: LazyLock<Vec<Kind>> = LazyLock::new(|| {
    use ObjectFormMode::{Create, Drop, Edit};
    let refresh = || vec![action("refresh", "Refresh", "system")];
    let macro_actions = || {
        with_common(vec![
            action("open", "Open", "open"),
            action("design", "Design", "open").single_selection(),
            form("edit_macro", "Edit Overloads…", "modify", "function", Edit),
            comment_action(),
            action("view_history", "View History", "metadata").single_selection(),
            form("drop_macro", "Drop…", "danger", "function", Drop),
        ])
    };
    let type_actions = || {
        with_common(vec![
            action("design", "Design", "open").single_selection(),
            comment_action(),
            form("drop_type", "Drop…", "danger", "type", Drop),
        ])
    };

    vec![
        Kind {
            id: "table",
            singular: "Table",
            plural: "Tables",
            icon: "table",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 250.0),
                ("schema_name", "Schema", 140.0),
                ("row_count", "Rows (estimated)", 130.0),
                ("column_count", "Columns", 90.0),
                ("index_count", "Indexes", 90.0),
                ("trigger_count", "Triggers", 90.0),
                ("primary_key", "Primary Key", 100.0),
                ("temporary", "Temporary", 100.0),
                ("comment", "Comment", 240.0),
            ],
            query: "SELECT database_name, schema_oid, table_name AS name,
                           estimated_size AS row_count, column_count, index_count,
                           (SELECT count(*) FROM duckdb_triggers() g
                            WHERE g.database_name = t.database_name
                              AND g.schema_oid = t.schema_oid
                              AND g.table_name = t.table_name) AS trigger_count,
                           has_primary_key AS primary_key, temporary, comment
                    FROM duckdb_tables() t WHERE NOT internal ORDER BY table_name",
            actions: open_and_design()
                .into_iter()
                .chain([
                    action("rename", "Rename", "modify").single_selection(),
                    action("duplicate", "Duplicate", "modify"),
                    form("add_column", "Add Column…", "modify", "column", Create),
                    form("change_column", "Change Column…", "modify", "column", Edit),
                    form("drop_column", "Drop Column…", "modify", "column", Drop),
                    form(
                        "primary_key",
                        "Set Primary Key…",
                        "modify",
                        "primary_key",
                        Create,
                    ),
                    comment_action(),
                    form("add_index", "Add Index…", "create", "index", Create),
                    form(
                        "add_fts_index",
                        "Add Full-Text Index…",
                        "create",
                        "fts_index",
                        Create,
                    ),
                    form(
                        "drop_fts_index",
                        "Drop Full-Text Index…",
                        "create",
                        "fts_index",
                        Drop,
                    ),
                    form("add_trigger", "Add Trigger…", "create", "trigger", Create),
                    action("import", "Import", "data").single_selection(),
                    action("export", "Export", "data"),
                    form(
                        "copy_from",
                        "Add Rows from File…",
                        "data",
                        "copy_from",
                        Create,
                    ),
                    form("copy_to", "Copy to File…", "data", "copy_to", Create),
                    action(
                        "dump_sql_structure_data",
                        "Dump SQL (Structure + Data)",
                        "data",
                    ),
                    action("dump_sql_structure", "Dump SQL (Structure Only)", "data"),
                    form("analyze", "Update Statistics…", "metadata", "analyze", Edit),
                    action("view_history", "View History", "metadata").single_selection(),
                    action("empty", "Empty", "danger").destructive(),
                    action("delete", "Delete", "danger").destructive(),
                    form(
                        "drop_cascade",
                        "Drop with Options…",
                        "danger",
                        "table",
                        Drop,
                    ),
                ])
                .chain(copy_and_refresh())
                .collect(),
            default_action: Some("open"),
        },
        Kind {
            id: "view",
            singular: "View",
            plural: "Views",
            icon: "view",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 250.0),
                ("schema_name", "Schema", 140.0),
                ("column_count", "Columns", 90.0),
                ("temporary", "Temporary", 100.0),
                ("comment", "Comment", 240.0),
            ],
            query: "SELECT database_name, schema_oid, view_name AS name, column_count, temporary,
                           comment
                    FROM duckdb_views() WHERE NOT internal ORDER BY view_name",
            actions: open_and_design()
                .into_iter()
                .chain([
                    action("rename", "Rename", "modify").single_selection(),
                    action("duplicate", "Duplicate", "modify"),
                    comment_action(),
                    action("export", "Export", "data"),
                    form("copy_to", "Copy to File…", "data", "copy_to", Create),
                    action("view_history", "View History", "metadata").single_selection(),
                    action("delete", "Delete", "danger").destructive(),
                    form("drop_cascade", "Drop with Options…", "danger", "view", Drop),
                ])
                .chain(copy_and_refresh())
                .collect(),
            default_action: Some("open"),
        },
        Kind {
            id: "function",
            singular: "Macro",
            plural: "Macros",
            icon: "function",
            advanced: false,
            in_schema: true,
            columns: MACRO_COLUMNS,
            query: "SELECT database_name,
                           (SELECT min(oid) FROM duckdb_schemas() s
                            WHERE s.database_name = f.database_name
                              AND s.schema_name = f.schema_name) AS schema_oid,
                           function_name AS name,
                           string_agg('(' || array_to_string(parameters, ', ') || ')', ' '
                                      ORDER BY len(parameters)) AS arguments,
                           count(*) AS overload_count, any_value(comment) AS comment
                    FROM duckdb_functions() f
                    WHERE NOT internal AND function_type = 'macro'
                    GROUP BY ALL ORDER BY function_name",
            actions: macro_actions(),
            default_action: Some("open"),
        },
        Kind {
            id: "table_macro",
            singular: "Table Macro",
            plural: "Table Macros",
            icon: "function",
            advanced: false,
            in_schema: true,
            columns: MACRO_COLUMNS,
            query: "SELECT database_name,
                           (SELECT min(oid) FROM duckdb_schemas() s
                            WHERE s.database_name = f.database_name
                              AND s.schema_name = f.schema_name) AS schema_oid,
                           function_name AS name,
                           string_agg('(' || array_to_string(parameters, ', ') || ')', ' '
                                      ORDER BY len(parameters)) AS arguments,
                           count(*) AS overload_count, any_value(comment) AS comment
                    FROM duckdb_functions() f
                    WHERE NOT internal AND function_type = 'table_macro'
                    GROUP BY ALL ORDER BY function_name",
            // The app's own actions for a function know only the `function` kind.
            actions: with_common(vec![
                form(
                    "edit_macro",
                    "Edit Overloads…",
                    "modify",
                    "table_macro",
                    Edit,
                ),
                comment_action(),
                form("drop_macro", "Drop…", "danger", "table_macro", Drop),
            ]),
            default_action: Some("edit_macro"),
        },
        Kind {
            id: "trigger",
            singular: "Trigger",
            plural: "Triggers",
            icon: "trigger",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 220.0),
                ("schema_name", "Schema", 120.0),
                ("table_name", "Table", 180.0),
                ("timing", "Timing", 90.0),
                ("event", "Event", 90.0),
                ("columns", "Columns", 160.0),
                ("for_each", "For Each", 100.0),
                ("definition", "Definition", 360.0),
            ],
            query: "SELECT database_name, schema_oid, trigger_name AS name,
                           table_name, table_name AS signature, action_timing AS timing,
                           event_manipulation AS event, columns, for_each, sql AS definition
                    FROM duckdb_triggers() ORDER BY table_name, trigger_name",
            actions: open_and_design()
                .into_iter()
                .chain([
                    action("view_history", "View History", "metadata").single_selection(),
                    form("drop_trigger", "Drop…", "danger", "trigger", Drop),
                ])
                .chain(copy_and_refresh())
                .collect(),
            default_action: Some("open"),
        },
        Kind {
            id: "sequence",
            singular: "Sequence",
            plural: "Sequences",
            icon: "sequence",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 220.0),
                ("schema_name", "Schema", 120.0),
                ("last_value", "Last Value", 110.0),
                ("start_value", "Start", 90.0),
                ("increment_by", "Increment", 90.0),
                ("min_value", "Minimum", 100.0),
                ("max_value", "Maximum", 170.0),
                ("cycle", "Cycle", 70.0),
                ("temporary", "Temporary", 100.0),
                ("comment", "Comment", 200.0),
            ],
            query: "SELECT database_name, schema_oid, sequence_name AS name, last_value,
                           start_value, increment_by, min_value, max_value, cycle, temporary,
                           comment
                    FROM duckdb_sequences() ORDER BY sequence_name",
            actions: open_and_design()
                .into_iter()
                .chain([
                    form("own_sequence", "Tie to Table…", "modify", "sequence", Edit),
                    comment_action(),
                    form("drop_sequence", "Drop…", "danger", "sequence", Drop),
                ])
                .chain(copy_and_refresh())
                .collect(),
            default_action: Some("open"),
        },
        Kind {
            id: "enum",
            singular: "Enum",
            plural: "Enums",
            icon: "type",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 220.0),
                ("schema_name", "Schema", 120.0),
                ("value_count", "Values", 80.0),
                ("labels", "Labels", 360.0),
                ("comment", "Comment", 240.0),
            ],
            query: "SELECT database_name, schema_oid, type_name AS name,
                           len(labels) AS value_count, labels, comment
                    FROM duckdb_types() WHERE NOT internal AND logical_type = 'ENUM'
                    ORDER BY type_name",
            actions: type_actions(),
            default_action: Some("design"),
        },
        Kind {
            id: "type",
            singular: "Type",
            plural: "Types",
            icon: "type",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 220.0),
                ("schema_name", "Schema", 120.0),
                ("logical_type", "Based On", 140.0),
                ("comment", "Comment", 240.0),
            ],
            query: "SELECT database_name, schema_oid, type_name AS name, logical_type, comment
                    FROM duckdb_types() WHERE NOT internal AND logical_type <> 'ENUM'
                    ORDER BY type_name",
            actions: type_actions(),
            default_action: Some("design"),
        },
        Kind {
            id: "index",
            singular: "Index",
            plural: "Indexes",
            icon: "index",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 220.0),
                ("schema_name", "Schema", 120.0),
                ("table_name", "Table", 180.0),
                ("columns", "Columns", 220.0),
                ("method", "Method", 80.0),
                ("unique", "Unique", 80.0),
                ("comment", "Comment", 200.0),
            ],
            query: "SELECT database_name, schema_oid, index_name AS name, table_name,
                           expressions AS columns, sql AS method, is_unique AS unique, comment
                    FROM duckdb_indexes() ORDER BY table_name, index_name",
            actions: with_common(vec![
                comment_action(),
                form("drop_index", "Drop…", "danger", "index", Drop),
            ]),
            default_action: None,
        },
        Kind {
            id: "schema",
            singular: "Schema",
            plural: "Schemas",
            icon: "schema",
            advanced: false,
            in_schema: true,
            columns: &[
                ("name", "Name", 250.0),
                ("database_name", "Database", 160.0),
                ("table_count", "Tables", 90.0),
                ("view_count", "Views", 90.0),
            ],
            query: "SELECT database_name, oid AS schema_oid, schema_name AS name,
                           (SELECT count(*) FROM duckdb_tables() t
                            WHERE t.database_name = s.database_name AND t.schema_oid = s.oid
                           ) AS table_count,
                           (SELECT count(*) FROM duckdb_views() v
                            WHERE v.database_name = s.database_name AND v.schema_oid = s.oid
                              AND NOT v.internal) AS view_count
                    FROM duckdb_schemas() s
                    ORDER BY database_name <> current_database(), database_name, oid",
            actions: with_common(vec![
                form(
                    "add_schema_inside",
                    "Add Schema Inside…",
                    "create",
                    "schema",
                    Create,
                ),
                form("drop_schema", "Drop…", "danger", "schema", Drop),
            ]),
            default_action: None,
        },
        Kind {
            id: "database",
            singular: "Database",
            plural: "Databases",
            icon: "database",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Name", 180.0),
                ("type", "Type", 90.0),
                ("status", "Default", 80.0),
                ("size_bytes", "Size", 100.0),
                ("wal_size", "WAL", 100.0),
                ("readonly", "Read-Only", 90.0),
                ("encrypted", "Encrypted", 90.0),
                ("storage_version", "Storage Version", 160.0),
                ("path", "Path", 360.0),
            ],
            query: "SELECT d.database_name AS name, d.type,
                           d.database_name = current_database() AS status,
                           s.block_size * s.total_blocks AS size_bytes, s.wal_size, d.readonly,
                           d.encrypted, d.tags['storage_version'] AS storage_version, d.path
                    FROM duckdb_databases() d
                    LEFT JOIN pragma_database_size() s ON s.database_name = d.database_name
                    WHERE NOT d.internal ORDER BY status DESC, d.database_name",
            actions: with_common(vec![
                form("use_database", "Make Default…", "open", "database", Edit)
                    .only_when("status", &["No"]),
                form("checkpoint", "Checkpoint…", "metadata", "checkpoint", Edit)
                    .only_when("readonly", &["No"]),
                form(
                    "copy_database",
                    "Copy to Another Database…",
                    "data",
                    "copy_database",
                    Create,
                ),
                form("detach_database", "Detach…", "danger", "database", Drop)
                    .only_when("status", &["No"]),
            ]),
            default_action: None,
        },
        Kind {
            id: "extension",
            singular: "Extension",
            plural: "Extensions",
            icon: "extension",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Name", 180.0),
                ("status", "Status", 110.0),
                ("version", "Version", 130.0),
                ("install_mode", "Installed As", 130.0),
                ("installed_from", "Installed From", 130.0),
                ("aliases", "Aliases", 150.0),
                ("comment", "Description", 420.0),
            ],
            query: "SELECT extension_name AS name,
                           CASE WHEN loaded THEN 'Loaded' WHEN installed THEN 'Installed'
                                ELSE 'Available' END AS status,
                           extension_version AS version, install_mode, installed_from, aliases,
                           description AS comment
                    FROM duckdb_extensions()
                    ORDER BY loaded DESC, installed DESC, extension_name",
            actions: with_common(vec![
                form(
                    "install_extension",
                    "Install…",
                    "modify",
                    "extension",
                    Create,
                )
                .only_when("status", &["Available"]),
                form("load_extension", "Load…", "modify", "extension_load", Edit)
                    .only_when("status", &["Installed"]),
                form("update_extension", "Update…", "modify", "extension", Edit)
                    .only_when("status", &["Installed", "Loaded"]),
            ]),
            default_action: None,
        },
        Kind {
            id: "extension_repository",
            singular: "Extension Repository",
            plural: "Extension Repositories",
            icon: "extension",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Name", 180.0),
                ("type", "Type", 110.0),
                ("prefix", "Address", 420.0),
            ],
            query: "SELECT repository_name AS name, type, prefix
                    FROM duckdb_extension_repositories() ORDER BY repository_name",
            actions: with_common(Vec::new()),
            default_action: None,
        },
        Kind {
            id: "secret",
            singular: "Secret",
            plural: "Secrets",
            icon: "secret",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Name", 200.0),
                ("type", "Type", 100.0),
                ("provider", "Provider", 130.0),
                ("persistent", "Persistent", 90.0),
                ("storage", "Storage", 110.0),
                ("scope", "Applies To", 300.0),
            ],
            query: "SELECT name, type, provider, persistent, storage, scope, storage AS signature
                    FROM duckdb_secrets() ORDER BY name",
            actions: with_common(vec![form("drop_secret", "Drop…", "danger", "secret", Drop)]),
            default_action: None,
        },
        Kind {
            id: "setting",
            singular: "Setting",
            plural: "Settings",
            icon: "setting",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Name", 260.0),
                ("value", "Value", 200.0),
                ("type", "Type", 110.0),
                ("scope", "Scope", 90.0),
                ("comment", "Description", 460.0),
            ],
            query: "SELECT name, value, input_type AS type, scope, description AS comment
                    FROM duckdb_settings() ORDER BY name",
            actions: with_common(vec![
                form("change_setting", "Change…", "modify", "setting", Edit),
                form("reset_setting", "Reset…", "modify", "setting_reset", Edit),
            ]),
            default_action: Some("change_setting"),
        },
        Kind {
            id: "variable",
            singular: "Variable",
            plural: "Variables",
            icon: "variable",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Name", 200.0),
                ("type", "Type", 160.0),
                ("value", "Value", 420.0),
            ],
            query: "SELECT name, type, value::VARCHAR AS value
                    FROM duckdb_variables() ORDER BY name",
            actions: with_common(vec![
                form("change_variable", "Change…", "modify", "variable", Edit),
                form("drop_variable", "Remove…", "danger", "variable", Drop),
            ]),
            default_action: Some("change_variable"),
        },
        Kind {
            id: "prepared_statement",
            singular: "Prepared Statement",
            plural: "Prepared Statements",
            icon: "function",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Name", 200.0),
                ("parameter_types", "Parameters", 180.0),
                ("result_types", "Results", 180.0),
                ("statement", "Statement", 460.0),
            ],
            query: "SELECT name, parameter_types, result_types, statement
                    FROM duckdb_prepared_statements()
                    WHERE name NOT LIKE 'duckdb_prepare_internal%' ORDER BY name",
            actions: with_common(vec![form(
                "drop_prepared",
                "Deallocate…",
                "danger",
                "prepared_statement",
                Drop,
            )]),
            default_action: None,
        },
        Kind {
            id: "collation",
            singular: "Collation",
            plural: "Collations",
            icon: "collation",
            advanced: true,
            in_schema: false,
            columns: &[("name", "Name", 250.0)],
            query: "SELECT DISTINCT collname AS name FROM pragma_collations() ORDER BY name",
            actions: with_common(Vec::new()),
            default_action: None,
        },
        Kind {
            id: "memory",
            singular: "Memory Use",
            plural: "Memory",
            icon: "memory",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Used By", 220.0),
                ("memory_bytes", "Memory", 120.0),
                ("disk_bytes", "Spilled to Disk", 130.0),
            ],
            query: "SELECT tag AS name, memory_usage_bytes AS memory_bytes,
                           temporary_storage_bytes AS disk_bytes
                    FROM duckdb_memory() ORDER BY memory_usage_bytes DESC, tag",
            actions: refresh(),
            default_action: None,
        },
        Kind {
            id: "temporary_file",
            singular: "Temporary File",
            plural: "Temporary Files",
            icon: "file",
            advanced: true,
            in_schema: false,
            columns: &[("name", "Path", 460.0), ("size_bytes", "Size", 120.0)],
            query: "SELECT path AS name, size AS size_bytes FROM duckdb_temporary_files()
                    ORDER BY path",
            actions: refresh(),
            default_action: None,
        },
        Kind {
            id: "cached_file",
            singular: "Cached File",
            plural: "Cached Files",
            icon: "file",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Path", 460.0),
                ("size_bytes", "Cached", 120.0),
                ("part_count", "Parts", 80.0),
                ("loaded_bytes", "In Memory", 120.0),
            ],
            query: "SELECT path AS name, sum(nr_bytes)::BIGINT AS size_bytes,
                           count(*) AS part_count,
                           coalesce(sum(nr_bytes) FILTER (loaded), 0)::BIGINT AS loaded_bytes
                    FROM duckdb_external_file_cache() GROUP BY path ORDER BY path",
            actions: refresh(),
            default_action: None,
        },
        Kind {
            id: "log_entry",
            singular: "Log Entry",
            plural: "Log",
            icon: "log",
            advanced: true,
            in_schema: false,
            columns: &[
                ("name", "Time", 200.0),
                ("type", "Type", 130.0),
                ("level", "Level", 80.0),
                ("message", "Message", 620.0),
            ],
            query: "SELECT timestamp::VARCHAR AS name, type, log_level AS level, message,
                           row_number() OVER (ORDER BY timestamp) AS signature
                    FROM duckdb_logs() ORDER BY timestamp DESC LIMIT 1000",
            actions: refresh(),
            default_action: None,
        },
    ]
});

const MACRO_COLUMNS: &[Column] = &[
    ("name", "Name", 220.0),
    ("schema_name", "Schema", 120.0),
    ("arguments", "Parameters", 280.0),
    ("overload_count", "Overloads", 90.0),
    ("comment", "Comment", 240.0),
];

impl Kind {
    fn panel_columns(&self) -> Vec<ObjectsPanelColumn> {
        self.columns
            .iter()
            .map(|(id, title, width)| {
                let column = ObjectsPanelColumn::new(*id, *title)
                    .width(*width)
                    .min_width(60.0)
                    .resizable(true)
                    .sortable();
                if id.ends_with("_bytes") || id.ends_with("_count") {
                    column.text_right()
                } else {
                    column
                }
            })
            .collect()
    }
}

pub(crate) fn manifest() -> ObjectsPanelManifest {
    use ObjectFormMode::{Create, Edit};
    let create = |id: &str, label: &str, kind: &str| {
        ObjectsPanelAction::new(id, label)
            .icon_key("create")
            .create_object_kind(kind)
            .object_form(kind, Create)
    };
    let tool = |id: &str, label: &str, icon: &str, kind: &str, mode| {
        ObjectsPanelAction::new(id, label)
            .icon_key(icon)
            .object_form(kind, mode)
    };
    ObjectsPanelManifest {
        object_kinds: KINDS
            .iter()
            .map(|kind| {
                let mut panel_kind =
                    ObjectsPanelObjectKind::new(kind.id, kind.singular, kind.plural)
                        .icon_key(kind.icon)
                        .columns(kind.panel_columns())
                        .row_actions(kind.actions.clone());
                if let Some(action) = kind.default_action {
                    panel_kind = panel_kind.default_row_action(action);
                }
                if kind.advanced {
                    panel_kind = panel_kind.advanced();
                }
                panel_kind
            })
            .collect(),
        toolbar_actions: vec![
            ObjectsPanelAction::new("refresh", "Refresh")
                .icon_key("refresh")
                .refreshes_objects_panel(),
            ObjectsPanelAction::new("new_table", "New Table")
                .icon_key("create")
                .create_object_kind("table"),
            ObjectsPanelAction::new("new_view", "New View")
                .icon_key("create")
                .create_object_kind("view"),
            create("new_table_from_query", "New Table from Query…", "table"),
            create("new_macro", "New Macro…", "function"),
            create("new_table_macro", "New Table Macro…", "table_macro"),
            create("new_trigger", "New Trigger…", "trigger"),
            create("new_sequence", "New Sequence…", "sequence"),
            create("new_enum", "New Enum…", "enum"),
            create("new_type", "New Type…", "type"),
            create("new_index", "New Index…", "index"),
            create("new_schema", "New Schema…", "schema"),
            create("attach_database", "Attach Database…", "database"),
            create("new_secret", "New Secret…", "secret"),
            create("new_variable", "New Variable…", "variable"),
            create("install_extension", "Install Extension…", "extension"),
            tool(
                "open_file",
                "New Table from File…",
                "import",
                "import_file",
                Create,
            ),
            tool(
                "copy_to",
                "Copy Query to File…",
                "export",
                "copy_to",
                Create,
            ),
            tool(
                "copy_database",
                "Copy Database…",
                "export",
                "copy_database",
                Create,
            ),
            tool(
                "export_database",
                "Export Database…",
                "export",
                "export_database",
                Create,
            ),
            tool(
                "import_database",
                "Import Database…",
                "import",
                "import_database",
                Create,
            ),
            tool("logging", "Logging…", "log", "logging", Edit),
            tool("checkpoint", "Checkpoint…", "database", "checkpoint", Edit),
            ObjectsPanelAction::new("import", "Import Wizard...").icon_key("import"),
            ObjectsPanelAction::new("export", "Export Wizard...").icon_key("export"),
        ],
    }
}

/// The rows of a kind, of every schema unless one is given.
pub(crate) fn data(
    session: &Session,
    schema: Option<&str>,
    kind_id: &str,
) -> Result<ObjectsPanelData> {
    let Some(kind) = KINDS.iter().find(|kind| kind.id == kind_id) else {
        return Ok(ObjectsPanelData::new(Vec::new()));
    };
    let mut data = ObjectsPanelData::new(kind.panel_columns());
    let namespaces = if kind.in_schema {
        session.namespaces()?
    } else {
        Vec::new()
    };
    let wanted = schema
        .filter(|_| kind.in_schema && kind.id != "schema")
        .and_then(|schema| {
            crate::names::find_namespace(&namespaces, Some(schema), session.home())
                .map(|namespace| namespace.id.as_str())
                .or(Some(schema))
        });

    for row in &session.query(kind.query, &[])?.rows {
        let mut name = row.text("name").unwrap_or_default();
        let mut row_schema = None;
        if kind.in_schema {
            // A row without a namespace belongs to DuckDB itself.
            let Some(namespace) = namespaces.iter().find(|namespace| {
                row.text("database_name").as_deref() == Some(&namespace.database)
                    && row.int("schema_oid") == Some(namespace.schema_oid)
            }) else {
                continue;
            };
            if wanted.is_some_and(|wanted| wanted != namespace.id) {
                continue;
            }
            if kind.id == "schema" {
                name = namespace.id.clone();
            } else {
                row_schema = Some(namespace.id.clone());
            }
        }
        let values: BTreeMap<String, String> = kind
            .columns
            .iter()
            .map(|(id, ..)| {
                let text = match *id {
                    "name" => name.clone(),
                    "schema_name" => row_schema.clone().unwrap_or_default(),
                    "method" => index_method(&row.text(id).unwrap_or_default()),
                    "value" if kind.id == "setting" && is_sensitive(&name) => {
                        match cell(row, id).as_str() {
                            "-" => "-",
                            _ => "••••••",
                        }
                        .to_string()
                    }
                    "columns" if kind.id == "index" => {
                        index_keys(&row.text(id).unwrap_or_default()).join(", ")
                    }
                    id => cell(row, id),
                };
                ((*id).to_string(), text)
            })
            .collect();
        let signature = row
            .get_by_name("signature")
            .filter(|value| !value.is_null())
            .map(ToString::to_string);
        data.rows.push(ObjectsPanelRow {
            object_ref: Some(
                ObjectsPanelObjectRef::new(kind.id, name.clone())
                    .with_schema_option(row_schema.clone())
                    .with_signature_option(signature),
            ),
            name,
            schema: row_schema,
            object_type: kind.id.to_string(),
            values,
            redis_database_index: None,
            key_value_info: None,
        });
    }
    Ok(data)
}

/// Whether a setting holds a password or a key.
pub(crate) fn is_sensitive(setting: &str) -> bool {
    [
        "password",
        "secret_access_key",
        "token",
        "access_key_id",
        "user_key",
    ]
    .iter()
    .any(|word| setting.contains(word))
}

fn cell(row: &Row, id: &str) -> String {
    let text = match row.get_by_name(id) {
        None | Some(Value::Null) => String::new(),
        Some(Value::Bool(value)) => if *value { "Yes" } else { "No" }.to_string(),
        Some(Value::Array(_)) => row.list(id).join(", "),
        Some(value) => match value.as_i64().filter(|_| id.ends_with("_bytes")) {
            Some(bytes) => format_byte_size(bytes),
            None => value.to_string(),
        },
    };
    if text.is_empty() {
        "-".to_string()
    } else {
        text
    }
}
