//! Every kind of object ClickHouse has, and where to read it.
//!
//! Each kind is one query on a system table. A column that a server's version does not have is
//! shown as `-`, and a kind whose system table it does not have is left out.

use zqlz_core::ObjectFormMode::{self, Create, Drop, Edit};

/// How a value is shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Shown {
    Text,
    Number,
    Bytes,
    YesNo,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Column {
    pub(super) id: &'static str,
    pub(super) title: &'static str,
    pub(super) width: f32,
    /// What to select, when it is not just the column named `id`.
    pub(super) sql: &'static str,
    /// The column of the system table that has to exist.
    pub(super) needs: &'static str,
    pub(super) shown: Shown,
}

const fn column(id: &'static str, title: &'static str, width: f32) -> Column {
    Column {
        id,
        title,
        width,
        sql: id,
        needs: id,
        shown: Shown::Text,
    }
}

const fn number(id: &'static str, title: &'static str) -> Column {
    column(id, title, 100.0).shown(Shown::Number)
}

const fn bytes(id: &'static str, title: &'static str) -> Column {
    column(id, title, 100.0).shown(Shown::Bytes)
}

const fn yes_no(id: &'static str, title: &'static str) -> Column {
    column(id, title, 90.0).shown(Shown::YesNo)
}

impl Column {
    const fn shown(mut self, shown: Shown) -> Self {
        self.shown = shown;
        self
    }

    const fn sql(mut self, sql: &'static str, needs: &'static str) -> Self {
        self.sql = sql;
        self.needs = needs;
        self
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Action {
    pub(super) id: &'static str,
    pub(super) label: &'static str,
    pub(super) form: Option<(&'static str, ObjectFormMode)>,
    pub(super) single: bool,
    pub(super) destructive: bool,
    pub(super) only_when: Option<(&'static str, &'static [&'static str])>,
}

/// An action that the app does by itself.
const fn action(id: &'static str, label: &'static str) -> Action {
    Action {
        id,
        label,
        form: None,
        single: false,
        destructive: false,
        only_when: None,
    }
}

/// An action that fills in the form of the same name for one object.
const fn change(form: &'static str, label: &'static str) -> Action {
    Action {
        form: Some((form, Edit)),
        single: true,
        ..action(form, label)
    }
}

const fn remove(form: &'static str, label: &'static str) -> Action {
    Action {
        form: Some((form, Drop)),
        single: true,
        destructive: true,
        ..action(form, label)
    }
}

const fn create(form: &'static str, label: &'static str) -> Action {
    Action {
        form: Some((form, Create)),
        ..action(form, label)
    }
}

impl Action {
    /// Under the name the app binds to its own menus and keys.
    const fn id(mut self, id: &'static str) -> Self {
        self.id = id;
        self
    }

    const fn single(mut self) -> Self {
        self.single = true;
        self
    }

    const fn only_when(mut self, column: &'static str, values: &'static [&'static str]) -> Self {
        self.only_when = Some((column, values));
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    /// One database at a time.
    Database,
    Server,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Kind {
    pub(super) id: &'static str,
    pub(super) singular: &'static str,
    pub(super) plural: &'static str,
    pub(super) icon: &'static str,
    pub(super) advanced: bool,
    pub(super) scope: Scope,
    /// The table of the `system` database.
    pub(super) table: &'static str,
    /// A column of that table without which there is nothing to list.
    pub(super) needs: &'static str,
    pub(super) filter: &'static str,
    /// What follows the condition: `GROUP BY`, `ORDER BY` and `LIMIT`.
    pub(super) tail: &'static str,
    pub(super) name: &'static str,
    /// The database of the object. Empty when it is not in one.
    pub(super) database: &'static str,
    /// The table that the object belongs to, or what else identifies it.
    pub(super) signature: &'static str,
    pub(super) name_title: &'static str,
    pub(super) columns: &'static [Column],
    pub(super) actions: &'static [Action],
}

const fn kind(
    id: &'static str,
    singular: &'static str,
    plural: &'static str,
    table: &'static str,
) -> Kind {
    Kind {
        id,
        singular,
        plural,
        icon: id,
        advanced: false,
        scope: Scope::Server,
        table,
        needs: "",
        filter: "",
        tail: "ORDER BY name",
        name: "name",
        database: "",
        signature: "",
        name_title: "Name",
        columns: &[],
        actions: &[],
    }
}

impl Kind {
    const fn in_database(mut self) -> Self {
        self.scope = Scope::Database;
        self.database = "database";
        self
    }

    /// Listed for the whole server, though each is of one database.
    const fn of_database(mut self) -> Self {
        self.database = "database";
        self
    }

    const fn advanced(mut self) -> Self {
        self.advanced = true;
        self
    }

    const fn icon(mut self, icon: &'static str) -> Self {
        self.icon = icon;
        self
    }

    const fn needs(mut self, column: &'static str) -> Self {
        self.needs = column;
        self
    }

    const fn filter(mut self, filter: &'static str) -> Self {
        self.filter = filter;
        self
    }

    const fn tail(mut self, tail: &'static str) -> Self {
        self.tail = tail;
        self
    }

    const fn named(mut self, name: &'static str, title: &'static str) -> Self {
        self.name = name;
        self.name_title = title;
        self
    }

    const fn signature(mut self, signature: &'static str) -> Self {
        self.signature = signature;
        self
    }

    const fn columns(mut self, columns: &'static [Column]) -> Self {
        self.columns = columns;
        self
    }

    const fn actions(mut self, actions: &'static [Action]) -> Self {
        self.actions = actions;
        self
    }
}

const COMMENT: Column = column("comment", "Comment", 260.0);
const DATABASE: Column = column("database", "Database", 140.0);
const DESCRIPTION: Column = column("description", "Description", 620.0);
const INTRODUCED: Column = column("introduced_in", "Since", 80.0);
const STORAGE: Column = column("storage", "Storage", 150.0);
const TABLE: Column = column("table", "Table", 180.0);
const TYPE: Column = column("type", "Type", 160.0);
const APPLIES_TO: Column = column("applies_to", "Applies To", 260.0).sql(
    "if(apply_to_all, if(empty(apply_to_except), 'ALL', concat('ALL EXCEPT ', arrayStringConcat(apply_to_except, ', '))), arrayStringConcat(apply_to_list, ', '))",
    "apply_to_all",
);

const MOVE_ACCESS: Action = change("access_move", "Move to Another Storage…");
const RELATION_NAMES: [Action; 2] = [
    action("copy_name", "Copy Name"),
    action("copy_qualified_name", "Copy Qualified Name"),
];
const COPY_NAME: Action = RELATION_NAMES[0];
const COPY_QUALIFIED: Action = RELATION_NAMES[1];

const SETTING_COLUMNS: &[Column] = &[
    column("value", "Value", 180.0),
    yes_no("changed", "Changed"),
    column("default", "Default", 160.0),
    TYPE,
    column("min", "Min", 80.0),
    column("max", "Max", 80.0),
    column("tier", "Tier", 100.0),
    yes_no("is_obsolete", "Obsolete"),
    DESCRIPTION,
];

const REFERENCE_COLUMNS: &[Column] = &[column("syntax", "Syntax", 320.0), INTRODUCED, DESCRIPTION];

pub(super) const KINDS: &[Kind] = &[
    // What the databases hold.
    kind("database", "Database", "Databases", "databases")
        .columns(&[
            column("engine", "Engine", 120.0),
            column("engine_full", "Definition", 260.0),
            COMMENT,
            column("data_path", "Data Path", 240.0),
            column("uuid", "UUID", 280.0),
        ])
        .actions(&[
            action("open", "Open"),
            change("database", "Edit…").id("design"),
            COPY_NAME,
            change("database_backup", "Back Up…"),
            remove("database_truncate", "Truncate All Tables…").id("empty"),
            remove("database", "Drop…").id("delete"),
        ]),
    kind("table", "Table", "Tables", "tables")
        .in_database()
        .filter("is_temporary = 0 AND engine NOT LIKE '%View' AND engine != 'Dictionary'")
        .columns(&[
            column("engine", "Engine", 180.0),
            number("total_rows", "Rows"),
            bytes("total_bytes", "Size"),
            bytes("total_bytes_uncompressed", "Uncompressed"),
            number("active_parts", "Parts"),
            column("partition_key", "Partition By", 160.0),
            column("sorting_key", "Order By", 200.0),
            column("primary_key", "Primary Key", 180.0),
            column("sampling_key", "Sample By", 120.0),
            column("storage_policy", "Storage Policy", 110.0),
            column("metadata_modification_time", "Changed", 150.0),
            COMMENT,
        ])
        .actions(&[
            action("open", "Open"),
            change("table", "Design").id("design"),
            action("rename", "Rename").single(),
            action("duplicate", "Duplicate"),
            action("import", "Import").single(),
            action("export", "Export"),
            action("dump_sql_structure_data", "Dump SQL (Structure + Data)"),
            action("dump_sql_structure", "Dump SQL (Structure Only)"),
            COPY_NAME,
            COPY_QUALIFIED,
            change("table_optimize", "Optimize…"),
            change("table_mutation", "Update or Delete Rows…"),
            change("table_copy", "Copy Rows…"),
            change("table_move", "Move to Another Database…"),
            change("table_exchange", "Exchange With…"),
            change("table_command", "Control Merges and Moves…"),
            change("table_freeze", "Freeze…"),
            change("table_fetch", "Fetch Partition…"),
            change("table_backup", "Back Up…"),
            change("table_detach", "Detach…"),
            remove("table_truncate", "Truncate…").id("empty"),
            remove("table", "Drop…").id("delete"),
        ]),
    kind("view", "View", "Views", "tables")
        .in_database()
        .filter("engine = 'View'")
        .columns(&[
            column("as_select", "Query", 460.0),
            column("parameters", "Parameters", 160.0).sql(
                "arrayStringConcat(arrayMap(p -> concat(p.1, ' ', p.2), parameterized_view_parameters), ', ')",
                "parameterized_view_parameters",
            ),
            column("definer", "Definer", 120.0),
            column("metadata_modification_time", "Changed", 150.0),
            COMMENT,
        ])
        .actions(&[
            action("open", "Open"),
            change("view", "Edit…").id("design"),
            change("view_rename", "Rename…").id("rename"),
            action("export", "Export"),
            COPY_NAME,
            COPY_QUALIFIED,
            change("table_detach", "Detach…"),
            remove("view", "Drop…").id("delete"),
        ]),
    kind(
        "materialized_view",
        "Materialized View",
        "Materialized Views",
        "tables",
    )
    .in_database()
    .filter("engine LIKE '%View' AND engine != 'View'")
    .columns(&[
        column("engine", "Engine", 140.0),
        column("target", "Writes To", 220.0).sql(
            "if(target_table = '', '', concat(target_database, '.', target_table))",
            "target_table",
        ),
        number("total_rows", "Rows"),
        bytes("total_bytes", "Size"),
        column("as_select", "Query", 460.0),
        column("definer", "Definer", 120.0),
        COMMENT,
    ])
    .actions(&[
        action("open", "Open"),
        change("materialized_view", "Edit…").id("design"),
        change("view_rename", "Rename…").id("rename"),
        change("view_refresh", "Refresh Control…"),
        COPY_NAME,
        COPY_QUALIFIED,
        change("table_detach", "Detach…"),
        remove("materialized_view", "Drop…").id("delete"),
    ]),
    kind("dictionary", "Dictionary", "Dictionaries", "dictionaries")
        .in_database()
        .columns(&[
            column("status", "Status", 110.0),
            TYPE,
            number("element_count", "Entries"),
            bytes("bytes_allocated", "Memory"),
            column("source", "Source", 260.0),
            column("keys", "Key", 180.0).sql(
                "arrayStringConcat(arrayMap((n, t) -> concat(n, ' ', t), `key.names`, `key.types`), ', ')",
                "key.names",
            ),
            column("attributes", "Attributes", 300.0).sql(
                "arrayStringConcat(arrayMap((n, t) -> concat(n, ' ', t), `attribute.names`, `attribute.types`), ', ')",
                "attribute.names",
            ),
            number("lifetime_max", "Lifetime (s)"),
            number("query_count", "Lookups"),
            column("last_successful_update_time", "Loaded", 150.0),
            column("last_exception", "Last Error", 320.0),
            COMMENT,
        ])
        .actions(&[
            change("dictionary", "Edit…").id("design"),
            change("dictionary_rename", "Rename…").id("rename"),
            change("dictionary_command", "Reload or Unload…"),
            COPY_NAME,
            COPY_QUALIFIED,
            change("table_detach", "Detach…"),
            remove("dictionary", "Drop…").id("delete"),
        ]),
    kind("function", "Function", "Functions", "functions")
        .filter("origin != 'System'")
        .columns(&[
            column("origin", "Kind", 180.0),
            column("create_query", "Definition", 520.0),
        ])
        .actions(&[
            change("function", "Edit…").id("design").only_when("origin", &["SQLUserDefined"]),
            COPY_NAME,
            remove("function", "Drop…").id("delete"),
        ]),
    kind(
        "named_collection",
        "Named Collection",
        "Named Collections",
        "named_collections",
    )
    .columns(&[
        column("keys", "Values", 420.0).sql("arraySort(mapKeys(collection))", "collection"),
        column("source", "Source", 120.0),
    ])
    .actions(&[
        change("named_collection", "Edit…").id("design"),
        COPY_NAME,
        remove("named_collection", "Drop…").id("delete"),
    ]),
    // What tables are made of.
    kind("column", "Column", "Columns", "columns")
        .in_database()
        .advanced()
        .signature("table")
        .tail("ORDER BY table, position")
        .columns(&[
            TABLE,
            TYPE,
            column("default_kind", "Default Kind", 110.0),
            column("default_expression", "Default", 200.0),
            column("compression_codec", "Codec", 150.0),
            bytes("data_compressed_bytes", "Size"),
            bytes("data_uncompressed_bytes", "Uncompressed"),
            column("used_in", "Used In", 200.0).sql(
                "arrayStringConcat(arrayFilter(k -> k != '', [if(is_in_partition_key, 'partition key', ''), if(is_in_sorting_key, 'sorting key', ''), if(is_in_primary_key, 'primary key', ''), if(is_in_sampling_key, 'sampling key', '')]), ', ')",
                "is_in_sampling_key",
            ),
            COMMENT,
        ])
        .actions(&[
            change("column", "Edit…").id("design"),
            COPY_NAME,
            change("column_materialize", "Materialize…"),
            remove("column_clear", "Clear in Partition…"),
            remove("column", "Drop…").id("delete"),
        ]),
    kind("index", "Skipping Index", "Skipping Indexes", "data_skipping_indices")
        .in_database()
        .signature("table")
        .tail("ORDER BY table, name")
        .columns(&[
            TABLE,
            column("type_full", "Type", 200.0),
            column("expr", "Expression", 260.0),
            number("granularity", "Granularity"),
            bytes("data_compressed_bytes", "Size"),
            bytes("data_uncompressed_bytes", "Uncompressed"),
            column("creation", "Made", 100.0),
        ])
        .actions(&[
            change("index", "Edit…").id("design"),
            COPY_NAME,
            change("index_materialize", "Materialize…"),
            remove("index_clear", "Clear in Partition…"),
            remove("index", "Drop…").id("delete"),
        ]),
    kind("projection", "Projection", "Projections", "projections")
        .in_database()
        .signature("table")
        .tail("ORDER BY table, name")
        .icon("index")
        .columns(&[
            TABLE,
            TYPE,
            column("sorting_key", "Order By", 200.0),
            column("query", "Query", 420.0),
            number("total_rows", "Rows"),
            bytes("data_compressed_bytes", "Size"),
        ])
        .actions(&[
            COPY_NAME,
            change("projection_materialize", "Materialize…"),
            remove("projection_clear", "Clear in Partition…"),
            remove("projection", "Drop…").id("delete"),
        ]),
    kind("constraint", "Constraint", "Constraints", "constraints")
        .in_database()
        .signature("table")
        .tail("ORDER BY table, name")
        .columns(&[TABLE, TYPE, column("expression", "Expression", 420.0)])
        .actions(&[COPY_NAME, remove("constraint", "Drop…").id("delete")]),
    kind("statistics", "Column Statistics", "Column Statistics", "columns")
        .in_database()
        .advanced()
        .icon("index")
        .signature("table")
        .needs("statistics")
        .filter("notEmpty(statistics)")
        .tail("ORDER BY table, position")
        .named("name", "Column")
        .columns(&[TABLE, column("statistics", "Statistics", 260.0), TYPE])
        .actions(&[
            change("statistics", "Edit…").id("design"),
            change("statistics_materialize", "Materialize…"),
            remove("statistics_clear", "Clear…"),
            remove("statistics", "Drop…").id("delete"),
        ]),
    kind("partition", "Partition", "Partitions", "parts")
        .in_database()
        .signature("table")
        .filter("active")
        .named("partition_id", "Partition ID")
        .tail("GROUP BY database, table, partition_id, partition ORDER BY table, partition")
        .columns(&[
            TABLE,
            column("partition", "Partition", 200.0),
            number("parts", "Parts").sql("count()", "active"),
            number("rows", "Rows").sql("sum(rows)", "rows"),
            bytes("bytes_on_disk", "Size").sql("sum(bytes_on_disk)", "bytes_on_disk"),
            bytes("uncompressed", "Uncompressed")
                .sql("sum(data_uncompressed_bytes)", "data_uncompressed_bytes"),
            column("disks", "Disks", 140.0).sql("arraySort(groupUniqArray(disk_name))", "disk_name"),
            column("modified", "Modified", 150.0)
                .sql("max(modification_time)", "modification_time"),
        ])
        .actions(&[
            change("partition_optimize", "Optimize…"),
            change("partition_move", "Move…"),
            change("partition_copy", "Copy to a Table…"),
            change("partition_freeze", "Freeze or Unfreeze…"),
            change("partition_detach", "Detach…"),
            remove("partition_clear", "Clear a Column or Index…"),
            remove("partition_forget", "Forget…"),
            remove("partition", "Drop…").id("delete"),
        ]),
    kind("part", "Part", "Parts", "parts")
        .in_database()
        .advanced()
        .icon("partition")
        .signature("table")
        .filter("active")
        .tail("ORDER BY table, partition, min_block_number")
        .columns(&[
            TABLE,
            column("partition", "Partition", 140.0),
            column("part_type", "Type", 90.0),
            number("rows", "Rows"),
            bytes("bytes_on_disk", "Size"),
            bytes("data_uncompressed_bytes", "Uncompressed"),
            number("level", "Merge Level"),
            number("marks", "Marks"),
            column("disk_name", "Disk", 110.0),
            column("default_compression_codec", "Codec", 100.0),
            bytes("primary_key_bytes_in_memory", "Primary Key in Memory"),
            yes_no("has_lightweight_delete", "Has Deleted Rows"),
            column("modification_time", "Modified", 150.0),
        ])
        .actions(&[
            change("part_move", "Move…"),
            change("part_detach", "Detach…"),
            remove("part", "Drop…").id("delete"),
        ]),
    kind("detached_part", "Detached Part", "Detached Parts", "detached_parts")
        .in_database()
        .advanced()
        .icon("partition")
        .signature("table")
        .tail("ORDER BY table, name")
        .columns(&[
            TABLE,
            column("partition_id", "Partition", 140.0),
            column("reason", "Reason", 140.0),
            bytes("bytes_on_disk", "Size"),
            column("disk", "Disk", 110.0),
            column("modification_time", "Modified", 150.0),
        ])
        .actions(&[
            change("detached_part", "Attach…"),
            remove("detached_part", "Delete…").id("delete"),
        ]),
    kind("detached_table", "Detached Table", "Detached Tables", "detached_tables")
        .in_database()
        .advanced()
        .icon("table")
        .named("table", "Name")
        .tail("ORDER BY table")
        .columns(&[
            yes_no("is_permanently", "Permanently"),
            column("uuid", "UUID", 280.0),
            column("metadata_path", "Metadata", 380.0),
        ])
        .actions(&[change("detached_table", "Attach…")]),
    kind("dropped_table", "Dropped Table", "Dropped Tables", "dropped_tables")
        .in_database()
        .advanced()
        .icon("table")
        .named("table", "Name")
        .signature("toString(uuid)")
        .tail("ORDER BY table_dropped_time")
        .columns(&[
            column("engine", "Engine", 160.0),
            column("table_dropped_time", "Gone For Good At", 160.0),
            column("uuid", "UUID", 280.0),
        ])
        .actions(&[change("dropped_table", "Bring Back…")]),
    // Who may do what.
    kind("user", "User", "Users", "users")
        .columns(&[
            column("auth_type", "Signs In With", 180.0),
            column("hosts", "Hosts", 220.0).sql(
                "arrayStringConcat(arrayConcat(arrayFilter(h -> h != '::/0', host_ip), host_names, host_names_regexp, host_names_like, if(has(host_ip, '::/0'), ['ANY'], [])), ', ')",
                "host_ip",
            ),
            column("default_roles", "Default Roles", 180.0).sql(
                "if(default_roles_all, 'ALL', arrayStringConcat(default_roles_list, ', '))",
                "default_roles_all",
            ),
            column("default_database", "Default Database", 130.0),
            column("valid_until", "Valid Until", 150.0),
            STORAGE,
        ])
        .actions(&[
            change("user", "Edit…").id("design"),
            change("grant_to", "Grant Privileges…"),
            change("role_grant_to", "Grant Role…"),
            MOVE_ACCESS,
            COPY_NAME,
            remove("user", "Drop…").id("delete"),
        ]),
    kind("role", "Role", "Roles", "roles")
        .columns(&[STORAGE])
        .actions(&[
            change("role", "Edit…").id("design"),
            change("grant_to", "Grant Privileges…"),
            change("role_grant_to", "Grant Role…"),
            MOVE_ACCESS,
            COPY_NAME,
            remove("role", "Drop…").id("delete"),
        ]),
    kind("grant", "Grant", "Grants", "grants")
        .named(
            "concat(toString(access_type), if(isNull(`column`), '', concat('(`', replaceAll(ifNull(`column`, ''), '`', '\\\\`'), '`)')), ' ON ', if(isNull(database), '*', concat('`', replaceAll(ifNull(database, ''), '`', '\\\\`'), '`', if(is_wildcard AND isNull(table), '*', ''))), '.', if(isNull(table), '*', concat('`', replaceAll(ifNull(table, ''), '`', '\\\\`'), '`', if(is_wildcard, '*', ''))))",
            "Privilege",
        )
        .signature("coalesce(user_name, role_name)")
        .tail("ORDER BY coalesce(user_name, role_name), access_type, database, table, `column`")
        .columns(&[
            column("grantee", "Granted To", 180.0)
                .sql("coalesce(user_name, role_name)", "user_name"),
            column("grantee_kind", "Kind", 80.0)
                .sql("if(isNull(user_name), 'Role', 'User')", "user_name"),
            yes_no("grant_option", "May Pass On"),
            yes_no("is_partial_revoke", "Revoked"),
            yes_no("is_wildcard", "Prefix"),
            column("access_object", "For", 160.0),
        ])
        .actions(&[
            COPY_NAME,
            remove("grant", "Revoke…")
                .id("delete")
                .only_when("is_partial_revoke", &["No"]),
        ]),
    kind("role_grant", "Role Grant", "Role Grants", "role_grants")
        .icon("grant")
        .named("granted_role_name", "Role")
        .signature("coalesce(user_name, role_name)")
        .tail("ORDER BY granted_role_name, user_name, role_name")
        .columns(&[
            column("grantee", "Granted To", 180.0)
                .sql("coalesce(user_name, role_name)", "user_name"),
            column("grantee_kind", "Kind", 80.0)
                .sql("if(isNull(user_name), 'Role', 'User')", "user_name"),
            yes_no("granted_role_is_default", "Default"),
            yes_no("with_admin_option", "May Pass On"),
        ])
        .actions(&[remove("role_grant", "Revoke…").id("delete")]),
    kind("row_policy", "Row Policy", "Row Policies", "row_policies")
        .in_database()
        .icon("policy")
        .named("short_name", "Name")
        .signature("table")
        .tail("ORDER BY table, short_name")
        .columns(&[
            TABLE,
            column("select_filter", "Using", 320.0),
            yes_no("is_restrictive", "Restrictive"),
            APPLIES_TO,
            STORAGE,
        ])
        .actions(&[
            change("row_policy", "Edit…").id("design"),
            COPY_NAME,
            remove("row_policy", "Drop…").id("delete"),
        ]),
    kind("masking_policy", "Masking Policy", "Masking Policies", "masking_policies")
        .in_database()
        .icon("policy")
        .named("short_name", "Name")
        .signature("table")
        .tail("ORDER BY table, short_name")
        .columns(&[
            TABLE,
            column("update_assignments", "Shows", 320.0),
            column("where_condition", "Where", 220.0),
            APPLIES_TO,
            number("priority", "Priority"),
            STORAGE,
        ])
        .actions(&[
            change("masking_policy", "Edit…").id("design"),
            COPY_NAME,
            remove("masking_policy", "Drop…").id("delete"),
        ]),
    kind("settings_profile", "Settings Profile", "Settings Profiles", "settings_profiles")
        .icon("variable")
        .columns(&[number("num_elements", "Settings"), APPLIES_TO, STORAGE])
        .actions(&[
            change("settings_profile", "Edit…").id("design"),
            MOVE_ACCESS,
            COPY_NAME,
            remove("settings_profile", "Drop…").id("delete"),
        ]),
    kind(
        "settings_profile_element",
        "Profile Setting",
        "Profile Settings",
        "settings_profile_elements",
    )
    .advanced()
    .icon("variable")
    .named(
        "coalesce(setting_name, concat('INHERIT ', inherit_profile), '')",
        "Setting",
    )
    .signature("concat(coalesce(profile_name, user_name, role_name, ''), ' ', toString(index))")
    .tail("ORDER BY profile_name, user_name, role_name, index")
    .columns(&[
        column("owner", "Of", 180.0).sql(
            "coalesce(profile_name, user_name, role_name)",
            "profile_name",
        ),
        column("value", "Value", 140.0),
        column("min", "Min", 90.0),
        column("max", "Max", 90.0),
        column("writability", "Writability", 160.0),
    ]),
    kind("quota", "Quota", "Quotas", "quotas")
        .icon("policy")
        .columns(&[
            column("keys", "Counted Per", 180.0),
            column("durations", "Intervals (s)", 140.0),
            APPLIES_TO,
            STORAGE,
        ])
        .actions(&[
            change("quota", "Edit…").id("design"),
            MOVE_ACCESS,
            COPY_NAME,
            remove("quota", "Drop…").id("delete"),
        ]),
    kind("quota_usage", "Quota Usage", "Quota Usage", "quotas_usage")
        .advanced()
        .icon("policy")
        .named("quota_name", "Quota")
        .signature("concat(quota_key, ' ', toString(duration))")
        .tail("ORDER BY quota_name, quota_key, duration")
        .columns(&[
            column("quota_key", "Key", 160.0),
            number("duration", "Interval (s)"),
            column("end_time", "Until", 150.0),
            column("queries", "Queries", 120.0)
                .sql("concat(toString(queries), ' / ', ifNull(toString(max_queries), '∞'))", "queries"),
            column("errors", "Errors", 120.0)
                .sql("concat(toString(errors), ' / ', ifNull(toString(max_errors), '∞'))", "errors"),
            column("result_rows", "Result Rows", 120.0).sql(
                "concat(toString(result_rows), ' / ', ifNull(toString(max_result_rows), '∞'))",
                "result_rows",
            ),
            column("read_rows", "Rows Read", 120.0).sql(
                "concat(toString(read_rows), ' / ', ifNull(toString(max_read_rows), '∞'))",
                "read_rows",
            ),
            column("execution_time", "Time (s)", 120.0).sql(
                "concat(toString(execution_time), ' / ', ifNull(toString(max_execution_time), '∞'))",
                "execution_time",
            ),
        ]),
    kind("privilege", "Privilege", "Privileges", "privileges")
        .advanced()
        .icon("grant")
        .named("toString(privilege)", "Name")
        .tail("ORDER BY toString(privilege)")
        .columns(&[
            column("level", "Level", 120.0),
            column("parent_group", "Part Of", 220.0),
            column("aliases", "Also Known As", 420.0),
        ]),
    kind("user_directory", "Access Storage", "Access Storages", "user_directories")
        .advanced()
        .icon("user")
        .tail("ORDER BY precedence")
        .columns(&[
            TYPE,
            number("precedence", "Precedence"),
            column("params", "Parameters", 420.0),
        ]),
    // What is running.
    kind("process", "Running Query", "Running Queries", "processes")
        .named("query_id", "Query ID")
        .tail("ORDER BY elapsed DESC")
        .columns(&[
            column("user", "User", 110.0),
            number("elapsed", "Seconds"),
            number("percent", "Done (%)").sql(
                "if(total_rows_approx = 0, NULL, round(least(100, 100 * read_rows / total_rows_approx), 1))",
                "total_rows_approx",
            ),
            number("read_rows", "Rows Read"),
            bytes("read_bytes", "Read"),
            bytes("memory_usage", "Memory"),
            bytes("peak_memory_usage", "Peak Memory"),
            number("threads", "Threads").sql("length(thread_ids)", "thread_ids"),
            column("query_kind", "Kind", 90.0),
            column("query", "Query", 520.0),
            column("current_database", "Database", 120.0),
            column("address", "Client", 160.0),
            column("client_name", "Program", 140.0),
            yes_no("is_cancelled", "Cancelled"),
        ])
        .actions(&[COPY_NAME, remove("process", "Kill…").id("delete")]),
    kind("query_log", "Recent Query", "Recent Queries", "query_log")
        .icon("process")
        .named("query_id", "Query ID")
        .signature("toString(query_start_time_microseconds)")
        .filter("event_date >= today() - 7 AND type != 'QueryStart'")
        .tail("ORDER BY event_time_microseconds DESC LIMIT 1000")
        .columns(&[
            column("query_start_time", "Started", 150.0),
            column("user", "User", 110.0),
            number("query_duration_ms", "Milliseconds"),
            column("query_kind", "Kind", 90.0),
            column("query", "Query", 520.0),
            number("read_rows", "Rows Read"),
            bytes("read_bytes", "Read"),
            number("result_rows", "Result Rows"),
            number("written_rows", "Rows Written"),
            bytes("memory_usage", "Memory"),
            column("type", "Outcome", 170.0),
            column("exception", "Error", 360.0),
            column("current_database", "Database", 120.0),
            column("client_name", "Program", 140.0),
        ])
        .actions(&[COPY_NAME]),
    kind("mutation", "Mutation", "Mutations", "mutations")
        .in_database()
        .icon("process")
        .named("mutation_id", "ID")
        .signature("table")
        .tail("ORDER BY create_time DESC")
        .columns(&[
            TABLE,
            column("command", "Command", 420.0),
            column("create_time", "Created", 150.0),
            yes_no("is_done", "Done"),
            number("parts_to_do", "Parts Left"),
            yes_no("is_killed", "Killed"),
            column("latest_failed_part", "Failed Part", 160.0),
            column("latest_fail_reason", "Last Error", 360.0),
        ])
        .actions(&[
            COPY_NAME,
            remove("mutation", "Kill…").id("delete").only_when("is_done", &["No"]),
        ]),
    kind("merge", "Merge", "Merges", "merges")
        .of_database()
        .icon("process")
        .named("result_part_name", "Result Part")
        .signature("table")
        .tail("ORDER BY elapsed DESC")
        .columns(&[
            DATABASE,
            TABLE,
            number("elapsed", "Seconds"),
            number("progress", "Done (%)").sql("round(100 * progress, 1)", "progress"),
            column("merge_type", "Type", 110.0),
            yes_no("is_mutation", "Mutation"),
            number("num_parts", "Parts"),
            bytes("total_size_bytes_compressed", "Size"),
            number("rows_read", "Rows Read"),
            number("rows_written", "Rows Written"),
            bytes("memory_usage", "Memory"),
        ]),
    kind("part_moving", "Part Being Moved", "Parts Being Moved", "moves")
        .of_database()
        .advanced()
        .icon("process")
        .named("part_name", "Part")
        .signature("table")
        .tail("ORDER BY elapsed DESC")
        .columns(&[
            DATABASE,
            TABLE,
            column("target_disk_name", "To Disk", 140.0),
            bytes("part_size", "Size"),
            number("elapsed", "Seconds"),
        ]),
    kind("part_log", "Part Event", "Recent Part Events", "part_log")
        .of_database()
        .advanced()
        .icon("event")
        .named("part_name", "Part")
        .signature("concat(table, ' ', toString(event_time_microseconds), ' ', toString(event_type))")
        .filter("event_date >= today() - 7")
        .tail("ORDER BY event_time_microseconds DESC LIMIT 1000")
        .columns(&[
            column("event_time", "Time", 150.0),
            column("event_type", "Event", 120.0),
            DATABASE,
            TABLE,
            number("rows", "Rows"),
            bytes("size_in_bytes", "Size"),
            number("duration_ms", "Milliseconds"),
            column("merge_reason", "Reason", 130.0),
            bytes("peak_memory_usage", "Peak Memory"),
            column("exception", "Error", 320.0),
        ]),
    kind("view_refresh", "View Refresh", "View Refreshes", "view_refreshes")
        .in_database()
        .icon("process")
        .named("view", "View")
        .tail("ORDER BY view")
        .columns(&[
            column("status", "Status", 120.0),
            column("last_success_time", "Last Success", 150.0),
            number("last_success_duration_ms", "Milliseconds"),
            column("next_refresh_time", "Next", 150.0),
            number("progress", "Done (%)").sql("round(100 * progress, 1)", "progress"),
            number("written_rows", "Rows Written"),
            number("retry", "Retries"),
            column("exception", "Error", 360.0),
        ])
        .actions(&[change("view_refresh", "Refresh Control…")]),
    kind(
        "asynchronous_insert",
        "Waiting Insert",
        "Waiting Inserts",
        "asynchronous_inserts",
    )
    .of_database()
    .advanced()
    .icon("process")
    .named("table", "Table")
    .signature("concat(format, ' ', toString(cityHash64(query)))")
    .tail("ORDER BY first_update")
    .columns(&[
        DATABASE,
        column("format", "Format", 110.0),
        bytes("total_bytes", "Size"),
        number("entries", "Inserts").sql("length(`entries.query_id`)", "entries.query_id"),
        column("first_update", "Since", 150.0),
        column("query", "Query", 420.0),
    ])
    .actions(&[change("async_insert_flush", "Flush…")]),
    kind("transaction", "Transaction", "Transactions", "transactions")
        .advanced()
        .icon("process")
        .named("toString(tid_hash)", "ID")
        .tail("ORDER BY elapsed DESC")
        .columns(&[
            column("state", "State", 120.0),
            number("elapsed", "Seconds"),
            yes_no("is_readonly", "Read Only"),
        ])
        .actions(&[remove("transaction", "Kill…").id("delete")]),
    kind("backup", "Backup", "Backups and Restores", "backups")
        .icon("export")
        .signature("query_id")
        .tail("ORDER BY start_time DESC")
        .columns(&[
            column("status", "Status", 150.0),
            column("start_time", "Started", 150.0),
            column("end_time", "Ended", 150.0),
            bytes("total_size", "Size"),
            bytes("compressed_size", "Compressed"),
            number("num_files", "Files"),
            column("base_backup_name", "Changes Since", 220.0),
            column("error", "Error", 360.0),
        ])
        .actions(&[
            COPY_NAME,
            remove("backup_cancel", "Cancel…")
                .id("delete")
                .only_when("status", &["CREATING_BACKUP", "RESTORING"]),
        ]),
    kind("connection", "Connection", "Connections", "connections")
        .advanced()
        .icon("process")
        .named("toString(connection_id)", "ID")
        .tail("ORDER BY connected_time")
        .columns(&[
            column("user", "User", 110.0),
            column("protocol", "Protocol", 90.0),
            column("client_address", "Client", 160.0),
            column("client_name", "Program", 160.0),
            column("status", "Status", 100.0),
            column("connected_time", "Since", 150.0),
            column("last_query_time", "Last Query", 150.0),
        ]),
    kind("user_process", "User's Memory", "Memory by User", "user_processes")
        .advanced()
        .icon("user")
        .named("user", "User")
        .tail("ORDER BY memory_usage DESC")
        .columns(&[
            bytes("memory_usage", "Memory"),
            bytes("peak_memory_usage", "Peak Memory"),
        ]),
    kind(
        "background_task",
        "Background Task",
        "Background Tasks",
        "background_schedule_pool",
    )
    .of_database()
    .advanced()
    .icon("process")
    .named("log_name", "Name")
    .signature("concat(pool, ' ', toString(table_uuid))")
    .tail("ORDER BY pool, log_name")
    .columns(&[
        column("pool", "Pool", 120.0),
        DATABASE,
        TABLE,
        yes_no("executing", "Running"),
        yes_no("scheduled", "Scheduled"),
        yes_no("delayed", "Delayed"),
        number("elapsed_ms", "Milliseconds"),
    ]),
    kind("loading_job", "Startup Job", "Startup Jobs", "asynchronous_loader")
        .advanced()
        .icon("process")
        .named("job", "Job")
        .signature("toString(job_id)")
        .tail("ORDER BY elapsed DESC")
        .columns(&[
            column("status", "Status", 90.0),
            number("elapsed", "Seconds"),
            column("pool", "Pool", 150.0),
            column("dependencies_left", "Waiting For", 120.0),
            column("exception", "Error", 320.0),
        ]),
    // Clusters and replication.
    kind("cluster", "Cluster Node", "Cluster Nodes", "clusters")
        .named("cluster", "Cluster")
        .icon("replica")
        .signature("concat(host_name, ':', toString(port), ' ', toString(shard_num), '/', toString(replica_num))")
        .tail("ORDER BY cluster, shard_num, replica_num")
        .columns(&[
            number("shard_num", "Shard"),
            number("shard_weight", "Weight"),
            number("replica_num", "Replica"),
            column("host_name", "Host", 200.0),
            column("host_address", "Address", 130.0),
            number("port", "Port"),
            yes_no("is_local", "This Server"),
            yes_no("is_active", "Active"),
            column("user", "User", 100.0),
            number("errors_count", "Errors"),
            number("estimated_recovery_time", "Recovers In (s)"),
        ]),
    kind("replica", "Replicated Table", "Replicated Tables", "replicas")
        .in_database()
        .named("table", "Table")
        .tail("ORDER BY table")
        .columns(&[
            column("replica_name", "Replica", 140.0),
            yes_no("is_leader", "Leader"),
            yes_no("is_readonly", "Read Only"),
            number("absolute_delay", "Behind (s)"),
            number("queue_size", "Queue"),
            number("inserts_in_queue", "Inserts Queued"),
            number("merges_in_queue", "Merges Queued"),
            number("active_replicas", "Active Replicas"),
            number("total_replicas", "Replicas"),
            number("lost_part_count", "Lost Parts"),
            column("zookeeper_path", "Keeper Path", 260.0),
            column("last_queue_update_exception", "Last Error", 320.0),
        ])
        .actions(&[
            change("replica_command", "Control…"),
            COPY_NAME,
            remove("replica_drop", "Forget a Lost Replica…"),
        ]),
    kind(
        "replication_queue",
        "Replication Task",
        "Replication Queue",
        "replication_queue",
    )
    .in_database()
    .advanced()
    .icon("replica")
    .named("node_name", "Task")
    .signature("table")
    .tail("ORDER BY table, position")
    .columns(&[
        TABLE,
        TYPE,
        column("new_part_name", "New Part", 160.0),
        column("source_replica", "From", 130.0),
        yes_no("is_currently_executing", "Running"),
        column("create_time", "Created", 150.0),
        number("num_tries", "Tries"),
        column("last_exception", "Last Error", 320.0),
        number("num_postponed", "Postponed"),
        column("postpone_reason", "Why Postponed", 320.0),
    ]),
    kind("replicated_fetch", "Part Fetch", "Part Fetches", "replicated_fetches")
        .of_database()
        .advanced()
        .icon("replica")
        .named("result_part_name", "Part")
        .signature("table")
        .tail("ORDER BY elapsed DESC")
        .columns(&[
            DATABASE,
            TABLE,
            number("elapsed", "Seconds"),
            number("progress", "Done (%)").sql("round(100 * progress, 1)", "progress"),
            bytes("total_size_bytes_compressed", "Size"),
            column("source_replica_hostname", "From", 180.0),
        ]),
    kind(
        "part_shard_move",
        "Part Move Between Shards",
        "Part Moves Between Shards",
        "part_moves_between_shards",
    )
    .of_database()
    .advanced()
    .icon("replica")
    .named("toString(task_uuid)", "Task")
    .tail("ORDER BY create_time DESC")
    .columns(&[
        DATABASE,
        TABLE,
        column("part_name", "Part", 160.0),
        column("to_shard", "To Shard", 220.0),
        column("state", "State", 140.0),
        column("create_time", "Created", 150.0),
        column("last_exception", "Last Error", 320.0),
    ])
    .actions(&[remove("part_shard_move", "Cancel…").id("delete")]),
    kind(
        "distribution_queue",
        "Distributed Insert",
        "Distributed Inserts",
        "distribution_queue",
    )
    .in_database()
    .advanced()
    .icon("replica")
    .named("table", "Table")
    .signature("data_path")
    .tail("ORDER BY table, data_path")
    .columns(&[
        yes_no("is_blocked", "Stopped"),
        number("data_files", "Files"),
        bytes("data_compressed_bytes", "Size"),
        number("broken_data_files", "Broken Files"),
        number("error_count", "Errors"),
        column("last_exception", "Last Error", 320.0),
        column("data_path", "Path", 320.0),
    ])
    .actions(&[change("distributed_command", "Control…")]),
    kind(
        "distributed_ddl",
        "Distributed Statement",
        "Distributed Statements",
        "distributed_ddl_queue",
    )
    .advanced()
    .icon("replica")
    .named("entry", "Entry")
    .signature("concat(ifNull(host, ''), ':', ifNull(toString(port), ''))")
    .tail("ORDER BY entry DESC LIMIT 1000")
    .columns(&[
        column("cluster", "Cluster", 120.0),
        column("query", "Query", 420.0),
        column("host", "Host", 160.0),
        column("status", "Status", 100.0),
        column("query_create_time", "Created", 150.0),
        number("query_duration_ms", "Milliseconds"),
        column("exception_text", "Error", 320.0),
    ]),
    kind(
        "database_replica",
        "Replicated Database",
        "Replicated Databases",
        "database_replicas",
    )
    .advanced()
    .icon("replica")
    .named("database", "Database")
    .tail("ORDER BY database")
    .columns(&[
        column("shard_name", "Shard", 110.0),
        column("replica_name", "Replica", 140.0),
        yes_no("is_readonly", "Read Only"),
        number("log_ptr", "At"),
        number("max_log_ptr", "Of"),
        number("total_replicas", "Replicas"),
        column("zookeeper_path", "Keeper Path", 260.0),
        column("zookeeper_exception", "Error", 320.0),
    ])
    .actions(&[
        change("database_replica_command", "Control…"),
        remove("database_replica_drop", "Forget a Lost Replica…"),
    ]),
    kind(
        "keeper_connection",
        "Keeper Connection",
        "Keeper Connections",
        "zookeeper_connection",
    )
    .advanced()
    .icon("replica")
    .signature("concat(host, ':', toString(port), ' ', toString(index))")
    .tail("ORDER BY name, index")
    .columns(&[
        column("host", "Host", 180.0),
        number("port", "Port"),
        column("connected_time", "Since", 150.0),
        yes_no("is_expired", "Expired"),
        column("keeper_api_version", "API", 80.0),
        column("enabled_feature_flags", "Features", 420.0),
    ]),
    kind("macro", "Macro", "Macros", "macros")
        .advanced()
        .icon("variable")
        .named("macro", "Name")
        .tail("ORDER BY macro")
        .columns(&[column("substitution", "Value", 420.0)]),
    // Streams of data.
    kind("kafka_consumer", "Kafka Consumer", "Kafka Consumers", "kafka_consumers")
        .in_database()
        .advanced()
        .icon("subscription")
        .named("table", "Table")
        .signature("consumer_id")
        .tail("ORDER BY table, consumer_id")
        .columns(&[
            column("consumer_id", "Consumer", 260.0),
            column("topics", "Topics", 180.0)
                .sql("arrayDistinct(`assignments.topic`)", "assignments.topic"),
            column("partitions", "Partitions", 140.0)
                .sql("`assignments.partition_id`", "assignments.partition_id"),
            number("num_messages_read", "Messages Read"),
            number("num_commits", "Commits"),
            column("last_poll_time", "Last Poll", 150.0),
            yes_no("is_currently_used", "In Use"),
            column("errors", "Errors", 360.0).sql("`exceptions.text`", "exceptions.text"),
        ]),
    kind("s3_queue_file", "S3 Queue File", "S3 Queue Files", "s3queue_metadata_cache")
        .advanced()
        .icon("subscription")
        .named("file_name", "File")
        .signature("zookeeper_path")
        .tail("ORDER BY processing_start_time DESC LIMIT 1000")
        .columns(&[
            column("status", "Status", 110.0),
            number("rows_processed", "Rows"),
            column("processing_start_time", "Started", 150.0),
            column("processing_end_time", "Ended", 150.0),
            column("exception", "Error", 360.0),
            column("zookeeper_path", "Keeper Path", 260.0),
        ]),
    kind(
        "azure_queue_file",
        "Azure Queue File",
        "Azure Queue Files",
        "azure_queue_metadata_cache",
    )
    .advanced()
    .icon("subscription")
    .named("file_name", "File")
    .signature("zookeeper_path")
    .tail("ORDER BY processing_start_time DESC LIMIT 1000")
    .columns(&[
        column("status", "Status", 110.0),
        number("rows_processed", "Rows"),
        column("processing_start_time", "Started", 150.0),
        column("processing_end_time", "Ended", 150.0),
        column("exception", "Error", 360.0),
        column("zookeeper_path", "Keeper Path", 260.0),
    ]),
    // Storage and caches.
    kind("disk", "Disk", "Disks", "disks")
        .icon("tablespace")
        .columns(&[
            TYPE,
            column("path", "Path", 280.0),
            bytes("free_space", "Free"),
            bytes("total_space", "Total"),
            bytes("keep_free_space", "Kept Free"),
            yes_no("is_encrypted", "Encrypted"),
            yes_no("is_read_only", "Read Only"),
            yes_no("is_remote", "Remote"),
            yes_no("is_broken", "Broken"),
            column("cache_path", "Cache Path", 220.0),
        ])
        .actions(&[COPY_NAME, change("disk_command", "Restart…")]),
    kind("storage_policy", "Storage Volume", "Storage Policies", "storage_policies")
        .icon("tablespace")
        .named("policy_name", "Policy")
        .signature("volume_name")
        .tail("ORDER BY policy_name, volume_priority")
        .columns(&[
            column("volume_name", "Volume", 140.0),
            number("volume_priority", "Priority"),
            column("disks", "Disks", 200.0),
            column("volume_type", "Type", 90.0),
            bytes("max_data_part_size", "Largest Part"),
            number("move_factor", "Move Factor"),
            yes_no("prefer_not_to_merge", "No Merges"),
        ])
        .actions(&[COPY_NAME]),
    kind("query_cache_entry", "Cached Result", "Query Cache", "query_cache")
        .advanced()
        .icon("tablespace")
        .named("toString(key_hash)", "Key")
        .tail("ORDER BY result_size DESC")
        .columns(&[
            column("query", "Query", 420.0),
            bytes("result_size", "Size"),
            column("tag", "Tag", 100.0),
            column("expires_at", "Expires", 150.0),
            yes_no("stale", "Stale"),
            yes_no("shared", "Shared"),
            yes_no("compressed", "Compressed"),
        ]),
    kind("filesystem_cache", "File Cache", "File Caches", "filesystem_cache")
        .advanced()
        .icon("tablespace")
        .named("cache_name", "Cache")
        .tail("GROUP BY cache_name ORDER BY cache_name")
        .columns(&[
            number("segments", "Segments").sql("count()", "cache_name"),
            bytes("size", "Size").sql("sum(size)", "size"),
            bytes("downloaded_size", "Downloaded")
                .sql("sum(downloaded_size)", "downloaded_size"),
            number("cache_hits", "Hits").sql("sum(cache_hits)", "cache_hits"),
        ]),
    kind(
        "schema_cache_entry",
        "Inferred Schema",
        "Inferred Schemas",
        "schema_inference_cache",
    )
    .advanced()
    .icon("schema")
    .named("source", "Source")
    .signature("concat(storage, ' ', format, ' ', additional_format_info)")
    .tail("ORDER BY registration_time DESC")
    .columns(&[
        column("storage", "Storage", 90.0),
        column("format", "Format", 110.0),
        column("registration_time", "Read", 150.0),
        column("schema", "Schema", 460.0),
        number("number_of_rows", "Rows"),
    ]),
    kind("dns_entry", "Cached Host", "DNS Cache", "dns_cache")
        .advanced()
        .icon("tablespace")
        .named("hostname", "Host")
        .signature("ip_address")
        .tail("ORDER BY hostname")
        .columns(&[
            column("ip_address", "Address", 220.0),
            column("ip_family", "Family", 90.0),
            column("cached_at", "Cached", 150.0),
        ]),
    // How the server is set up and how it is doing.
    kind("setting", "Setting", "Settings", "settings")
        .icon("variable")
        .columns(SETTING_COLUMNS)
        .actions(&[
            change("setting", "Change for This Session…").id("design"),
            COPY_NAME,
        ]),
    kind(
        "merge_tree_setting",
        "MergeTree Setting",
        "MergeTree Settings",
        "merge_tree_settings",
    )
    .advanced()
    .icon("variable")
    .columns(SETTING_COLUMNS)
    .actions(&[COPY_NAME]),
    kind(
        "replicated_merge_tree_setting",
        "Replicated MergeTree Setting",
        "Replicated MergeTree Settings",
        "replicated_merge_tree_settings",
    )
    .advanced()
    .icon("variable")
    .columns(SETTING_COLUMNS)
    .actions(&[COPY_NAME]),
    kind("server_setting", "Server Setting", "Server Settings", "server_settings")
        .advanced()
        .icon("variable")
        .columns(&[
            column("value", "Value", 180.0),
            yes_no("changed", "Changed"),
            column("default", "Default", 160.0),
            TYPE,
            column("changeable_without_restart", "Without Restart", 130.0),
            yes_no("is_obsolete", "Obsolete"),
            DESCRIPTION,
        ])
        .actions(&[COPY_NAME]),
    kind("settings_change", "Changed Default", "Changed Defaults", "settings_changes")
        .advanced()
        .icon("variable")
        .named("version", "Version")
        .signature("toString(type)")
        .tail("ORDER BY arrayMap(p -> toUInt32OrZero(p), splitByChar('.', version)) DESC")
        .columns(&[
            TYPE,
            column("changes", "Changes", 720.0).sql(
                "arrayStringConcat(arrayMap(c -> concat(c.1, ': ', c.2, ' to ', c.3), changes), '; ')",
                "changes",
            ),
        ]),
    kind("metric", "Metric", "Metrics", "metrics")
        .icon("variable")
        .named("metric", "Metric")
        .tail("ORDER BY metric")
        .columns(&[number("value", "Value"), DESCRIPTION]),
    kind(
        "asynchronous_metric",
        "Asynchronous Metric",
        "Asynchronous Metrics",
        "asynchronous_metrics",
    )
    .advanced()
    .icon("variable")
    .named("metric", "Metric")
    .tail("ORDER BY metric")
    .columns(&[number("value", "Value"), DESCRIPTION]),
    kind("event", "Event Counter", "Event Counters", "events")
        .advanced()
        .icon("variable")
        .named("event", "Event")
        .tail("ORDER BY event")
        .columns(&[number("value", "Count"), DESCRIPTION]),
    kind("error", "Error", "Errors", "errors")
        .icon("event")
        .signature("if(remote, 'remote', '')")
        .tail("ORDER BY last_error_time DESC")
        .columns(&[
            number("code", "Code"),
            number("value", "Count"),
            column("last_error_time", "Last", 150.0),
            column("last_error_message", "Message", 620.0),
            yes_no("remote", "Remote"),
        ]),
    kind("warning", "Warning", "Warnings", "warnings")
        .icon("event")
        .named("message", "Warning")
        .tail(""),
    kind("text_log", "Log Message", "Server Log", "text_log")
        .advanced()
        .icon("event")
        .named("toString(event_time_microseconds)", "Time")
        .signature("toString(cityHash64(thread_id, message))")
        .filter("event_date >= today() - 1")
        .tail("ORDER BY event_time_microseconds DESC LIMIT 1000")
        .columns(&[
            column("level", "Level", 100.0),
            column("logger_name", "From", 200.0),
            column("message", "Message", 720.0),
            column("query_id", "Query ID", 260.0),
        ]),
    kind("session_log", "Sign-In", "Recent Sign-Ins", "session_log")
        .advanced()
        .icon("user")
        .named("ifNull(user, '')", "User")
        .signature("concat(toString(auth_id), toString(type))")
        .filter("event_date >= today() - 7")
        .tail("ORDER BY event_time_microseconds DESC LIMIT 1000")
        .columns(&[
            column("event_time", "Time", 150.0),
            column("type", "Event", 130.0),
            column("auth_type", "With", 150.0),
            column("client_address", "Client", 160.0),
            column("interface", "Interface", 90.0),
            column("client_name", "Program", 160.0),
            column("failure_reason", "Failure", 360.0),
        ]),
    kind("crash", "Crash", "Crashes", "crash_log")
        .advanced()
        .icon("event")
        .named("toString(event_time)", "Time")
        .signature("query_id")
        .tail("ORDER BY event_time DESC LIMIT 1000")
        .columns(&[
            number("signal", "Signal"),
            column("query_id", "Query ID", 260.0),
            column("version", "Version", 180.0),
            column("trace_full", "Trace", 720.0),
        ]),
    kind("workload", "Workload", "Workloads", "workloads")
        .icon("policy")
        .columns(&[
            column("parent", "Parent", 160.0),
            column("create_query", "Definition", 520.0),
        ])
        .actions(&[
            change("workload", "Edit…").id("design"),
            COPY_NAME,
            remove("workload", "Drop…").id("delete"),
        ]),
    kind("resource", "Resource", "Resources", "resources")
        .icon("policy")
        .columns(&[
            column("read_disks", "Reads From", 180.0),
            column("write_disks", "Writes To", 180.0),
            column("unit", "Unit", 110.0),
            column("create_query", "Definition", 420.0),
        ])
        .actions(&[
            change("resource", "Edit…").id("design"),
            COPY_NAME,
            remove("resource", "Drop…").id("delete"),
        ]),
    kind("scheduler_node", "Scheduler Node", "Scheduler", "scheduler")
        .advanced()
        .icon("policy")
        .named("path", "Path")
        .signature("resource")
        .tail("ORDER BY resource, path")
        .columns(&[
            column("resource", "Resource", 160.0),
            TYPE,
            number("weight", "Weight"),
            yes_no("is_active", "Active"),
            number("dequeued_requests", "Requests Done"),
            number("queue_length", "Queue"),
            number("inflight_requests", "In Flight"),
            number("max_requests", "Max Requests"),
            number("max_speed", "Max Speed"),
        ]),
    kind("handler", "HTTP Handler", "HTTP Handlers", "handlers")
        .icon("foreign_server")
        .columns(&[
            column("url", "URL", 220.0),
            column("url_match_type", "Match", 90.0),
            column("methods", "Methods", 120.0),
            column("query", "Query", 460.0),
        ])
        .actions(&[
            change("handler", "Edit…").id("design"),
            COPY_NAME,
            remove("handler", "Drop…").id("delete"),
        ]),
    kind("certificate", "Certificate", "Certificates", "certificates")
        .advanced()
        .icon("policy")
        .named("subject", "Subject")
        .signature("serial_number")
        .tail("ORDER BY subject")
        .columns(&[
            column("issuer", "Issuer", 260.0),
            column("not_before", "From", 180.0),
            column("not_after", "Until", 180.0),
            column("signature_algo", "Signature", 180.0),
            column("path", "Path", 260.0),
            yes_no("default", "Default"),
        ]),
    kind("fail_point", "Fail Point", "Fail Points", "fail_points")
        .advanced()
        .icon("event")
        .columns(&[TYPE, yes_no("enabled", "On")])
        .actions(&[change("fail_point", "Switch…").id("design")]),
    kind("dashboard", "Dashboard Chart", "Dashboard Charts", "dashboards")
        .advanced()
        .icon("view")
        .named("title", "Chart")
        .signature("dashboard")
        .tail("ORDER BY dashboard, title")
        .columns(&[
            column("dashboard", "Dashboard", 180.0),
            column("query", "Query", 720.0),
        ]),
    // What the server can do.
    kind("builtin_function", "Built-in Function", "Built-in Functions", "functions")
        .advanced()
        .icon("function")
        .filter("origin = 'System'")
        .columns(&[
            column("category", "Category", 160.0).sql("categories", "categories"),
            column("syntax", "Syntax", 320.0),
            yes_no("is_aggregate", "Aggregate"),
            column("alias_to", "Alias Of", 150.0),
            INTRODUCED,
            DESCRIPTION,
        ])
        .actions(&[COPY_NAME]),
    kind("table_function", "Table Function", "Table Functions", "table_functions")
        .advanced()
        .icon("function")
        .columns(&[yes_no("allow_readonly", "When Read Only"), DESCRIPTION])
        .actions(&[COPY_NAME]),
    kind(
        "aggregate_combinator",
        "Aggregate Combinator",
        "Aggregate Combinators",
        "aggregate_function_combinators",
    )
    .advanced()
    .icon("function")
    .columns(&[yes_no("is_internal", "Internal"), INTRODUCED, DESCRIPTION]),
    kind("type", "Data Type", "Data Types", "data_type_families")
        .advanced()
        .columns(&[
            column("alias_to", "Alias Of", 160.0),
            yes_no("case_insensitive", "Any Case"),
            column("syntax", "Syntax", 260.0),
            INTRODUCED,
            DESCRIPTION,
        ])
        .actions(&[COPY_NAME]),
    kind("engine", "Table Engine", "Table Engines", "table_engines")
        .advanced()
        .columns(&[
            yes_no("supports_replication", "Replicates"),
            yes_no("supports_sort_order", "Sorts"),
            yes_no("supports_ttl", "TTL"),
            yes_no("supports_skipping_indices", "Indexes"),
            yes_no("supports_projections", "Projections"),
            column("syntax", "Syntax", 320.0),
            DESCRIPTION,
        ])
        .actions(&[COPY_NAME]),
    kind("database_engine", "Database Engine", "Database Engines", "database_engines")
        .advanced()
        .icon("engine")
        .columns(REFERENCE_COLUMNS),
    kind("format", "Format", "Formats", "formats")
        .advanced()
        .icon("type")
        .columns(&[
            yes_no("is_input", "Input"),
            yes_no("is_output", "Output"),
            column("content_type", "Content Type", 220.0),
            yes_no("has_schema_inference", "Infers Schema"),
            DESCRIPTION,
        ])
        .actions(&[COPY_NAME]),
    kind("codec", "Compression Codec", "Compression Codecs", "codecs")
        .advanced()
        .icon("type")
        .columns(&[
            yes_no("is_encryption", "Encrypts"),
            yes_no("is_timeseries_codec", "For Time Series"),
            column("tier", "Tier", 110.0),
            DESCRIPTION,
        ])
        .actions(&[COPY_NAME]),
    kind(
        "index_type",
        "Skipping Index Type",
        "Skipping Index Types",
        "data_skipping_index_types",
    )
    .advanced()
    .icon("index")
    .columns(REFERENCE_COLUMNS),
    kind(
        "dictionary_layout",
        "Dictionary Layout",
        "Dictionary Layouts",
        "dictionary_layouts",
    )
    .advanced()
    .icon("dictionary")
    .columns(REFERENCE_COLUMNS),
    kind(
        "dictionary_source",
        "Dictionary Source",
        "Dictionary Sources",
        "dictionary_sources",
    )
    .advanced()
    .icon("dictionary")
    .columns(REFERENCE_COLUMNS),
    kind("disk_type", "Disk Type", "Disk Types", "disk_types")
        .advanced()
        .icon("tablespace")
        .columns(REFERENCE_COLUMNS),
    kind("statement", "Statement", "Statements", "statements")
        .advanced()
        .icon("language")
        .columns(&[column("syntax", "Syntax", 420.0), DESCRIPTION]),
    kind("tokenizer", "Tokenizer", "Tokenizers", "tokenizers")
        .advanced()
        .icon("language"),
    kind("stemmer", "Stemmer", "Stemmers", "stemmers")
        .advanced()
        .icon("language"),
    kind("collation", "Collation", "Collations", "collations")
        .advanced()
        .columns(&[column("language", "Language", 260.0)])
        .actions(&[COPY_NAME]),
    kind("time_zone", "Time Zone", "Time Zones", "time_zones")
        .advanced()
        .icon("type")
        .named("time_zone", "Time Zone")
        .tail("ORDER BY time_zone"),
    kind("build_option", "Build Option", "Build Options", "build_options")
        .advanced()
        .icon("variable")
        .columns(&[column("value", "Value", 620.0)]),
    kind("license", "License", "Licenses", "licenses")
        .advanced()
        .icon("language")
        .named("library_name", "Library")
        .signature("license_path")
        .tail("ORDER BY library_name LIMIT 1 BY library_name, license_path")
        .columns(&[
            column("license_type", "License", 160.0),
            column("license_path", "Path", 360.0),
        ]),
];

/// Creates an object of the kind it is listed with.
pub(super) const CREATE: &[(&str, Action)] = &[
    ("database", create("database", "New Database")),
    ("table", create("table", "New Table")),
    ("view", create("view", "New View")),
    (
        "materialized_view",
        create("materialized_view", "New Materialized View"),
    ),
    ("dictionary", create("dictionary", "New Dictionary")),
    ("function", create("function", "New Function")),
    (
        "named_collection",
        create("named_collection", "New Named Collection"),
    ),
    ("column", create("column", "New Column")),
    ("index", create("index", "New Skipping Index")),
    ("projection", create("projection", "New Projection")),
    ("constraint", create("constraint", "New Constraint")),
    ("statistics", create("statistics", "New Statistics")),
    ("user", create("user", "New User")),
    ("role", create("role", "New Role")),
    ("grant", create("grant", "Grant Privileges")),
    ("role_grant", create("role_grant", "Grant Role")),
    ("row_policy", create("row_policy", "New Row Policy")),
    (
        "masking_policy",
        create("masking_policy", "New Masking Policy"),
    ),
    (
        "settings_profile",
        create("settings_profile", "New Settings Profile"),
    ),
    ("quota", create("quota", "New Quota")),
    ("mutation", create("mutation", "Update or Delete Rows")),
    ("part", create("part_merge", "Merge Parts")),
    ("backup", create("backup", "New Backup")),
    ("workload", create("workload", "New Workload")),
    ("resource", create("resource", "New Resource")),
    ("handler", create("handler", "New HTTP Handler")),
];

/// Offered whatever kind is shown.
pub(super) const SERVER_ACTIONS: &[Action] = &[
    create("window_view", "New Window View…"),
    create("backup", "Back Up…"),
    create("restore", "Restore…"),
    create("system_command", "System Command…"),
];
