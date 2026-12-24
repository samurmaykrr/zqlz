//! Databases, tables, columns and what tables hold besides rows.

use zqlz_core::ObjectFormMode::{Create, Drop, Edit};
use zqlz_core::{ObjectFormSpec, Result, ZqlzError};

use super::fields::*;
use super::{Context, drop_form};
use crate::sql::{quote_identifier, quote_string};

const DATABASE_ENGINES: &[&str] = &[
    "Atomic",
    "Replicated",
    "Memory",
    "Lazy",
    "Ordinary",
    "Overlay",
    "MySQL",
    "PostgreSQL",
    "MaterializedPostgreSQL",
    "SQLite",
    "DataLakeCatalog",
    "Backup",
];

pub(crate) const TABLE_ENGINES: &[&str] = &[
    "MergeTree",
    "ReplacingMergeTree",
    "SummingMergeTree",
    "AggregatingMergeTree",
    "CollapsingMergeTree",
    "VersionedCollapsingMergeTree",
    "CoalescingMergeTree",
    "GraphiteMergeTree",
    "ReplicatedMergeTree",
    "ReplicatedReplacingMergeTree",
    "ReplicatedSummingMergeTree",
    "ReplicatedAggregatingMergeTree",
    "ReplicatedCollapsingMergeTree",
    "ReplicatedVersionedCollapsingMergeTree",
    "ReplicatedCoalescingMergeTree",
    "ReplicatedGraphiteMergeTree",
    "Memory",
    "Log",
    "TinyLog",
    "StripeLog",
    "Null",
    "Set",
    "Join",
    "Buffer",
    "Distributed",
    "Merge",
    "Dictionary",
    "File",
    "URL",
    "S3",
    "S3Queue",
    "AzureBlobStorage",
    "AzureQueue",
    "HDFS",
    "Iceberg",
    "DeltaLake",
    "Hudi",
    "Kafka",
    "RabbitMQ",
    "NATS",
    "MySQL",
    "PostgreSQL",
    "MaterializedPostgreSQL",
    "MongoDB",
    "Redis",
    "SQLite",
    "ODBC",
    "JDBC",
    "EmbeddedRocksDB",
    "KeeperMap",
    "FileLog",
    "Executable",
    "ExecutablePool",
    "GenerateRandom",
    "TimeSeries",
    "Loop",
    "FuzzJSON",
];

/// Statements about one table, with `{table}` in place of its name.
const TABLE_COMMANDS: &[(&str, &str)] = &[
    ("Stop merges", "SYSTEM STOP MERGES {table}"),
    ("Start merges", "SYSTEM START MERGES {table}"),
    ("Stop TTL merges", "SYSTEM STOP TTL MERGES {table}"),
    ("Start TTL merges", "SYSTEM START TTL MERGES {table}"),
    ("Stop moves between disks", "SYSTEM STOP MOVES {table}"),
    ("Start moves between disks", "SYSTEM START MOVES {table}"),
    ("Load the primary key", "SYSTEM LOAD PRIMARY KEY {table}"),
    (
        "Unload the primary key",
        "SYSTEM UNLOAD PRIMARY KEY {table}",
    ),
    (
        "Warm up the mark cache",
        "SYSTEM PREWARM MARK CACHE {table}",
    ),
    (
        "Warm up the primary index cache",
        "SYSTEM PREWARM PRIMARY INDEX CACHE {table}",
    ),
    (
        "Wait for its parts to load",
        "SYSTEM WAIT LOADING PARTS {table}",
    ),
    ("Sync replica", "SYSTEM SYNC REPLICA {table}"),
    ("Restart replica", "SYSTEM RESTART REPLICA {table}"),
    ("Restore replica", "SYSTEM RESTORE REPLICA {table}"),
    ("Stop fetches", "SYSTEM STOP FETCHES {table}"),
    ("Start fetches", "SYSTEM START FETCHES {table}"),
    (
        "Stop replicated sends",
        "SYSTEM STOP REPLICATED SENDS {table}",
    ),
    (
        "Start replicated sends",
        "SYSTEM START REPLICATED SENDS {table}",
    ),
    (
        "Stop replication queues",
        "SYSTEM STOP REPLICATION QUEUES {table}",
    ),
    (
        "Start replication queues",
        "SYSTEM START REPLICATION QUEUES {table}",
    ),
    (
        "Stop pulling the replication log",
        "SYSTEM STOP PULLING REPLICATION LOG {table}",
    ),
    (
        "Start pulling the replication log",
        "SYSTEM START PULLING REPLICATION LOG {table}",
    ),
    ("Stop cleanup", "SYSTEM STOP CLEANUP {table}"),
    ("Start cleanup", "SYSTEM START CLEANUP {table}"),
    (
        "Flush distributed inserts",
        "SYSTEM FLUSH DISTRIBUTED {table}",
    ),
    (
        "Stop distributed sends",
        "SYSTEM STOP DISTRIBUTED SENDS {table}",
    ),
    (
        "Start distributed sends",
        "SYSTEM START DISTRIBUTED SENDS {table}",
    ),
    (
        "Turn into a replicated table",
        "DETACH TABLE {table}; ATTACH TABLE {table} AS REPLICATED",
    ),
    (
        "Turn into a table without replication",
        "DETACH TABLE {table}; ATTACH TABLE {table} AS NOT REPLICATED",
    ),
];

fn labels(commands: &[(&'static str, &'static str)]) -> Vec<&'static str> {
    commands.iter().map(|(label, _)| *label).collect()
}

/// What `system.tables` says about the definition of a table.
fn clause_of(engine: &str, keyword: &str, next: &[&str]) -> String {
    let Some(start) = engine.find(&format!(" {keyword} ")) else {
        return String::new();
    };
    let clause = &engine[start + keyword.len() + 2..];
    let end = next
        .iter()
        .filter_map(|word| clause.find(&format!(" {word} ")))
        .min()
        .unwrap_or(clause.len());
    clause[..end].trim().to_string()
}

fn settings_of(engine: &str) -> Vec<(String, String)> {
    crate::types::split_arguments(&clause_of(engine, "SETTINGS", &["COMMENT"]))
        .into_iter()
        .filter_map(|entry| {
            let (name, value) = entry.split_once('=')?;
            Some((name.trim().to_string(), value.trim().to_string()))
        })
        .collect()
}

pub(super) async fn spec(context: &Context<'_>) -> Result<Option<ObjectFormSpec>> {
    let mode = context.mode;
    let database = || {
        text("database", "Database")
            .value(context.database())
            .required()
    };
    let table = || {
        text("table", "Table")
            .value(context.table_name())
            .required()
    };
    let cluster = || cluster_field(context.cluster);
    let partition = || {
        text("partition", "Partition")
            .placeholder("'2024-01' or ID '202401'")
            .help_text("Leave empty for the whole table")
    };
    let spec = match (context.kind, mode) {
        ("database", Create) => form(
            "database",
            mode,
            "Create Database",
            vec![
                section(
                    "Database",
                    vec![
                        text("name", "Name").required(),
                        select("engine", "Engine", DATABASE_ENGINES),
                        text("engine_arguments", "Engine Arguments")
                            .placeholder("'host:3306', 'database', 'user', 'password'"),
                        text("comment", "Comment"),
                    ],
                ),
                section(
                    "Options",
                    vec![
                        checkbox("if_not_exists", "If Not Exists"),
                        pairs("settings", "Settings").placeholder("max_broken_tables_ratio=1"),
                        cluster(),
                    ],
                ),
            ],
        ),
        ("database", Edit) => form(
            "database",
            mode,
            "Edit Database",
            vec![section(
                "Database",
                vec![
                    text("name", "Name").value(context.name()).required(),
                    text("comment", "Comment").value(
                        context
                            .lookup("SELECT comment FROM system.databases WHERE name = ?", &[
                                &context.name(),
                            ])
                            .await?,
                    ),
                    pairs("settings", "Settings to Change"),
                    cluster(),
                ],
            )],
        ),
        ("database", Drop) => drop_form(context, "Drop Database", vec![checkbox("sync", "Sync")]),
        ("database_truncate", Drop) => drop_form(
            context,
            "Empty All Tables of a Database",
            vec![text("like", "Only Tables Like").placeholder("events_%")],
        ),
        ("table", Create) => form(
            "table",
            mode,
            "Create Table",
            vec![
                section(
                    "Table",
                    vec![
                        database(),
                        text("name", "Name").required(),
                        sql("columns", "Columns")
                            .value("id UInt64,\ncreated_at DateTime DEFAULT now()")
                            .help_text(
                                "name type [DEFAULT|MATERIALIZED|EPHEMERAL|ALIAS expr] [CODEC(…)] [TTL expr] [COMMENT 'text']",
                            ),
                        select("engine", "Engine", TABLE_ENGINES),
                        text("engine_arguments", "Engine Arguments").help_text(
                            "Such as the version column of ReplacingMergeTree, or the path and replica of a replicated table",
                        ),
                        text("comment", "Comment"),
                    ],
                ),
                section(
                    "MergeTree",
                    vec![
                        sql("order_by", "Order By")
                            .value("id")
                            .help_text("Empty keeps rows in the order they are inserted"),
                        sql("partition_by", "Partition By").placeholder("toYYYYMM(created_at)"),
                        sql("primary_key", "Primary Key")
                            .help_text("Only when it differs from Order By, of which it has to be the start"),
                        sql("sample_by", "Sample By"),
                        sql("ttl", "TTL").placeholder("created_at + INTERVAL 1 MONTH"),
                        pairs("settings", "Settings").placeholder("index_granularity=8192"),
                    ],
                ),
                section(
                    "Indexes, Projections and Constraints",
                    vec![
                        list("indexes", "Indexes")
                            .placeholder("idx_name name TYPE bloom_filter GRANULARITY 1"),
                        list("projections", "Projections")
                            .placeholder("by_day (SELECT count() GROUP BY toDate(created_at))"),
                        list("constraints", "Constraints").placeholder("positive CHECK id > 0"),
                    ],
                ),
                section(
                    "Options",
                    vec![
                        sql("as", "Fill From")
                            .placeholder("SELECT … or another table")
                            .help_text("A query whose rows the new table gets, or a table or table function to take the columns from"),
                        checkbox("temporary", "Temporary"),
                        checkbox("if_not_exists", "If Not Exists"),
                        checkbox("or_replace", "Replace an Existing Table"),
                        cluster(),
                    ],
                ),
            ],
        ),
        ("table", Edit) => {
            let row = context
                .row(
                    "SELECT comment, sorting_key, sampling_key, engine_full, partition_key FROM system.tables WHERE database = ? AND name = ?",
                    &[&context.database(), &context.name()],
                )
                .await?;
            let engine = row.get(3).cloned().unwrap_or_default();
            let value = |index: usize| row.get(index).cloned().unwrap_or_default();
            form(
                "table",
                mode,
                "Edit Table",
                vec![
                    section(
                        "Table",
                        vec![
                            text("name", "Name").value(context.name()).required(),
                            text("comment", "Comment").value(value(0)),
                            text("engine", "Engine").value(engine.clone()).read_only(),
                        ],
                    ),
                    section(
                        "MergeTree",
                        vec![
                            sql("order_by", "Order By").value(value(1)).help_text(
                                "Only columns added in the same statement can be appended",
                            ),
                            sql("sample_by", "Sample By").value(value(2)),
                            sql("ttl", "TTL").value(clause_of(
                                &engine,
                                "TTL",
                                &["SETTINGS", "COMMENT"],
                            )),
                            pairs("settings", "Settings")
                                .entries(settings_of(&engine))
                                .help_text("A setting that is taken out goes back to its default"),
                            cluster(),
                        ],
                    ),
                ],
            )
        }
        ("table", Drop) => drop_form(
            context,
            "Drop Table",
            vec![
                checkbox("if_empty", "Only If Empty"),
                checkbox("sync", "Sync").help_text(
                    "Deletes the data now, instead of keeping it for a while so that it can be undropped",
                ),
            ],
        ),
        ("table_truncate", Drop) => {
            drop_form(context, "Empty Table", vec![checkbox("sync", "Sync")])
        }
        ("table_detach", Edit) => form(
            context.kind,
            mode,
            "Detach",
            vec![section(
                "Detach",
                vec![
                    context.object_field(),
                    checkbox("permanently", "Permanently")
                        .help_text("Stays detached after a restart, until it is attached again"),
                    checkbox("sync", "Sync"),
                    cluster(),
                ],
            )],
        ),
        ("table_optimize", Edit) => form(
            context.kind,
            mode,
            "Optimize Table",
            vec![section(
                "Merge Parts",
                vec![
                    context.object_field(),
                    partition(),
                    checkbox("final", "Final").checked(true).help_text(
                        "Merges to one part even when the data is already in one",
                    ),
                    checkbox("deduplicate", "Deduplicate"),
                    text("deduplicate_by", "Deduplicate By")
                        .placeholder("id, created_at")
                        .help_text("Columns that make rows duplicates; empty compares all of them"),
                    checkbox("cleanup", "Clean Up Deleted Rows")
                        .help_text("For ReplacingMergeTree tables with an is_deleted column"),
                    cluster(),
                ],
            )],
        ),
        ("table_exchange", Edit) => form(
            context.kind,
            mode,
            "Exchange Tables",
            vec![section(
                "Swap Names",
                vec![
                    context.object_field(),
                    text("other", "Other Table").placeholder("database.table").required(),
                    cluster(),
                ],
            )],
        ),
        ("table_move", Edit) => form(
            context.kind,
            mode,
            "Move to Another Database",
            vec![section(
                "Move",
                vec![
                    context.object_field(),
                    text("target_database", "Database").required(),
                    cluster(),
                ],
            )],
        ),
        ("table_copy", Edit) => form(
            context.kind,
            mode,
            "Copy Table",
            vec![section(
                "Copy",
                vec![
                    context.object_field(),
                    text("target", "New Table")
                        .value(format!("{}_copy", context.name()))
                        .required(),
                    select(
                        "content",
                        "Copy",
                        &["Structure only", "Structure and data (shared parts)", "Structure and data (inserted again)"],
                    ),
                    text("engine", "Another Engine")
                        .placeholder("ReplacingMergeTree(version)")
                        .help_text("Leave empty to keep the engine"),
                    cluster(),
                ],
            )],
        ),
        ("table_command", Edit) => form(
            context.kind,
            mode,
            "Control Table",
            vec![section(
                "Command",
                vec![
                    context.object_field(),
                    select("command", "Command", &labels(TABLE_COMMANDS)),
                ],
            )],
        ),
        ("table_freeze", Edit) => form(
            context.kind,
            mode,
            "Freeze Table",
            vec![section(
                "Freeze",
                vec![
                    context.object_field(),
                    select("action", "Action", &["Freeze", "Unfreeze"]).help_text(
                        "A frozen copy is kept as hard links in the shadow folder of the server",
                    ),
                    partition(),
                    text("backup_name", "Name").help_text("Needed to unfreeze"),
                    cluster(),
                ],
            )],
        ),
        ("table_fetch", Edit) => form(
            context.kind,
            mode,
            "Fetch Partition from Another Shard",
            vec![section(
                "Fetch",
                vec![
                    context.object_field(),
                    text("partition", "Partition").placeholder("'2024-01' or ID '202401'").required(),
                    text("path", "Path in Keeper")
                        .placeholder("/clickhouse/tables/01/events")
                        .required(),
                    checkbox("attach", "Attach When Fetched").checked(true),
                ],
            )],
        ),
        ("mutation", Create) | ("table_mutation", Edit) => form(
            context.kind,
            mode,
            "Change Rows",
            vec![section(
                "Mutation",
                vec![
                    if mode == Create { database() } else { context.object_field() },
                    if mode == Create {
                        table()
                    } else {
                        text("table", "Table").value(context.name()).read_only()
                    },
                    select(
                        "action",
                        "Action",
                        &[
                            "Update rows",
                            "Update rows (lightweight)",
                            "Delete rows",
                            "Delete rows (rewrites parts)",
                            "Apply deleted rows",
                            "Apply patches",
                            "Materialize TTL",
                            "Rewrite parts",
                        ],
                    ),
                    sql("assignments", "Set")
                        .placeholder("status = 'done', updated_at = now()")
                        .help_text("For updates; key columns cannot be changed"),
                    sql("condition", "Where").placeholder("id = 1"),
                    partition(),
                    checkbox("wait", "Wait Until Done").checked(true),
                    cluster(),
                ],
            )],
        ),
        ("column", Create) => form(
            "column",
            mode,
            "Add Column",
            vec![
                section(
                    "Column",
                    vec![
                        database(),
                        table(),
                        text("name", "Name").required(),
                        text("type", "Type").placeholder("LowCardinality(Nullable(String))"),
                        select("default_kind", "Default", DEFAULT_KINDS),
                        sql("default_expression", "Expression"),
                        text("comment", "Comment"),
                    ],
                ),
                section(
                    "Storage",
                    vec![
                        text("codec", "Codec").placeholder("Delta, ZSTD(1)"),
                        text("ttl", "TTL").placeholder("created_at + INTERVAL 1 DAY"),
                        text("statistics", "Statistics").placeholder("tdigest, uniq"),
                        pairs("settings", "Settings").placeholder("max_compress_block_size=65536"),
                        checkbox("first", "First Column"),
                        text("after", "After Column"),
                        checkbox("if_not_exists", "If Not Exists"),
                        cluster(),
                    ],
                ),
            ],
        ),
        ("column", Edit) => {
            let row = context
                .row(
                    "SELECT type, default_kind, default_expression, compression_codec, comment FROM system.columns WHERE database = ? AND table = ? AND name = ?",
                    &[&context.database(), &context.table_name(), &context.name()],
                )
                .await?;
            let value = |index: usize| row.get(index).cloned().unwrap_or_default();
            let codec = value(3);
            let codec = codec
                .strip_prefix("CODEC(")
                .and_then(|codec| codec.strip_suffix(')'))
                .unwrap_or(&codec);
            form(
                "column",
                mode,
                "Edit Column",
                vec![
                    section(
                        "Column",
                        vec![
                            text("table", "Table").value(context.table_name()).read_only(),
                            text("name", "Name").value(context.name()).required(),
                            text("type", "Type").value(value(0)).required(),
                            select("default_kind", "Default", DEFAULT_KINDS).value(value(1)),
                            sql("default_expression", "Expression").value(value(2)),
                            text("comment", "Comment").value(value(4)),
                        ],
                    ),
                    section(
                        "Storage",
                        vec![
                            text("codec", "Codec").value(codec),
                            text("ttl", "New TTL"),
                            checkbox("remove_ttl", "Remove TTL"),
                            pairs("settings", "Settings to Change"),
                            checkbox("first", "Move to First"),
                            text("after", "Move After Column"),
                            cluster(),
                        ],
                    ),
                ],
            )
        }
        ("column", Drop) => drop_form(context, "Drop Column", vec![]),
        ("column_clear" | "index_clear" | "projection_clear" | "statistics_clear", Drop) => {
            let mut fields = Vec::new();
            if context.kind != "statistics_clear" {
                fields.push(partition());
            }
            drop_form(context, "Clear Stored Data", fields)
        }
        (
            "column_materialize" | "index_materialize" | "projection_materialize"
            | "statistics_materialize",
            Edit,
        ) => {
            let mut fields = vec![context.object_field()];
            if context.kind != "statistics_materialize" {
                fields.push(partition());
            }
            fields.push(checkbox("wait", "Wait Until Done"));
            fields.push(cluster());
            form(
                context.kind,
                mode,
                "Write to Existing Parts",
                vec![section("Materialize", fields)],
            )
        }
        ("index", Create) => form(
            "index",
            mode,
            "Add Index",
            vec![section(
                "Data Skipping Index",
                vec![
                    database(),
                    table(),
                    text("name", "Name").required(),
                    sql("expression", "Expression").placeholder("lower(message)").required(),
                    select("type", "Type", INDEX_TYPES),
                    text("type_arguments", "Type Arguments")
                        .placeholder("tokenizer = splitByNonAlpha")
                        .help_text("Such as 100 for set, or 'hnsw', 'cosineDistance', 768 for vector_similarity"),
                    text("granularity", "Granularity")
                        .help_text("Blocks of rows that one entry of the index covers"),
                    checkbox("first", "First Index"),
                    text("after", "After Index"),
                    checkbox("materialize", "Also Build for Existing Rows").checked(true),
                    checkbox("if_not_exists", "If Not Exists"),
                    cluster(),
                ],
            )],
        ),
        ("index", Edit) => {
            let row = context
                .row(
                    "SELECT expr, type_full, toString(granularity) FROM system.data_skipping_indices WHERE database = ? AND table = ? AND name = ?",
                    &[&context.database(), &context.table_name(), &context.name()],
                )
                .await?;
            let value = |index: usize| row.get(index).cloned().unwrap_or_default();
            let full_type = value(1);
            let (kind, arguments) = crate::types::split_type(&full_type);
            form(
                "index",
                mode,
                "Edit Index",
                vec![section(
                    "Data Skipping Index",
                    vec![
                        text("table", "Table").value(context.table_name()).read_only(),
                        text("name", "Name").value(context.name()).required(),
                        sql("expression", "Expression").value(value(0)).required(),
                        select("type", "Type", INDEX_TYPES).value(kind),
                        text("type_arguments", "Type Arguments").value(arguments),
                        text("granularity", "Granularity").value(value(2)),
                        checkbox("materialize", "Also Build for Existing Rows").checked(true),
                        cluster(),
                    ],
                )],
            )
        }
        ("index", Drop) => drop_form(context, "Drop Index", vec![]),
        ("projection", Create) => form(
            "projection",
            mode,
            "Add Projection",
            vec![section(
                "Projection",
                vec![
                    database(),
                    table(),
                    text("name", "Name").required(),
                    sql("query", "Query")
                        .placeholder("SELECT user_id, sum(amount) GROUP BY user_id")
                        .required()
                        .help_text("Without FROM, because it reads the table itself"),
                    pairs("settings", "Settings"),
                    checkbox("materialize", "Also Build for Existing Rows").checked(true),
                    checkbox("if_not_exists", "If Not Exists"),
                    cluster(),
                ],
            )],
        ),
        ("projection", Drop) => drop_form(context, "Drop Projection", vec![]),
        ("constraint", Create) => form(
            "constraint",
            mode,
            "Add Constraint",
            vec![section(
                "Constraint",
                vec![
                    database(),
                    table(),
                    text("name", "Name").required(),
                    select("kind", "Kind", &["CHECK", "ASSUME"]).help_text(
                        "CHECK refuses rows that break the condition; ASSUME only lets the optimizer rely on it",
                    ),
                    sql("expression", "Condition").placeholder("amount >= 0").required(),
                    cluster(),
                ],
            )],
        ),
        ("constraint", Drop) => drop_form(context, "Drop Constraint", vec![]),
        ("statistics", Create | Edit) => form(
            "statistics",
            mode,
            if mode == Create { "Add Statistics" } else { "Edit Statistics" },
            vec![section(
                "Column Statistics",
                vec![
                    if mode == Create {
                        database()
                    } else {
                        text("database", "Database").value(context.database()).read_only()
                    },
                    if mode == Create {
                        table()
                    } else {
                        text("table", "Table").value(context.table_name()).read_only()
                    },
                    if mode == Create {
                        text("columns", "Columns").placeholder("price, quantity").required()
                    } else {
                        text("columns", "Columns").value(context.name()).read_only()
                    },
                    text("types", "Types")
                        .value("tdigest, uniq")
                        .required()
                        .help_text("basic, tdigest, uniq, countmin or minmax"),
                    checkbox("materialize", "Also Build for Existing Rows").checked(true),
                    cluster(),
                ],
            )],
        ),
        ("statistics", Drop) => drop_form(context, "Drop Statistics", vec![]),
        ("detached_table", Edit) => form(
            context.kind,
            mode,
            "Attach Table",
            vec![section("Attach", vec![context.object_field(), cluster()])],
        ),
        ("dropped_table", Edit) => form(
            context.kind,
            mode,
            "Undrop Table",
            vec![section("Undrop", vec![context.object_field(), cluster()])],
        ),
        _ => return Ok(None),
    };
    Ok(Some(spec))
}

const DEFAULT_KINDS: &[&str] = &["", "DEFAULT", "MATERIALIZED", "EPHEMERAL", "ALIAS"];

const INDEX_TYPES: &[&str] = &[
    "minmax",
    "set",
    "bloom_filter",
    "ngrambf_v1",
    "tokenbf_v1",
    "sparse_grams",
    "text",
    "vector_similarity",
    "hypothesis",
];

pub(super) fn engine_with_arguments(engine: &str, arguments: Option<&str>) -> String {
    match arguments {
        Some(arguments) => format!("{engine}({arguments})"),
        None => engine.to_string(),
    }
}

/// `(expression)`, unless it is already in parentheses.
fn in_parentheses(expression: &str) -> String {
    if expression.starts_with('(') && expression.ends_with(')') {
        expression.to_string()
    } else {
        format!("({expression})")
    }
}

fn column_definition(form: &Submission) -> String {
    let mut definition = String::new();
    if let Some(data_type) = form.sql("type") {
        definition.push_str(&format!(" {data_type}"));
    }
    if let Some(kind) = form.text("default_kind") {
        definition.push_str(&format!(" {kind}"));
        if let Some(expression) = form.sql("default_expression") {
            definition.push_str(&format!(" {expression}"));
        }
    }
    definition
}

fn position(form: &Submission) -> String {
    if form.is_checked("first") {
        " FIRST".to_string()
    } else {
        form.text("after")
            .map(|name| format!(" AFTER {}", quote_identifier(name)))
            .unwrap_or_default()
    }
}

fn index_definition(form: &Submission) -> Result<String> {
    let granularity = form
        .text("granularity")
        .map(|granularity| format!(" GRANULARITY {granularity}"))
        .unwrap_or_default();
    Ok(format!(
        "{} {} TYPE {}{granularity}",
        quote_identifier(form.required("name", "Name")?),
        in_parentheses(form.required("expression", "Expression")?),
        engine_with_arguments(
            form.text("type").unwrap_or("minmax"),
            form.sql("type_arguments")
        ),
    ))
}

pub(super) fn statements(
    kind: &str,
    mode: zqlz_core::ObjectFormMode,
    form: &Submission,
) -> Result<Option<Vec<String>>> {
    let cluster = form.on_cluster();
    let one = |statement: String| Ok(Some(vec![statement]));
    // `ALTER TABLE t ON CLUSTER c <action>` on the table that a column, index or part is in.
    let alter = |action: String| -> Result<String> {
        Ok(format!(
            "ALTER TABLE {}{cluster} {action}",
            form.parent_table()?
        ))
    };
    let object = || form.object_name().map(|name| quote_identifier(&name));
    let if_not_exists = form.flag("if_not_exists", "IF NOT EXISTS");
    let wait = if form.is_checked("wait") {
        " SETTINGS mutations_sync = 1"
    } else {
        ""
    };
    let in_partition = form.in_partition();

    match (kind, mode) {
        ("database", Create) => one(format!(
            "CREATE DATABASE{if_not_exists} {}{cluster}\nENGINE = {}{}{}",
            quote_identifier(form.required("name", "Name")?),
            engine_with_arguments(
                form.text("engine").unwrap_or("Atomic"),
                form.sql("engine_arguments")
            ),
            form.settings_clause("settings"),
            form.comment_clause(),
        )),
        ("database", Edit) => {
            let name = object()?;
            let mut statements = Vec::new();
            if form.is_changed("comment") {
                statements.push(format!(
                    "ALTER DATABASE {name}{cluster} MODIFY COMMENT {}",
                    quote_string(form.text("comment").unwrap_or_default())
                ));
            }
            if !form.pairs("settings").is_empty() {
                statements.push(format!(
                    "ALTER DATABASE {name}{cluster} MODIFY SETTING {}",
                    settings(form.pairs("settings"))
                ));
            }
            if form.is_changed("name") {
                statements.push(format!(
                    "RENAME DATABASE {name} TO {}{cluster}",
                    quote_identifier(form.required("name", "Name")?)
                ));
            }
            Ok(Some(statements))
        }
        ("database", Drop) => one(format!(
            "DROP DATABASE {}{cluster}{}",
            object()?,
            form.flag("sync", "SYNC")
        )),
        ("database_truncate", Drop) => one(match form.text("like") {
            Some(pattern) => format!(
                "TRUNCATE ALL TABLES FROM {} LIKE {}{cluster}",
                object()?,
                quote_string(pattern)
            ),
            None => format!("TRUNCATE DATABASE {}{cluster}", object()?),
        }),
        ("table", Create) => one(create_table(form)?),
        ("table", Edit) => Ok(Some(edit_table(form)?)),
        ("table", Drop) => one(format!(
            "DROP TABLE{} {}{cluster}{}",
            form.flag("if_empty", "IF EMPTY"),
            form.relation()?,
            form.flag("sync", "SYNC"),
        )),
        ("table_truncate", Drop) => one(format!(
            "TRUNCATE TABLE {}{cluster}{}",
            form.relation()?,
            form.flag("sync", "SYNC")
        )),
        ("table_detach", Edit) => {
            let object = form.object()?;
            let what = match object.kind_id.as_str() {
                "dictionary" => "DICTIONARY",
                "view" | "materialized_view" => "VIEW",
                _ => "TABLE",
            };
            one(format!(
                "DETACH {what} {}{cluster}{}{}",
                form.relation()?,
                form.flag("permanently", "PERMANENTLY"),
                form.flag("sync", "SYNC"),
            ))
        }
        ("table_optimize", Edit) => {
            let deduplicate = match form.sql("deduplicate_by") {
                Some(columns) => format!(" DEDUPLICATE BY {columns}"),
                None => form.flag("deduplicate", "DEDUPLICATE"),
            };
            let partition = form
                .sql("partition")
                .map(|partition| format!(" PARTITION {partition}"))
                .unwrap_or_default();
            one(format!(
                "OPTIMIZE TABLE {}{cluster}{partition}{}{deduplicate}{}",
                form.relation()?,
                form.flag("final", "FINAL"),
                form.flag("cleanup", "CLEANUP"),
            ))
        }
        ("table_exchange", Edit) => one(format!(
            "EXCHANGE TABLES {} AND {}{cluster}",
            form.relation()?,
            form.table_from("other", "Other table")?
        )),
        ("table_move", Edit) => one(format!(
            "RENAME TABLE {} TO {}.{}{cluster}",
            form.relation()?,
            quote_identifier(form.required("target_database", "Database")?),
            object()?
        )),
        ("table_copy", Edit) => {
            let target = form.table_from("target", "New table")?;
            let source = form.relation()?;
            let engine = form.clause("ENGINE =", "engine");
            let content = form.text("content").unwrap_or_default();
            if content.ends_with("(shared parts)") {
                return one(format!(
                    "CREATE TABLE {target}{cluster} CLONE AS {source}{engine}"
                ));
            }
            let mut statements = vec![format!(
                "CREATE TABLE {target}{cluster} AS {source}{engine}"
            )];
            if content.ends_with("(inserted again)") {
                statements.push(format!("INSERT INTO {target} SELECT * FROM {source}"));
            }
            Ok(Some(statements))
        }
        ("table_command", Edit) => {
            let command = form.required("command", "Command")?;
            let (_, template) = TABLE_COMMANDS
                .iter()
                .find(|(label, _)| *label == command)
                .ok_or_else(|| ZqlzError::Query(format!("Unknown command: {command}")))?;
            let table = form.relation()?;
            Ok(Some(
                template
                    .split("; ")
                    .map(|statement| statement.replace("{table}", &table))
                    .collect(),
            ))
        }
        ("table_freeze", Edit) => {
            let action = form.text("action").unwrap_or("Freeze").to_ascii_uppercase();
            let partition = form
                .sql("partition")
                .map(|partition| format!(" PARTITION {partition}"))
                .unwrap_or_default();
            let name = form
                .text("backup_name")
                .map(|name| format!(" WITH NAME {}", quote_string(name)))
                .unwrap_or_default();
            one(format!(
                "ALTER TABLE {}{cluster} {action}{partition}{name}",
                form.relation()?
            ))
        }
        ("table_fetch", Edit) => {
            let table = form.relation()?;
            let partition = form.required("partition", "Partition")?;
            let mut statements = vec![format!(
                "ALTER TABLE {table} FETCH PARTITION {partition} FROM {}",
                quote_string(form.required("path", "Path in Keeper")?)
            )];
            if form.is_checked("attach") {
                statements.push(format!("ALTER TABLE {table} ATTACH PARTITION {partition}"));
            }
            Ok(Some(statements))
        }
        ("mutation", Create) | ("table_mutation", Edit) => {
            one(mutation(form, &in_partition, wait)?)
        }
        ("column", Create) => {
            let comment = form
                .text("comment")
                .map(|comment| format!(" COMMENT {}", quote_string(comment)))
                .unwrap_or_default();
            let wrapped = |keyword: &str, id: &str| {
                form.sql(id)
                    .map(|text| format!(" {keyword}({text})"))
                    .unwrap_or_default()
            };
            let ttl = form
                .sql("ttl")
                .map(|ttl| format!(" TTL {ttl}"))
                .unwrap_or_default();
            let column_settings = match form.pairs("settings") {
                [] => String::new(),
                pairs => format!(" SETTINGS ({})", settings(pairs)),
            };
            one(alter(format!(
                "ADD COLUMN{if_not_exists} {}{}{comment}{}{}{ttl}{column_settings}{}",
                quote_identifier(form.required("name", "Name")?),
                column_definition(form),
                wrapped("CODEC", "codec"),
                wrapped("STATISTICS", "statistics"),
                position(form),
            ))?)
        }
        ("column", Edit) => {
            let name = object()?;
            let mut statements = Vec::new();
            let default_is_changed =
                form.is_changed("default_kind") || form.is_changed("default_expression");
            let is_moved = form.is_checked("first") || form.text("after").is_some();
            if default_is_changed
                && form.text("default_kind").is_none()
                && let Some(previous) = form
                    .before
                    .get("default_kind")
                    .and_then(|kind| kind.as_string())
            {
                statements.push(alter(format!("MODIFY COLUMN {name} REMOVE {previous}"))?);
            }
            if form.is_changed("type")
                || (default_is_changed && form.text("default_kind").is_some())
                || is_moved
            {
                statements.push(alter(format!(
                    "MODIFY COLUMN {name}{}{}",
                    column_definition(form),
                    position(form)
                ))?);
            }
            if form.is_changed("codec") {
                statements.push(alter(match form.sql("codec") {
                    Some(codec) => format!("MODIFY COLUMN {name} CODEC({codec})"),
                    None => format!("MODIFY COLUMN {name} REMOVE CODEC"),
                })?);
            }
            if form.is_checked("remove_ttl") {
                statements.push(alter(format!("MODIFY COLUMN {name} REMOVE TTL"))?);
            } else if let Some(ttl) = form.sql("ttl") {
                statements.push(alter(format!("MODIFY COLUMN {name} TTL {ttl}"))?);
            }
            if !form.pairs("settings").is_empty() {
                statements.push(alter(format!(
                    "MODIFY COLUMN {name} MODIFY SETTING {}",
                    settings(form.pairs("settings"))
                ))?);
            }
            if form.is_changed("comment") {
                statements.push(alter(format!(
                    "COMMENT COLUMN {name} {}",
                    quote_string(form.text("comment").unwrap_or_default())
                ))?);
            }
            if form.is_changed("name") {
                statements.push(alter(format!(
                    "RENAME COLUMN {name} TO {}",
                    quote_identifier(form.required("name", "Name")?)
                ))?);
            }
            Ok(Some(statements))
        }
        ("column" | "index" | "projection" | "constraint", Drop) => one(alter(format!(
            "DROP {} {}",
            kind.to_ascii_uppercase(),
            object()?
        ))?),
        ("statistics", Drop) => one(alter(format!("DROP STATISTICS {}", object()?))?),
        ("column_clear" | "index_clear" | "projection_clear", Drop) => {
            let what = kind.trim_end_matches("_clear").to_ascii_uppercase();
            // Without a partition the data of every one is cleared.
            one(alter(format!("CLEAR {what} {}{in_partition}", object()?))?)
        }
        ("statistics_clear", Drop) => one(alter(format!("CLEAR STATISTICS {}", object()?))?),
        ("column_materialize" | "index_materialize" | "projection_materialize", Edit) => {
            let what = kind.trim_end_matches("_materialize").to_ascii_uppercase();
            one(format!(
                "{}{wait}",
                alter(format!("MATERIALIZE {what} {}{in_partition}", object()?))?
            ))
        }
        ("statistics_materialize", Edit) => one(format!(
            "{}{wait}",
            alter(format!("MATERIALIZE STATISTICS {}", object()?))?
        )),
        ("index", Create) => {
            let mut statements = vec![alter(format!(
                "ADD INDEX{if_not_exists} {}{}",
                index_definition(form)?,
                position(form)
            ))?];
            if form.is_checked("materialize") {
                statements.push(alter(format!(
                    "MATERIALIZE INDEX {}",
                    quote_identifier(form.required("name", "Name")?)
                ))?);
            }
            Ok(Some(statements))
        }
        ("index", Edit) => {
            let is_changed = [
                "name",
                "expression",
                "type",
                "type_arguments",
                "granularity",
            ]
            .iter()
            .any(|id| form.is_changed(id));
            if !is_changed {
                return Ok(Some(Vec::new()));
            }
            // An index cannot be altered, only replaced.
            let mut statements = vec![
                alter(format!("DROP INDEX {}", object()?))?,
                alter(format!("ADD INDEX {}", index_definition(form)?))?,
            ];
            if form.is_checked("materialize") {
                statements.push(alter(format!(
                    "MATERIALIZE INDEX {}",
                    quote_identifier(form.required("name", "Name")?)
                ))?);
            }
            Ok(Some(statements))
        }
        ("projection", Create) => {
            let name = quote_identifier(form.required("name", "Name")?);
            let query = form.required("query", "Query")?;
            let query = if query.to_ascii_uppercase().starts_with("INDEX ") {
                query.to_string()
            } else {
                in_parentheses(query)
            };
            let with_settings = match form.pairs("settings") {
                [] => String::new(),
                pairs => format!(" WITH SETTINGS ({})", settings(pairs)),
            };
            let mut statements = vec![alter(format!(
                "ADD PROJECTION{if_not_exists} {name} {query}{with_settings}"
            ))?];
            if form.is_checked("materialize") {
                statements.push(alter(format!("MATERIALIZE PROJECTION {name}"))?);
            }
            Ok(Some(statements))
        }
        ("constraint", Create) => one(alter(format!(
            "ADD CONSTRAINT {} {} {}",
            quote_identifier(form.required("name", "Name")?),
            form.text("kind").unwrap_or("CHECK"),
            form.required("expression", "Condition")?
        ))?),
        ("statistics", Create | Edit) => {
            let verb = if mode == Create { "ADD" } else { "MODIFY" };
            let columns = form.required("columns", "Columns")?;
            let columns: Vec<&str> = columns.split(',').map(str::trim).collect();
            let columns = identifiers(&columns);
            let mut statements = vec![alter(format!(
                "{verb} STATISTICS {columns} TYPE {}",
                form.required("types", "Types")?
            ))?];
            if form.is_checked("materialize") {
                statements.push(alter(format!("MATERIALIZE STATISTICS {columns}"))?);
            }
            Ok(Some(statements))
        }
        ("detached_table", Edit) => one(format!("ATTACH TABLE {}{cluster}", form.relation()?)),
        ("dropped_table", Edit) => {
            // Several dropped tables may have had the same name.
            let uuid = form
                .object()?
                .signature
                .as_deref()
                .map(|uuid| format!(" UUID {}", quote_string(uuid)))
                .unwrap_or_default();
            one(format!("UNDROP TABLE {}{uuid}{cluster}", form.relation()?))
        }
        _ => Ok(None),
    }
}

fn create_table(form: &Submission) -> Result<String> {
    let cluster = form.on_cluster();
    let is_temporary = form.is_checked("temporary");
    let engine = form.text("engine").unwrap_or("MergeTree");
    let name = if is_temporary {
        quote_identifier(form.required("name", "Name")?)
    } else {
        form.new_relation()?
    };
    let mut elements: Vec<String> = form
        .sql("columns")
        .map(|columns| columns.trim_end_matches(',').replace('\n', "\n    "))
        .into_iter()
        .collect();
    for (id, keyword) in [
        ("indexes", "INDEX"),
        ("projections", "PROJECTION"),
        ("constraints", "CONSTRAINT"),
    ] {
        elements.extend(form.list(id).into_iter().map(|entry| {
            let has_keyword = entry
                .get(..keyword.len() + 1)
                .is_some_and(|start| start.trim_end().eq_ignore_ascii_case(keyword));
            if has_keyword {
                entry.to_string()
            } else {
                format!("{keyword} {entry}")
            }
        }));
    }
    let source = form.sql("as");
    if elements.is_empty() && source.is_none() {
        return Err(missing("At least one column"));
    }
    let elements = if elements.is_empty() {
        String::new()
    } else {
        format!("\n(\n    {}\n)", elements.join(",\n    "))
    };
    let mut statement = format!(
        "CREATE{}{} TABLE{} {name}{cluster}{elements}\nENGINE = {}",
        form.flag("or_replace", "OR REPLACE"),
        form.flag("temporary", "TEMPORARY"),
        form.flag("if_not_exists", "IF NOT EXISTS"),
        engine_with_arguments(engine, form.sql("engine_arguments")),
    );
    if engine.ends_with("MergeTree") {
        statement.push_str(&form.clause("PARTITION BY", "partition_by"));
        statement.push_str(&form.clause("PRIMARY KEY", "primary_key"));
        // Without a key the server wants to be told that this is meant.
        statement.push_str(&format!(
            "\nORDER BY {}",
            form.sql("order_by")
                .map_or_else(|| "tuple()".to_string(), key_expression)
        ));
        statement.push_str(&form.clause("SAMPLE BY", "sample_by"));
        statement.push_str(&form.clause("TTL", "ttl"));
    } else {
        // `id` is filled in for the default engine, and other engines refuse most of these.
        statement.push_str(&form.clause("PARTITION BY", "partition_by"));
        statement.push_str(&form.clause("PRIMARY KEY", "primary_key"));
    }
    statement.push_str(&form.settings_clause("settings"));
    if let Some(source) = source {
        let is_query = ["SELECT", "WITH", "(", "FROM"]
            .iter()
            .any(|word| source.to_ascii_uppercase().starts_with(word));
        if is_query || source.ends_with(')') {
            statement.push_str(&format!("\nAS {source}"));
        } else {
            // `CREATE TABLE a AS b` names the source before the engine.
            let source = form.any_table(source);
            statement = statement.replacen("\nENGINE = ", &format!("\nAS {source}\nENGINE = "), 1);
        }
    }
    statement.push_str(&form.comment_clause());
    Ok(statement)
}

/// `a, b` has to be in parentheses, and `a` does not.
fn key_expression(expression: &str) -> String {
    if crate::types::split_arguments(expression).len() > 1 {
        format!("({expression})")
    } else {
        expression.to_string()
    }
}

fn edit_table(form: &Submission) -> Result<Vec<String>> {
    let table = form.relation()?;
    let cluster = form.on_cluster();
    let alter = |action: String| format!("ALTER TABLE {table}{cluster} {action}");
    let mut statements = Vec::new();
    if form.is_changed("comment") {
        statements.push(alter(format!(
            "MODIFY COMMENT {}",
            quote_string(form.text("comment").unwrap_or_default())
        )));
    }
    if form.is_changed("order_by") {
        let expression = form.required("order_by", "Order By")?;
        statements.push(alter(format!(
            "MODIFY ORDER BY {}",
            key_expression(expression)
        )));
    }
    if form.is_changed("sample_by") {
        statements.push(alter(match form.sql("sample_by") {
            Some(expression) => format!("MODIFY SAMPLE BY {expression}"),
            None => "REMOVE SAMPLE BY".to_string(),
        }));
    }
    if form.is_changed("ttl") {
        statements.push(alter(match form.sql("ttl") {
            Some(expression) => format!("MODIFY TTL {expression}"),
            None => "REMOVE TTL".to_string(),
        }));
    }
    let previous = form.previous_pairs("settings");
    let current = form.pairs("settings");
    let changed: Vec<_> = current
        .iter()
        .filter(|entry| !previous.contains(entry))
        .cloned()
        .collect();
    if !changed.is_empty() {
        statements.push(alter(format!("MODIFY SETTING {}", settings(&changed))));
    }
    let removed: Vec<&str> = previous
        .iter()
        .map(|(name, _)| name.as_str())
        .filter(|name| !current.iter().any(|(kept, _)| kept == name))
        .collect();
    if form.values.contains_key("settings") && !removed.is_empty() {
        statements.push(alter(format!("RESET SETTING {}", removed.join(", "))));
    }
    if form.is_changed("name") {
        statements.push(format!(
            "RENAME TABLE {table} TO {}{cluster}",
            form.new_relation()?
        ));
    }
    Ok(statements)
}

fn mutation(form: &Submission, in_partition: &str, wait: &str) -> Result<String> {
    let table = match form.object {
        Some(_) => form.relation()?,
        None => form.table_from("table", "Table")?,
    };
    let cluster = form.on_cluster();
    let condition = || form.required("condition", "Where");
    let assignments = || form.required("assignments", "Set");
    let action = form.text("action").unwrap_or("Update rows");
    Ok(match action {
        "Update rows (lightweight)" => format!(
            "UPDATE {table}{cluster} SET {}{in_partition} WHERE {}",
            assignments()?,
            condition()?
        ),
        "Delete rows" => format!(
            "DELETE FROM {table}{cluster}{in_partition} WHERE {}",
            condition()?
        ),
        "Update rows" => format!(
            "ALTER TABLE {table}{cluster} UPDATE {}{in_partition} WHERE {}{wait}",
            assignments()?,
            condition()?
        ),
        "Delete rows (rewrites parts)" => format!(
            "ALTER TABLE {table}{cluster} DELETE{in_partition} WHERE {}{wait}",
            condition()?
        ),
        "Apply deleted rows" => {
            format!("ALTER TABLE {table}{cluster} APPLY DELETED MASK{in_partition}{wait}")
        }
        "Apply patches" => {
            format!("ALTER TABLE {table}{cluster} APPLY PATCHES{in_partition}{wait}")
        }
        "Materialize TTL" => {
            format!("ALTER TABLE {table}{cluster} MATERIALIZE TTL{in_partition}{wait}")
        }
        "Rewrite parts" => {
            format!("ALTER TABLE {table}{cluster} REWRITE PARTS{in_partition}{wait}")
        }
        other => return Err(ZqlzError::Query(format!("Unknown action: {other}"))),
    })
}
