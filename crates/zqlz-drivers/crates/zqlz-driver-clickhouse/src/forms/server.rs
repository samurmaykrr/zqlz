//! What runs on the server: queries, mutations, backups, replication and its own commands.

use zqlz_core::ObjectFormMode::{Create, Drop, Edit};
use zqlz_core::{ObjectFormMode, ObjectFormSpec, Result};

use super::fields::*;
use super::{Context, drop_form};
use crate::sql::{quote_identifier, quote_string};

const SYSTEM_COMMANDS: &[&str] = &[
    "FLUSH LOGS",
    "FLUSH ASYNC INSERT QUEUE",
    "RELOAD CONFIG",
    "RELOAD USERS",
    "RELOAD DICTIONARIES",
    "RELOAD EMBEDDED DICTIONARIES",
    "RELOAD FUNCTIONS",
    "RELOAD ASYNCHRONOUS METRICS",
    "UNLOAD DICTIONARIES",
    "STOP MERGES",
    "START MERGES",
    "STOP TTL MERGES",
    "START TTL MERGES",
    "STOP MOVES",
    "START MOVES",
    "STOP FETCHES",
    "START FETCHES",
    "STOP REPLICATED SENDS",
    "START REPLICATED SENDS",
    "STOP REPLICATION QUEUES",
    "START REPLICATION QUEUES",
    "STOP DISTRIBUTED SENDS",
    "START DISTRIBUTED SENDS",
    "STOP CLEANUP",
    "START CLEANUP",
    "STOP VIEWS",
    "START VIEWS",
    "STOP LISTEN QUERIES ALL",
    "START LISTEN QUERIES ALL",
    "RESTART REPLICAS",
    "RECONNECT ZOOKEEPER",
    "SYNC TRANSACTION LOG",
    "SYNC FILE CACHE",
    "SYNC FILESYSTEM CACHE",
    "RESET DDL WORKER",
    "JEMALLOC PURGE",
    "DROP DNS CACHE",
    "DROP MARK CACHE",
    "DROP PRIMARY INDEX CACHE",
    "DROP INDEX MARK CACHE",
    "DROP INDEX UNCOMPRESSED CACHE",
    "DROP UNCOMPRESSED CACHE",
    "DROP MMAP CACHE",
    "DROP QUERY CACHE",
    "DROP QUERY CONDITION CACHE",
    "DROP COMPILED EXPRESSION CACHE",
    "DROP FILESYSTEM CACHE",
    "DROP PAGE CACHE",
    "DROP SCHEMA CACHE",
    "DROP FORMAT SCHEMA CACHE",
    "DROP S3 CLIENT CACHE",
    "DROP CONNECTIONS CACHE",
    "DROP ICEBERG METADATA CACHE",
    "DROP VECTOR SIMILARITY INDEX CACHE",
    "SHUTDOWN",
    "KILL",
];

/// The statements that take one of these as their object, by the kind it is listed as.
const REPLICA_COMMANDS: &[&str] = &[
    "SYNC REPLICA",
    "RESTART REPLICA",
    "RESTORE REPLICA",
    "STOP FETCHES",
    "START FETCHES",
    "STOP REPLICATED SENDS",
    "START REPLICATED SENDS",
    "STOP REPLICATION QUEUES",
    "START REPLICATION QUEUES",
    "STOP PULLING REPLICATION LOG",
    "START PULLING REPLICATION LOG",
    "STOP MERGES",
    "START MERGES",
];

const DISTRIBUTED_COMMANDS: &[&str] = &[
    "FLUSH DISTRIBUTED",
    "STOP DISTRIBUTED SENDS",
    "START DISTRIBUTED SENDS",
];

const WHOLE_SERVER: &str = "Everything";

pub(super) async fn spec(context: &Context<'_>) -> Result<Option<ObjectFormSpec>> {
    let mode = context.mode;
    let cluster = || cluster_field(context.cluster);
    let what_to_back_up = |scope: &[&str], name: String| {
        vec![
            select("scope", "What", scope),
            text("name", "Name")
                .value(name)
                .placeholder("database.table or database"),
            text("partitions", "Partitions").placeholder("'2024-01', '2024-02'"),
            text("except", "Except Tables").placeholder("shop.logs, shop.cache"),
        ]
    };
    let spec = match (context.kind, mode) {
        ("process", Drop) => drop_form(
            context,
            "Kill Query",
            vec![checkbox("sync", "Wait Until It Has Stopped")],
        ),
        ("mutation", Drop) => drop_form(context, "Kill Mutation", vec![]),
        ("transaction", Drop) => drop_form(context, "Kill Transaction", vec![]),
        ("part_shard_move", Drop) => drop_form(context, "Cancel Move Between Shards", vec![]),
        ("backup_cancel", Drop) => drop_form(context, "Cancel", vec![]),
        ("setting", Edit) => {
            let row = context
                .row(
                    "SELECT value, toString(description), type FROM system.settings WHERE name = ?",
                    &[&context.name()],
                )
                .await?;
            let value = |index: usize| row.get(index).cloned().unwrap_or_default();
            form(
                context.kind,
                mode,
                "Change Setting",
                vec![section(
                    "Setting",
                    vec![
                        text("name", "Name").value(context.name()).read_only(),
                        text("type", "Type").value(value(2)).read_only(),
                        text("value", "Value").value(value(0)).help_text(
                            value(1)
                                .lines()
                                .find(|line| !line.trim().is_empty())
                                .unwrap_or("")
                                .trim()
                                .to_string(),
                        ),
                        checkbox("reset", "Back to Its Default"),
                    ],
                )],
            )
        }
        ("system_command", Create) => form(
            context.kind,
            mode,
            "Run a System Command",
            vec![section(
                "Command",
                vec![
                    select(
                        "command",
                        "SYSTEM",
                        &context.system_commands(SYSTEM_COMMANDS).await,
                    )
                    .required(),
                    text("arguments", "Arguments").help_text(
                        "Such as the table of a command that is for one, or the logs to flush",
                    ),
                    cluster(),
                ],
            )],
        ),
        ("fail_point", Edit) => form(
            context.kind,
            mode,
            "Switch Fail Point",
            vec![section(
                "Fail Point",
                vec![
                    context.object_field(),
                    select("action", "Action", &["ENABLE", "DISABLE"]),
                ],
            )],
        ),
        ("disk_command", Edit) => form(
            context.kind,
            mode,
            "Restart Disk",
            vec![section("Disk", vec![context.object_field()])],
        ),
        ("replica_command", Edit) => form(
            context.kind,
            mode,
            "Control Replica",
            vec![section(
                "Command",
                vec![
                    context.object_field(),
                    select("command", "SYSTEM", REPLICA_COMMANDS),
                ],
            )],
        ),
        ("replica_drop", Drop) => drop_form(
            context,
            "Forget a Lost Replica",
            vec![
                text("replica", "Replica")
                    .placeholder("replica_2")
                    .required()
                    .help_text("A replica that is gone for good; an active one cannot be dropped"),
            ],
        ),
        ("database_replica_drop", Drop) => drop_form(
            context,
            "Forget a Lost Database Replica",
            vec![
                text("replica", "Replica")
                    .placeholder("shard|replica")
                    .required(),
            ],
        ),
        ("database_replica_command", Edit) => form(
            context.kind,
            mode,
            "Control Database Replica",
            vec![section(
                "Command",
                vec![
                    context.object_field(),
                    select(
                        "command",
                        "SYSTEM",
                        &["SYNC DATABASE REPLICA", "RESTORE DATABASE REPLICA"],
                    ),
                ],
            )],
        ),
        ("distributed_command", Edit) => form(
            context.kind,
            mode,
            "Control Distributed Inserts",
            vec![section(
                "Command",
                vec![
                    context.object_field(),
                    select("command", "SYSTEM", DISTRIBUTED_COMMANDS),
                ],
            )],
        ),
        ("async_insert_flush", Edit) => form(
            context.kind,
            mode,
            "Flush Waiting Inserts",
            vec![section("Flush", vec![context.object_field()])],
        ),
        ("backup", Create) | ("table_backup" | "database_backup", Edit) => {
            let scope: &[&str] = match context.kind {
                "table_backup" => &["TABLE"],
                "database_backup" => &["DATABASE"],
                _ => &["TABLE", "DATABASE", WHOLE_SERVER],
            };
            let name = match context.kind {
                "table_backup" => format!("{}.{}", context.database(), context.name()),
                "database_backup" => context.name(),
                _ => String::new(),
            };
            form(
                context.kind,
                mode,
                "Back Up",
                vec![
                    section("What", what_to_back_up(scope, name)),
                    section(
                        "Where To",
                        vec![
                            text("destination", "Destination")
                                .placeholder("Disk('backups', '2026-01-01.zip')")
                                .required()
                                .help_text(
                                    "Disk('disk', 'path'), File('path'), S3('url', 'key', 'secret') or AzureBlobStorage(…)",
                                ),
                            text("base_backup", "Changes Since")
                                .placeholder("Disk('backups', '2025-12-31.zip')")
                                .help_text("An earlier backup, to store only what is new"),
                            password("archive_password", "Archive Password"),
                            pairs("settings", "Settings")
                                .placeholder("compression_method=lzma"),
                            checkbox("structure_only", "Structure Only"),
                            checkbox("async", "In the Background").checked(true),
                            cluster(),
                        ],
                    ),
                ],
            )
        }
        ("restore", Create) => form(
            context.kind,
            mode,
            "Restore",
            vec![
                section("What", {
                    let mut fields =
                        what_to_back_up(&["TABLE", "DATABASE", WHOLE_SERVER], String::new());
                    fields.insert(
                        2,
                        text("new_name", "As").help_text("Another name to restore it under"),
                    );
                    fields
                }),
                section(
                    "Where From",
                    vec![
                        text("destination", "Backup")
                            .placeholder("Disk('backups', '2026-01-01.zip')")
                            .required(),
                        password("archive_password", "Archive Password"),
                        checkbox("structure_only", "Structure Only"),
                        checkbox("allow_non_empty_tables", "Add to Tables That Have Rows"),
                        checkbox("allow_different_table_def", "Accept a Different Definition"),
                        pairs("settings", "Settings"),
                        checkbox("async", "In the Background").checked(true),
                        cluster(),
                    ],
                ),
            ],
        ),
        _ => return Ok(None),
    };
    Ok(Some(spec))
}

pub(super) fn statements(
    kind: &str,
    mode: ObjectFormMode,
    form: &Submission,
) -> Result<Option<Vec<String>>> {
    let cluster = form.on_cluster();
    let one = |statement: String| Ok(Some(vec![statement]));
    let name = || form.object_name();
    match (kind, mode) {
        ("process", Drop) => {
            let how = if form.is_checked("sync") {
                "SYNC"
            } else {
                "ASYNC"
            };
            one(format!(
                "KILL QUERY{cluster} WHERE query_id = {} {how}",
                quote_string(&name()?)
            ))
        }
        ("mutation", Drop) => {
            let object = form.object()?;
            one(format!(
                "KILL MUTATION{cluster} WHERE database = {} AND table = {} AND mutation_id = {}",
                quote_string(form.database()),
                quote_string(object.signature.as_deref().unwrap_or_default()),
                quote_string(&object.name)
            ))
        }
        ("transaction", Drop) => one(format!(
            "KILL TRANSACTION{cluster} WHERE tid_hash = {}",
            quote_string(&name()?)
        )),
        ("part_shard_move", Drop) => one(format!(
            "KILL PART_MOVE_TO_SHARD{cluster} WHERE task_uuid = {}",
            quote_string(&name()?)
        )),
        // A backup runs as a query with its own ID.
        ("backup_cancel", Drop) => one(format!(
            "KILL QUERY{cluster} WHERE query_id = {} ASYNC",
            quote_string(form.object()?.signature.as_deref().unwrap_or_default())
        )),
        ("setting", Edit) => {
            let setting = name()?;
            one(if form.is_checked("reset") {
                format!("SET {setting} = DEFAULT")
            } else {
                format!("SET {setting} = {}", setting_value(form.raw("value")))
            })
        }
        ("system_command", Create) => {
            let command = form.required("command", "Command")?;
            let arguments = form
                .sql("arguments")
                .map(|arguments| format!(" {arguments}"))
                .unwrap_or_default();
            one(format!("SYSTEM {command}{cluster}{arguments}"))
        }
        ("fail_point", Edit) => one(format!(
            "SYSTEM {} FAILPOINT {}",
            form.text("action").unwrap_or("ENABLE"),
            name()?
        )),
        ("disk_command", Edit) => one(format!(
            "SYSTEM RESTART DISK {}",
            quote_identifier(&name()?)
        )),
        ("replica_command" | "distributed_command", Edit) => one(format!(
            "SYSTEM {} {}",
            form.required("command", "Command")?,
            form.relation()?
        )),
        ("database_replica_command", Edit) => one(format!(
            "SYSTEM {} {}",
            form.required("command", "Command")?,
            quote_identifier(&name()?)
        )),
        ("replica_drop", Drop) => one(format!(
            "SYSTEM DROP REPLICA {} FROM TABLE {}",
            quote_string(form.required("replica", "Replica")?),
            form.relation()?
        )),
        ("database_replica_drop", Drop) => one(format!(
            "SYSTEM DROP DATABASE REPLICA {} FROM DATABASE {}",
            quote_string(form.required("replica", "Replica")?),
            quote_identifier(&name()?)
        )),
        ("async_insert_flush", Edit) => one(format!(
            "SYSTEM FLUSH ASYNC INSERT QUEUE {}",
            form.relation()?
        )),
        ("backup", Create) | ("table_backup" | "database_backup", Edit) => {
            one(backup(form, "BACKUP", "TO")?)
        }
        ("restore", Create) => one(backup(form, "RESTORE", "FROM")?),
        _ => Ok(None),
    }
}

fn backup(form: &Submission, verb: &str, preposition: &str) -> Result<String> {
    let scope = form.text("scope").unwrap_or("TABLE");
    let mut what = if scope == WHOLE_SERVER {
        "ALL".to_string()
    } else {
        let object = |name: &str| {
            if scope == "DATABASE" {
                quote_identifier(name)
            } else {
                form.any_table(name)
            }
        };
        let new_name = form
            .text("new_name")
            .map(|name| format!(" AS {}", object(name)))
            .unwrap_or_default();
        format!(
            "{scope} {}{new_name}",
            object(form.required("name", "Name")?)
        )
    };
    if scope == "TABLE" {
        if let Some(partitions) = form.sql("partitions") {
            what.push_str(&format!(" PARTITIONS {partitions}"));
        }
    } else if let Some(tables) = form.text("except") {
        let tables: Vec<String> = tables
            .split(',')
            .map(|table| form.any_table(table.trim()))
            .collect();
        what.push_str(&format!(" EXCEPT TABLES {}", tables.join(", ")));
    }
    let mut options: Vec<String> = Vec::new();
    if let Some(base) = form.sql("base_backup") {
        options.push(format!("base_backup = {base}"));
    }
    let password = form.raw("archive_password");
    if !password.is_empty() {
        options.push(format!("password = {}", quote_string(password)));
    }
    for id in [
        "structure_only",
        "allow_non_empty_tables",
        "allow_different_table_def",
    ] {
        if form.is_checked(id) {
            options.push(format!("{id} = true"));
        }
    }
    if !form.pairs("settings").is_empty() {
        options.push(settings(form.pairs("settings")));
    }
    let settings = if options.is_empty() {
        String::new()
    } else {
        format!("\nSETTINGS {}", options.join(", "))
    };
    Ok(format!(
        "{verb} {what}{}\n{preposition} {}{settings}{}",
        form.on_cluster(),
        form.required("destination", "Destination")?,
        form.flag("async", "ASYNC"),
    ))
}
