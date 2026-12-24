//! Partitions and parts, which are what the server stores, moves and drops as a whole.

use zqlz_core::ObjectFormMode::{Create, Drop, Edit};
use zqlz_core::{ObjectFormMode, ObjectFormSpec, Result};

use super::fields::*;
use super::{Context, drop_form};
use crate::sql::quote_string;

pub(super) async fn spec(context: &Context<'_>) -> Result<Option<ObjectFormSpec>> {
    let mode = context.mode;
    let table = || {
        text("table", "Table")
            .value(context.table_name())
            .read_only()
    };
    let cluster = || cluster_field(context.cluster);
    let simple = |title: &str, mut fields: Vec<zqlz_core::ObjectFormField>| {
        fields.insert(0, table());
        fields.insert(1, context.object_field());
        // Attaching on every replica at once could store the rows twice, so the server refuses.
        if context.kind != "detached_part" {
            fields.push(cluster());
        }
        Ok(Some(form(
            context.kind,
            mode,
            title,
            vec![section("Partition or Part", fields)],
        )))
    };
    match (context.kind, mode) {
        ("partition" | "part", Drop) => Ok(Some(drop_form(
            context,
            if context.kind == "part" {
                "Drop Part"
            } else {
                "Drop Partition"
            },
            vec![],
        ))),
        ("detached_part", Drop) => Ok(Some(drop_form(context, "Delete Detached Part", vec![]))),
        ("partition_forget", Drop) => Ok(Some(drop_form(context, "Forget Partition", vec![]))),
        ("partition_detach" | "part_detach", Edit) => simple("Detach", vec![]),
        ("detached_part", Edit) => simple(
            "Attach Part",
            vec![checkbox(
                "whole_partition",
                "Attach Every Detached Part of Its Partition",
            )],
        ),
        ("partition_optimize", Edit) => simple(
            "Merge Partition",
            vec![
                checkbox("final", "Final").checked(true),
                checkbox("deduplicate", "Deduplicate"),
            ],
        ),
        ("partition_freeze", Edit) => simple(
            "Freeze Partition",
            vec![
                select("action", "Action", &["Freeze", "Unfreeze"]),
                text("backup_name", "Name").help_text("Needed to unfreeze"),
            ],
        ),
        ("partition_move" | "part_move", Edit) => {
            let mut targets = vec!["DISK", "VOLUME"];
            if context.kind == "partition_move" {
                targets.push("TABLE");
            }
            simple(
                "Move",
                vec![
                    select("target", "To", &targets),
                    text("target_name", "Name").required(),
                ],
            )
        }
        ("partition_copy", Edit) => simple(
            "Copy to Another Table",
            vec![
                text("target_table", "Table")
                    .placeholder("database.table")
                    .required(),
                checkbox("replace", "Replace the Partition There"),
            ],
        ),
        ("partition_clear", Drop) => Ok(Some(drop_form(
            context,
            "Clear a Column or Index in This Partition",
            vec![
                select("what", "Clear", &["COLUMN", "INDEX", "PROJECTION"]),
                text("target_name", "Name").required(),
            ],
        ))),
        ("part_merge", Create) => Ok(Some(form(
            context.kind,
            mode,
            "Merge Parts",
            vec![section(
                "Parts",
                vec![
                    text("table", "Table")
                        .placeholder("database.table")
                        .required(),
                    list("parts", "Parts").placeholder("all_1_1_0").required(),
                    cluster(),
                ],
            )],
        ))),
        _ => Ok(None),
    }
}

pub(super) fn statements(
    kind: &str,
    mode: ObjectFormMode,
    form: &Submission,
) -> Result<Option<Vec<String>>> {
    let cluster = form.on_cluster();
    if (kind, mode) == ("part_merge", Create) {
        let parts: Vec<_> = form.list("parts").into_iter().map(quote_string).collect();
        if parts.is_empty() {
            return Err(missing("At least one part"));
        }
        return Ok(Some(vec![format!(
            "SYSTEM SCHEDULE MERGE {} PARTS {}",
            form.table_from("table", "Table")?,
            parts.join(", ")
        )]));
    }
    let is_ours = kind.starts_with("part") || kind == "detached_part";
    if !is_ours {
        return Ok(None);
    }
    let name = quote_string(&form.object_name()?);
    // A partition's ID, unlike its value, is the same text for any type of key.
    let target = if kind.starts_with("partition") {
        format!("PARTITION ID {name}")
    } else {
        format!("PART {name}")
    };
    let table = form.parent_table()?;
    let alter = |action: String| Ok(Some(vec![format!("ALTER TABLE {table}{cluster} {action}")]));
    match (kind, mode) {
        ("partition" | "part", Drop) => alter(format!("DROP {target}")),
        ("detached_part", Drop) => alter(format!(
            "DROP DETACHED PART {name} SETTINGS allow_drop_detached = 1"
        )),
        ("partition_forget", Drop) => alter(format!("FORGET {target}")),
        ("partition_detach" | "part_detach", Edit) => alter(format!("DETACH {target}")),
        ("detached_part", Edit) => {
            let attached = if form.is_checked("whole_partition") {
                let part = form.object_name()?;
                let partition = part.split('_').next().unwrap_or_default();
                format!("PARTITION ID {}", quote_string(partition))
            } else {
                target
            };
            Ok(Some(vec![format!("ALTER TABLE {table} ATTACH {attached}")]))
        }
        ("partition_optimize", Edit) => Ok(Some(vec![format!(
            "OPTIMIZE TABLE {table}{cluster} {target}{}{}",
            form.flag("final", "FINAL"),
            form.flag("deduplicate", "DEDUPLICATE"),
        )])),
        ("partition_freeze", Edit) => {
            let action = form.text("action").unwrap_or("Freeze").to_ascii_uppercase();
            let label = form
                .text("backup_name")
                .map(|label| format!(" WITH NAME {}", quote_string(label)))
                .unwrap_or_default();
            alter(format!("{action} {target}{label}"))
        }
        ("partition_move" | "part_move", Edit) => {
            let to = form.required("target_name", "Name")?;
            alter(match form.text("target").unwrap_or("DISK") {
                "TABLE" => format!("MOVE {target} TO TABLE {}", form.any_table(to)),
                storage => format!("MOVE {target} TO {storage} {}", quote_string(to)),
            })
        }
        ("partition_copy", Edit) => {
            let destination = form.table_from("target_table", "Table")?;
            let verb = if form.is_checked("replace") {
                "REPLACE"
            } else {
                "ATTACH"
            };
            Ok(Some(vec![format!(
                "ALTER TABLE {destination}{cluster} {verb} {target} FROM {table}"
            )]))
        }
        ("partition_clear", Drop) => alter(format!(
            "CLEAR {} {} IN {target}",
            form.text("what").unwrap_or("COLUMN"),
            crate::sql::quote_identifier(form.required("target_name", "Name")?)
        )),
        _ => Ok(None),
    }
}
