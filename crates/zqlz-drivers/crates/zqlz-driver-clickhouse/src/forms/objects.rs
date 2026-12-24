//! Dictionaries, functions, named collections and workload management.

use zqlz_core::ObjectFormMode::{Create, Drop, Edit};
use zqlz_core::{ObjectFormMode, ObjectFormSpec, Result};

use super::fields::*;
use super::{Context, definition_form, definition_statements, drop_form};
use crate::sql::{quote_identifier, quote_string};

const DICTIONARY_SOURCES: &[&str] = &[
    "CLICKHOUSE",
    "MYSQL",
    "POSTGRESQL",
    "MONGODB",
    "REDIS",
    "HTTP",
    "FILE",
    "EXECUTABLE",
    "EXECUTABLE_POOL",
    "CASSANDRA",
    "ODBC",
    "YTSAURUS",
    "NULL",
];

const DICTIONARY_LAYOUTS: &[&str] = &[
    "FLAT",
    "HASHED",
    "SPARSE_HASHED",
    "HASHED_ARRAY",
    "RANGE_HASHED",
    "CACHE",
    "SSD_CACHE",
    "DIRECT",
    "IP_TRIE",
    "REGEXP_TREE",
    "POLYGON",
    "COMPLEX_KEY_HASHED",
    "COMPLEX_KEY_SPARSE_HASHED",
    "COMPLEX_KEY_HASHED_ARRAY",
    "COMPLEX_KEY_RANGE_HASHED",
    "COMPLEX_KEY_CACHE",
    "COMPLEX_KEY_SSD_CACHE",
    "COMPLEX_KEY_DIRECT",
];

pub(super) async fn spec(context: &Context<'_>) -> Result<Option<ObjectFormSpec>> {
    let mode = context.mode;
    let cluster = || cluster_field(context.cluster);
    let or_replace = || checkbox("or_replace", "Replace an Existing One");
    let if_not_exists = || checkbox("if_not_exists", "If Not Exists");
    let spec = match (context.kind, mode) {
        ("dictionary", Create) => form(
            "dictionary",
            mode,
            "Create Dictionary",
            vec![
                section(
                    "Dictionary",
                    vec![
                        text("database", "Database").value(context.database()).required(),
                        text("name", "Name").required(),
                        sql("columns", "Attributes")
                            .value("id UInt64,\nname String DEFAULT ''")
                            .required()
                            .help_text("name type [DEFAULT value] [EXPRESSION expr] [HIERARCHICAL] [INJECTIVE] [IS_OBJECT_ID]"),
                        text("primary_key", "Primary Key").value("id").required(),
                        text("comment", "Comment"),
                    ],
                ),
                section(
                    "Source",
                    vec![
                        select("source", "Source", DICTIONARY_SOURCES),
                        pairs("source_parameters", "Source Parameters")
                            .placeholder("TABLE=customers\nDB=shop")
                            .help_text("Such as HOST, PORT, USER, PASSWORD, DB, TABLE, QUERY, WHERE, URL, FORMAT"),
                    ],
                ),
                section(
                    "In Memory",
                    vec![
                        select("layout", "Layout", DICTIONARY_LAYOUTS),
                        pairs("layout_parameters", "Layout Parameters")
                            .placeholder("SIZE_IN_CELLS=1000000"),
                        text("lifetime_min", "Reload After (seconds)").value("300"),
                        text("lifetime_max", "At the Latest After (seconds)").value("360"),
                        text("range_min", "Range Start Attribute"),
                        text("range_max", "Range End Attribute"),
                        pairs("settings", "Settings"),
                    ],
                ),
                section("Options", vec![or_replace(), if_not_exists(), cluster()]),
            ],
        ),
        ("dictionary", Edit) => {
            let definition = context
                .definition("DICTIONARY", "CREATE OR REPLACE DICTIONARY")
                .await?;
            definition_form(context, "Edit Dictionary", definition)
        }
        ("dictionary", Drop) => {
            drop_form(context, "Drop Dictionary", vec![checkbox("sync", "Sync")])
        }
        ("dictionary_command", Edit) => form(
            context.kind,
            mode,
            "Control Dictionary",
            vec![section(
                "Command",
                vec![
                    context.object_field(),
                    select("command", "Command", &["Reload", "Unload"]),
                ],
            )],
        ),
        ("dictionary_rename", Edit) => form(
            context.kind,
            mode,
            "Rename Dictionary",
            vec![section(
                "Dictionary",
                vec![text("name", "Name").value(context.name()).required(), cluster()],
            )],
        ),
        ("function", Create) => form(
            "function",
            mode,
            "Create Function",
            vec![section(
                "Function",
                vec![
                    text("name", "Name").required(),
                    text("arguments", "Arguments").placeholder("x, y"),
                    sql("expression", "Expression").placeholder("x + y").required(),
                    or_replace(),
                    if_not_exists(),
                    cluster(),
                ],
            )],
        ),
        ("function", Edit) => {
            let definition = context
                .lookup(
                    "SELECT create_query FROM system.functions WHERE name = ?",
                    &[&context.name()],
                )
                .await?;
            let definition = definition.replacen("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1);
            definition_form(context, "Edit Function", definition)
        }
        ("named_collection", Create) => form(
            context.kind,
            mode,
            "Create Named Collection",
            vec![section(
                "Named Collection",
                vec![
                    text("name", "Name").required(),
                    pairs("values", "Values")
                        .placeholder("host=db.example.com\nuser=reader")
                        .required(),
                    list("fixed", "Not Overridable")
                        .help_text("Names of values that queries may not change"),
                    or_replace(),
                    if_not_exists(),
                    cluster(),
                ],
            )],
        ),
        ("named_collection", Edit) => {
            let keys = context
                .lookup(
                    "SELECT arrayStringConcat(arraySort(mapKeys(collection)), ', ') FROM system.named_collections WHERE name = ?",
                    &[&context.name()],
                )
                .await?;
            form(
                context.kind,
                mode,
                "Edit Named Collection",
                vec![section(
                    "Named Collection",
                    vec![
                        text("name", "Name").value(context.name()).read_only(),
                        text("keys", "It Has").value(keys).read_only(),
                        pairs("values", "Values to Add or Change"),
                        text("deleted", "Values to Delete").placeholder("password, port"),
                        cluster(),
                    ],
                )],
            )
        }
        ("workload", Create) => form(
            "workload",
            mode,
            "Create Workload",
            vec![section(
                "Workload",
                vec![
                    text("name", "Name").required(),
                    text("parent", "Parent").help_text("Empty for the one at the top"),
                    list("settings", "Settings")
                        .placeholder("max_io_requests = 100 FOR network_read\nweight = 3"),
                    or_replace(),
                    if_not_exists(),
                    cluster(),
                ],
            )],
        ),
        ("resource", Create) => form(
            "resource",
            mode,
            "Create Resource",
            vec![section(
                "Resource",
                vec![
                    text("name", "Name").required(),
                    list("operations", "Operations")
                        .placeholder("READ DISK s3\nWRITE DISK s3")
                        .help_text("READ|WRITE DISK name, READ|WRITE ANY DISK, MASTER THREAD, WORKER THREAD, QUERY or MEMORY RESERVATION")
                        .required(),
                    or_replace(),
                    if_not_exists(),
                    cluster(),
                ],
            )],
        ),
        ("workload" | "resource" | "handler", Edit) => {
            let what = context.kind.to_ascii_uppercase();
            let definition = context
                .lookup(
                    &format!(
                        "SELECT create_query FROM system.{}s WHERE name = ?",
                        context.kind
                    ),
                    &[&context.name()],
                )
                .await?;
            // A handler can only be dropped and created again.
            let definition = if context.kind == "handler" {
                definition
            } else {
                definition.replacen(
                    &format!("CREATE {what}"),
                    &format!("CREATE OR REPLACE {what}"),
                    1,
                )
            };
            definition_form(context, format!("Edit {}", capitalized(context.kind)), definition)
        }
        ("handler", Create) => form(
            "handler",
            mode,
            "Create HTTP Handler",
            vec![section(
                "Handler",
                vec![
                    text("name", "Name").required(),
                    select("match", "URL Is", &["Exactly", "PREFIX", "REGEXP"]),
                    text("url", "URL").placeholder("/reports/daily").required(),
                    text("methods", "Methods").value("GET"),
                    sql("query", "Query").placeholder("SELECT …").required(),
                    if_not_exists(),
                    cluster(),
                ],
            )],
        ),
        ("function" | "named_collection" | "workload" | "resource" | "handler", Drop) => {
            drop_form(context, "Drop", vec![])
        }
        _ => return Ok(None),
    };
    Ok(Some(spec))
}

fn capitalized(kind: &str) -> String {
    let mut characters = kind.chars();
    characters
        .next()
        .map(|first| first.to_ascii_uppercase().to_string() + characters.as_str())
        .unwrap_or_default()
}

/// `NAME value` pairs of a dictionary's source or layout.
fn parameters(pairs: &[(String, String)]) -> String {
    pairs
        .iter()
        .map(|(name, value)| format!("{} {}", name.trim(), setting_value(value)))
        .collect::<Vec<_>>()
        .join(" ")
}

pub(super) fn statements(
    kind: &str,
    mode: ObjectFormMode,
    form: &Submission,
) -> Result<Option<Vec<String>>> {
    let cluster = form.on_cluster();
    let one = |statement: String| Ok(Some(vec![statement]));
    let what = kind.replace('_', " ").to_ascii_uppercase();
    let create = |name: String| {
        format!(
            "CREATE{} {what}{} {name}{cluster}",
            form.flag("or_replace", "OR REPLACE"),
            form.flag("if_not_exists", "IF NOT EXISTS"),
        )
    };
    let name = || form.required("name", "Name").map(quote_identifier);
    match (kind, mode) {
        ("dictionary", Create) => {
            let lifetime = match (form.text("lifetime_min"), form.text("lifetime_max")) {
                (Some(min), Some(max)) => format!("\nLIFETIME(MIN {min} MAX {max})"),
                (Some(only), None) | (None, Some(only)) => format!("\nLIFETIME({only})"),
                (None, None) => String::new(),
            };
            // A dictionary without memory of its own has nothing to reload.
            let layout = form.text("layout").unwrap_or("FLAT");
            let lifetime = if layout.ends_with("DIRECT") {
                String::new()
            } else {
                lifetime
            };
            let range = match (form.text("range_min"), form.text("range_max")) {
                (Some(min), Some(max)) => format!(
                    "\nRANGE(MIN {} MAX {})",
                    quote_identifier(min),
                    quote_identifier(max)
                ),
                _ => String::new(),
            };
            let dictionary_settings = match form.pairs("settings") {
                [] => String::new(),
                pairs => format!("\nSETTINGS({})", settings(pairs)),
            };
            one(format!(
                "{}\n(\n    {}\n)\nPRIMARY KEY {}\nSOURCE({}({}))\nLAYOUT({layout}({})){lifetime}{range}{dictionary_settings}{}",
                create(form.new_relation()?),
                form.required("columns", "Attributes")?
                    .replace('\n', "\n    "),
                form.required("primary_key", "Primary key")?,
                form.text("source").unwrap_or("CLICKHOUSE"),
                parameters(form.pairs("source_parameters")),
                parameters(form.pairs("layout_parameters")),
                form.comment_clause(),
            ))
        }
        ("dictionary" | "function" | "workload" | "resource", Edit) => definition_statements(form),
        ("handler", Edit) => {
            let Some(mut statements) = definition_statements(form)? else {
                return Ok(None);
            };
            if !statements.is_empty() {
                statements.insert(
                    0,
                    format!(
                        "DROP HANDLER {}{cluster}",
                        quote_identifier(&form.object_name()?)
                    ),
                );
            }
            Ok(Some(statements))
        }
        ("dictionary", Drop) => one(format!(
            "DROP DICTIONARY {}{cluster}{}",
            form.relation()?,
            form.flag("sync", "SYNC")
        )),
        ("dictionary_command", Edit) => one(format!(
            "SYSTEM {} DICTIONARY {}",
            form.text("command")
                .unwrap_or("Reload")
                .to_ascii_uppercase(),
            form.relation()?
        )),
        ("dictionary_rename", Edit) => one(format!(
            "RENAME DICTIONARY {} TO {}{cluster}",
            form.relation()?,
            form.in_database(form.required("name", "Name")?)
        )),
        ("function", Create) => one(format!(
            "{} AS ({}) -> {}",
            create(name()?),
            form.text("arguments").unwrap_or_default(),
            form.required("expression", "Expression")?
        )),
        ("named_collection", Create) => {
            let fixed = form.list("fixed");
            let values: Vec<String> = form
                .pairs("values")
                .iter()
                .map(|(key, value)| {
                    let fixed = if fixed.contains(&key.as_str()) {
                        " NOT OVERRIDABLE"
                    } else {
                        ""
                    };
                    format!(
                        "{} = {}{fixed}",
                        quote_identifier(key),
                        setting_value(value)
                    )
                })
                .collect();
            if values.is_empty() {
                return Err(missing("At least one value"));
            }
            one(format!(
                "{} AS\n    {}",
                create(name()?),
                values.join(",\n    ")
            ))
        }
        ("named_collection", Edit) => {
            let collection = quote_identifier(&form.object_name()?);
            let mut statements = Vec::new();
            let values: Vec<String> = form
                .pairs("values")
                .iter()
                .map(|(key, value)| format!("{} = {}", quote_identifier(key), setting_value(value)))
                .collect();
            if !values.is_empty() {
                statements.push(format!(
                    "ALTER NAMED COLLECTION {collection}{cluster} SET {}",
                    values.join(", ")
                ));
            }
            if let Some(deleted) = form.text("deleted") {
                let keys: Vec<&str> = deleted.split(',').map(str::trim).collect();
                statements.push(format!(
                    "ALTER NAMED COLLECTION {collection}{cluster} DELETE {}",
                    identifiers(&keys)
                ));
            }
            Ok(Some(statements))
        }
        ("workload", Create) => {
            let parent = form
                .text("parent")
                .map(|parent| format!(" IN {}", quote_identifier(parent)))
                .unwrap_or_default();
            let settings = match form.list("settings") {
                entries if entries.is_empty() => String::new(),
                entries => format!("\nSETTINGS\n{}", lines(&entries)),
            };
            one(format!("{}{parent}{settings}", create(name()?)))
        }
        ("resource", Create) => {
            let operations = form.list("operations");
            if operations.is_empty() {
                return Err(missing("At least one operation"));
            }
            one(format!("{} ({})", create(name()?), operations.join(", ")))
        }
        ("handler", Create) => {
            let match_type = match form.text("match") {
                Some(kind @ ("PREFIX" | "REGEXP")) => format!("{kind} "),
                _ => String::new(),
            };
            let methods = form
                .text("methods")
                .map(|methods| format!("\nMETHODS ({methods})"))
                .unwrap_or_default();
            one(format!(
                "{}\nURL {match_type}{}{methods}\nAS {}",
                create(name()?),
                quote_string(form.required("url", "URL")?),
                form.required("query", "Query")?
            ))
        }
        ("function" | "named_collection" | "workload" | "resource" | "handler", Drop) => {
            one(format!(
                "DROP {what} {}{cluster}",
                quote_identifier(&form.object_name()?)
            ))
        }
        _ => Ok(None),
    }
}
