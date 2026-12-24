//! Views of every kind.

use zqlz_core::ObjectFormMode::{Create, Drop, Edit};
use zqlz_core::{ObjectFormMode, ObjectFormSpec, Result, ZqlzError};

use super::fields::*;
use super::{Context, drop_form};
use crate::sql::quote_string;

const REFRESH_COMMANDS: &[(&str, &str)] = &[
    ("Refresh now", "SYSTEM REFRESH VIEW"),
    ("Wait for the refresh", "SYSTEM WAIT VIEW"),
    ("Cancel the refresh", "SYSTEM CANCEL VIEW"),
    ("Stop refreshing", "SYSTEM STOP VIEW"),
    ("Start refreshing", "SYSTEM START VIEW"),
];

fn security_fields() -> Vec<zqlz_core::ObjectFormField> {
    vec![
        select(
            "sql_security",
            "SQL Security",
            &["", "DEFINER", "INVOKER", "NONE"],
        )
        .help_text("Whose privileges reading the view uses"),
        text("definer", "Definer").placeholder("CURRENT_USER"),
    ]
}

fn security(form: &Submission) -> String {
    let mut clause = String::new();
    if let Some(definer) = form.text("definer") {
        clause.push_str(&format!("\nDEFINER = {}", grantees(&[definer])));
    }
    if let Some(security) = form.text("sql_security") {
        clause.push_str(&format!("\nSQL SECURITY {security}"));
    }
    clause
}

/// Where the refresh schedule of a view starts and ends in its definition.
fn refresh_of(definition: &str) -> String {
    let Some(start) = definition.find(" REFRESH ") else {
        return String::new();
    };
    let clause = &definition[start + " REFRESH ".len()..];
    let end = [
        " TO ", " ENGINE", "\nENGINE", " DEFINER", "\n(", " (", " EMPTY", " AS ", "\nAS ", "\n",
    ]
    .iter()
    .filter_map(|word| clause.find(word))
    .min()
    .unwrap_or(clause.len());
    clause[..end].trim().to_string()
}

pub(super) async fn spec(context: &Context<'_>) -> Result<Option<ObjectFormSpec>> {
    let mode = context.mode;
    let database = || {
        text("database", "Database")
            .value(context.database())
            .required()
    };
    let cluster = || cluster_field(context.cluster);
    let query = || sql("query", "Query").placeholder("SELECT …").required();
    let spec = match (context.kind, mode) {
        ("view", Create) => {
            let mut options = security_fields();
            options.extend([
                checkbox("or_replace", "Replace an Existing View"),
                checkbox("if_not_exists", "If Not Exists"),
                cluster(),
            ]);
            form(
                "view",
                mode,
                "Create View",
                vec![
                    section(
                        "View",
                        vec![
                            database(),
                            text("name", "Name").required(),
                            query().help_text(
                                "{name:Type} in the query makes a parameterized view, read as view(name = value)",
                            ),
                            text("comment", "Comment"),
                        ],
                    ),
                    section("Options", options),
                ],
            )
        }
        ("materialized_view", Create) => {
            let mut options = security_fields();
            options.extend([
                checkbox("if_not_exists", "If Not Exists"),
                cluster(),
            ]);
            form(
                "materialized_view",
                mode,
                "Create Materialized View",
                vec![
                    section(
                        "Materialized View",
                        vec![
                            database(),
                            text("name", "Name").required(),
                            query(),
                            text("comment", "Comment"),
                        ],
                    ),
                    section(
                        "Where Rows Go",
                        vec![
                            text("target", "To Table")
                                .placeholder("daily_totals")
                                .help_text("Leave empty to have the view keep its own table"),
                            text("engine", "Own Engine")
                                .value("MergeTree")
                                .help_text("Not used with To Table"),
                            sql("order_by", "Own Order By"),
                            sql("partition_by", "Own Partition By"),
                            checkbox("populate", "Fill with Existing Rows")
                                .help_text("Rows inserted while it fills are missed"),
                        ],
                    ),
                    section(
                        "Refresh",
                        vec![
                            text("refresh", "Refresh")
                                .placeholder("EVERY 1 HOUR, or AFTER 10 MINUTE")
                                .help_text("Runs the query on a schedule instead of on every insert"),
                            text("randomize", "Randomize For").placeholder("5 MINUTE"),
                            text("depends_on", "Depends On")
                                .placeholder("other_view")
                                .help_text("Refreshes after these views have"),
                            pairs("refresh_settings", "Refresh Settings")
                                .placeholder("refresh_retries=3"),
                            checkbox("append", "Append Instead of Replacing"),
                            checkbox("empty", "Without a First Refresh Now"),
                        ],
                    ),
                    section("Options", options),
                ],
            )
        }
        ("window_view", Create) => form(
            "window_view",
            mode,
            "Create Window View",
            vec![section(
                "Window View",
                vec![
                    database(),
                    text("name", "Name").required(),
                    query().placeholder(
                        "SELECT count(), tumbleStart(w) FROM events GROUP BY tumble(time, INTERVAL '10' SECOND) AS w",
                    ),
                    text("target", "To Table"),
                    text("inner_engine", "Inner Engine").placeholder("AggregatingMergeTree ORDER BY w"),
                    text("engine", "Own Engine").placeholder("MergeTree ORDER BY tuple()"),
                    text("watermark", "Watermark").placeholder("ASCENDING"),
                    text("allowed_lateness", "Allowed Lateness").placeholder("INTERVAL '2' SECOND"),
                    checkbox("populate", "Fill with Existing Rows"),
                    checkbox("if_not_exists", "If Not Exists"),
                    cluster(),
                ],
            )],
        ),
        ("view", Edit) => {
            let definition = context.definition("TABLE", "CREATE OR REPLACE VIEW").await?;
            super::definition_form(context, "Edit View", definition)
        }
        ("materialized_view", Edit) => {
            let row = context
                .row(
                    "SELECT as_select, create_table_query, comment FROM system.tables WHERE database = ? AND name = ?",
                    &[&context.database(), &context.name()],
                )
                .await?;
            let value = |index: usize| row.get(index).cloned().unwrap_or_default();
            let refresh = refresh_of(&value(1));
            let mut fields = vec![
                text("name", "Name").value(context.name()).required(),
                query().value(value(0)),
                text("comment", "Comment").value(value(2)),
            ];
            if !refresh.is_empty() {
                fields.push(text("refresh", "Refresh").value(refresh));
            }
            fields.extend(security_fields());
            fields.push(cluster());
            form(
                "materialized_view",
                mode,
                "Edit Materialized View",
                vec![section("Materialized View", fields)],
            )
        }
        ("view" | "materialized_view", Drop) => {
            drop_form(context, "Drop View", vec![checkbox("sync", "Sync")])
        }
        ("view_rename", Edit) => form(
            context.kind,
            mode,
            "Rename View",
            vec![section(
                "View",
                vec![text("name", "Name").value(context.name()).required(), cluster()],
            )],
        ),
        ("view_refresh", Edit) => form(
            context.kind,
            mode,
            "Refresh View",
            vec![section(
                "Refresh",
                vec![
                    context.object_field(),
                    select(
                        "command",
                        "Command",
                        &REFRESH_COMMANDS
                            .iter()
                            .map(|(label, _)| *label)
                            .collect::<Vec<_>>(),
                    ),
                ],
            )],
        ),
        _ => return Ok(None),
    };
    Ok(Some(spec))
}

fn refresh_clause(form: &Submission) -> Result<String> {
    let schedule = form.sql("refresh");
    let depends_on = form.text("depends_on");
    if schedule.is_none() && depends_on.is_none() {
        return Ok(String::new());
    }
    let mut clause = String::from("\nREFRESH");
    if let Some(schedule) = schedule {
        clause.push_str(&format!(" {schedule}"));
    }
    if let Some(randomize) = form.sql("randomize") {
        clause.push_str(&format!(" RANDOMIZE FOR {randomize}"));
    }
    if let Some(views) = depends_on {
        let views: Vec<String> = views
            .split(',')
            .map(|view| form.any_table(view.trim()))
            .collect();
        clause.push_str(&format!(" DEPENDS ON {}", views.join(", ")));
    }
    if !form.pairs("refresh_settings").is_empty() {
        clause.push_str(&format!(
            " SETTINGS {}",
            settings(form.pairs("refresh_settings"))
        ));
    }
    clause.push_str(&form.flag("append", "APPEND"));
    Ok(clause)
}

pub(super) fn statements(
    kind: &str,
    mode: ObjectFormMode,
    form: &Submission,
) -> Result<Option<Vec<String>>> {
    let cluster = form.on_cluster();
    let one = |statement: String| Ok(Some(vec![statement]));
    match (kind, mode) {
        ("view", Create) => one(format!(
            "CREATE{} VIEW{} {}{cluster}{}\nAS {}{}",
            form.flag("or_replace", "OR REPLACE"),
            form.flag("if_not_exists", "IF NOT EXISTS"),
            form.new_relation()?,
            security(form),
            form.required("query", "Query")?,
            form.comment_clause(),
        )),
        ("materialized_view", Create) => {
            let destination = match form.text("target") {
                Some(target) => format!("\nTO {}", form.any_table(target)),
                None => {
                    let engine = form.text("engine").unwrap_or("MergeTree");
                    let order_by = match form.sql("order_by") {
                        Some(expression) => format!("\nORDER BY {expression}"),
                        None if engine.ends_with("MergeTree") => "\nORDER BY tuple()".to_string(),
                        None => String::new(),
                    };
                    format!(
                        "\nENGINE = {engine}{}{order_by}",
                        form.clause("PARTITION BY", "partition_by")
                    )
                }
            };
            one(format!(
                "CREATE MATERIALIZED VIEW{} {}{cluster}{}{destination}{}{}{}\nAS {}{}",
                form.flag("if_not_exists", "IF NOT EXISTS"),
                form.new_relation()?,
                refresh_clause(form)?,
                form.flag("populate", "POPULATE"),
                form.flag("empty", "EMPTY"),
                security(form),
                form.required("query", "Query")?,
                form.comment_clause(),
            ))
        }
        ("window_view", Create) => {
            let target = form
                .text("target")
                .map(|target| format!("\nTO {}", form.any_table(target)))
                .unwrap_or_default();
            one(format!(
                "CREATE WINDOW VIEW{} {}{cluster}{target}{}{}{}{}{}\nAS {}",
                form.flag("if_not_exists", "IF NOT EXISTS"),
                form.new_relation()?,
                form.clause("INNER ENGINE", "inner_engine"),
                form.clause("ENGINE", "engine"),
                form.clause("WATERMARK", "watermark"),
                form.clause("ALLOWED_LATENESS", "allowed_lateness"),
                form.flag("populate", "POPULATE"),
                form.required("query", "Query")?,
            ))
        }
        ("view", Edit) => super::definition_statements(form),
        ("materialized_view", Edit) => {
            let view = form.relation()?;
            let alter = |action: String| format!("ALTER TABLE {view}{cluster} {action}");
            let mut statements = Vec::new();
            if form.is_changed("query") {
                statements.push(alter(format!(
                    "MODIFY QUERY {}",
                    form.required("query", "Query")?
                )));
            }
            if form.is_changed("refresh") {
                statements.push(alter(format!(
                    "MODIFY REFRESH {}",
                    form.required("refresh", "Refresh")?
                )));
            }
            if form.text("sql_security").is_some() || form.text("definer").is_some() {
                statements.push(alter(format!(
                    "MODIFY{}",
                    security(form).replace('\n', " ")
                )));
            }
            if form.is_changed("comment") {
                statements.push(alter(format!(
                    "MODIFY COMMENT {}",
                    quote_string(form.text("comment").unwrap_or_default())
                )));
            }
            if form.is_changed("name") {
                statements.push(format!(
                    "RENAME TABLE {view} TO {}{cluster}",
                    form.new_relation()?
                ));
            }
            Ok(Some(statements))
        }
        ("view" | "materialized_view", Drop) => one(format!(
            "DROP VIEW {}{cluster}{}",
            form.relation()?,
            form.flag("sync", "SYNC")
        )),
        ("view_rename", Edit) => one(format!(
            "RENAME TABLE {} TO {}{cluster}",
            form.relation()?,
            form.in_database(form.required("name", "Name")?)
        )),
        ("view_refresh", Edit) => {
            let command = form.required("command", "Command")?;
            let (_, statement) = REFRESH_COMMANDS
                .iter()
                .find(|(label, _)| *label == command)
                .ok_or_else(|| ZqlzError::Query(format!("Unknown command: {command}")))?;
            one(format!("{statement} {}", form.relation()?))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_refresh_schedule_is_read_from_the_definition() {
        for (definition, refresh) in [
            (
                "CREATE MATERIALIZED VIEW d.v REFRESH EVERY 1 HOUR RANDOMIZE FOR 5 MINUTE TO d.t (`a` UInt8) AS SELECT 1",
                "EVERY 1 HOUR RANDOMIZE FOR 5 MINUTE",
            ),
            (
                "CREATE MATERIALIZED VIEW d.v REFRESH AFTER 10 MINUTE (`a` UInt8) ENGINE = MergeTree AS SELECT 1",
                "AFTER 10 MINUTE",
            ),
            ("CREATE MATERIALIZED VIEW d.v TO d.t AS SELECT 1", ""),
        ] {
            assert_eq!(refresh_of(definition), refresh);
        }
    }
}
