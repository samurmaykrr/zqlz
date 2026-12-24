use std::collections::BTreeMap;

use zqlz_core::ObjectFormMode::{self, Create, Drop, Edit};
use zqlz_core::{ObjectFormValue, ObjectsPanelObjectRef};

use super::{Submission, statements, without_column_list};

fn text(value: &str) -> ObjectFormValue {
    ObjectFormValue::String(value.to_string())
}

fn values(entries: &[(&str, ObjectFormValue)]) -> BTreeMap<String, ObjectFormValue> {
    entries
        .iter()
        .map(|(id, value)| ((*id).to_string(), value.clone()))
        .collect()
}

fn object(kind: &str, name: &str, signature: Option<&str>) -> ObjectsPanelObjectRef {
    ObjectsPanelObjectRef::new(kind, name)
        .with_schema_option(Some("shop".to_string()))
        .with_signature_option(signature.map(ToString::to_string))
}

fn run(
    kind: &str,
    mode: ObjectFormMode,
    object: Option<ObjectsPanelObjectRef>,
    entries: &[(&str, ObjectFormValue)],
) -> zqlz_core::Result<Vec<String>> {
    statements(
        kind,
        mode,
        &Submission {
            values: values(entries),
            before: BTreeMap::new(),
            object,
            default_database: "default".to_string(),
        },
    )
}

#[test]
fn a_table_is_created_with_its_engine_and_order() {
    let statements = run(
        "table",
        Create,
        None,
        &[
            ("database", text("analytics")),
            ("name", text("events")),
            ("columns", text("id UInt64")),
            ("engine", text("MergeTree")),
            ("order_by", text("id")),
        ],
    )
    .expect("a statement");
    assert_eq!(statements.len(), 1);
    assert!(statements[0].starts_with("CREATE TABLE `analytics`.`events`"));
    assert!(statements[0].contains("ENGINE = MergeTree"));
    assert!(statements[0].contains("ORDER BY id"));
}

#[test]
fn nothing_is_dropped_without_confirmation() {
    let table = || Some(object("table", "events", None));
    let error = run("table", Drop, table(), &[]).expect_err("not confirmed");
    assert!(error.to_string().contains("Drop confirmation"));
    let confirmed = [("confirm", ObjectFormValue::Bool(true))];
    let statements = run("table", Drop, table(), &confirmed).expect("a statement");
    assert_eq!(statements, ["DROP TABLE `shop`.`events`"]);
}

#[test]
fn users_are_created_with_quoted_secrets() {
    let statements = run(
        "user",
        Create,
        None,
        &[
            ("name", text("analyst")),
            ("auth_method", text("sha256_password")),
            ("password", text("it's")),
            ("host_kind", text("IP")),
            (
                "hosts",
                ObjectFormValue::StringList(vec!["10.0.0.0/8".to_string()]),
            ),
            ("roles", text("reader, writer")),
        ],
    )
    .expect("statements");
    assert_eq!(
        statements,
        [
            "CREATE USER `analyst`\nIDENTIFIED WITH sha256_password BY 'it\\'s'\nHOST IP '10.0.0.0/8'",
            "GRANT `reader`, `writer` TO `analyst`",
        ]
    );
}

#[test]
fn a_grant_is_revoked_from_who_has_it() {
    let statements = run(
        "grant",
        Drop,
        Some(object("grant", "SELECT(`id`) ON `shop`.*", Some("reader"))),
        &[("confirm", ObjectFormValue::Bool(true))],
    )
    .expect("a statement");
    assert_eq!(
        statements,
        ["REVOKE SELECT(`id`) ON `shop`.* FROM `reader`"]
    );
}

#[test]
fn a_dictionary_names_its_source_and_layout() {
    let statements = run(
        "dictionary",
        Create,
        None,
        &[
            ("database", text("shop")),
            ("name", text("customers")),
            ("columns", text("id UInt64,\nname String")),
            ("primary_key", text("id")),
            ("source", text("CLICKHOUSE")),
            (
                "source_parameters",
                ObjectFormValue::KeyValueList(vec![
                    ("TABLE".to_string(), "customers".to_string()),
                    ("PORT".to_string(), "9000".to_string()),
                ]),
            ),
            ("layout", text("HASHED")),
            ("lifetime_min", text("1")),
            ("lifetime_max", text("2")),
        ],
    )
    .expect("a statement");
    assert_eq!(
        statements,
        [
            "CREATE DICTIONARY `shop`.`customers`\n(\n    id UInt64,\n    name String\n)\nPRIMARY KEY id\n\
          SOURCE(CLICKHOUSE(TABLE 'customers' PORT 9000))\nLAYOUT(HASHED())\nLIFETIME(MIN 1 MAX 2)"
        ]
    );
}

#[test]
fn a_backup_lists_its_settings() {
    let statements = run(
        "database_backup",
        Edit,
        Some(object("database", "shop", None)),
        &[
            ("scope", text("DATABASE")),
            ("name", text("shop")),
            ("except", text("shop.logs")),
            ("destination", text("Disk('backups', '1.zip')")),
            ("base_backup", text("Disk('backups', '0.zip')")),
            ("structure_only", ObjectFormValue::Bool(true)),
            ("async", ObjectFormValue::Bool(true)),
        ],
    )
    .expect("a statement");
    assert_eq!(
        statements,
        [
            "BACKUP DATABASE `shop` EXCEPT TABLES `shop`.`logs`\nTO Disk('backups', '1.zip')\n\
          SETTINGS base_backup = Disk('backups', '0.zip'), structure_only = true ASYNC"
        ]
    );
}

#[test]
fn an_unchanged_definition_runs_nothing() {
    let definition = values(&[("definition", text("CREATE OR REPLACE FUNCTION f AS x -> x"))]);
    let error = statements(
        "function",
        Edit,
        &Submission {
            values: definition.clone(),
            before: definition,
            object: Some(object("function", "f", None)),
            default_database: "default".to_string(),
        },
    )
    .expect_err("nothing to do");
    assert!(error.to_string().contains("Nothing was changed"));
}

#[test]
fn an_edited_view_does_not_name_its_columns() {
    assert_eq!(
        without_column_list(
            "CREATE OR REPLACE VIEW shop.v\n(\n    `a(` Decimal(10, 2),\n    `b` String\n)\nAS SELECT (1)"
        ),
        "CREATE OR REPLACE VIEW shop.v\nAS SELECT (1)"
    );
    assert_eq!(
        without_column_list("CREATE VIEW v AS SELECT (1)"),
        "CREATE VIEW v AS SELECT (1)"
    );
}
