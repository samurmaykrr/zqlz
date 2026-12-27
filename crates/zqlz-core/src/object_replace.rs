//! Replacing an existing database object from its full `CREATE` DDL.
//!
//! Drivers only declare data ([`ObjectReplaceCapabilities`]); [`plan_object_replace`] turns an
//! object's DDL into the statements that replace it in place, the same way for every driver.

use std::sync::Arc;

use crate::{
    Connection, DatabaseObject, DropTriggerOptions, DropViewOptions, ObjectType, Result,
    SqlObjectName, ZqlzError,
};

/// How a driver replaces an existing object of one kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplaceForm {
    /// `CREATE OR REPLACE ...`
    OrReplace,
    /// `CREATE OR ALTER ...` (SQL Server)
    OrAlter,
    /// `DROP ... IF EXISTS` followed by the original `CREATE`.
    DropFirst,
    Unsupported,
}

/// What a connection supports when replacing existing objects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectReplaceCapabilities {
    /// DDL can run inside a transaction and roll back, so a drop-then-create is atomic.
    pub transactional_ddl: bool,
    /// `DROP TRIGGER` names the trigger's table (`DROP TRIGGER t ON s.tbl`) and the trigger
    /// itself is never schema-qualified.
    pub drop_trigger_needs_table: bool,
    /// `DROP INDEX` names the index's table (`DROP INDEX i ON s.tbl`).
    pub drop_index_needs_table: bool,
    forms: Vec<(ObjectType, ReplaceForm)>,
}

impl Default for ObjectReplaceCapabilities {
    fn default() -> Self {
        Self::new(false)
    }
}

impl ObjectReplaceCapabilities {
    pub fn new(transactional_ddl: bool) -> Self {
        Self {
            transactional_ddl,
            drop_trigger_needs_table: false,
            drop_index_needs_table: false,
            forms: Vec::new(),
        }
    }

    pub fn with(mut self, object_types: &[ObjectType], form: ReplaceForm) -> Self {
        for object_type in object_types {
            self.forms
                .retain(|(existing_type, _)| existing_type != object_type);
            self.forms.push((*object_type, form));
        }
        self
    }

    pub fn with_drop_trigger_needing_table(mut self) -> Self {
        self.drop_trigger_needs_table = true;
        self
    }

    pub fn with_drop_index_needing_table(mut self) -> Self {
        self.drop_index_needs_table = true;
        self
    }

    pub fn form(&self, object_type: ObjectType) -> ReplaceForm {
        self.forms
            .iter()
            .find(|(existing_type, _)| *existing_type == object_type)
            .map(|(_, form)| *form)
            .unwrap_or(ReplaceForm::Unsupported)
    }
}

/// Statements that replace an existing object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectReplacePlan {
    /// One statement that replaces the object in place.
    Single(String),
    DropThenCreate {
        drop: String,
        create: String,
    },
}

/// Plan the statements that replace `object` with `ddl`, a full `CREATE` statement.
///
/// For triggers, and indexes on drivers that drop them by table, `object.signature` carries the
/// table, matching what `generate_ddl` expects.
pub fn plan_object_replace(
    connection: &dyn Connection,
    object: &DatabaseObject,
    ddl: &str,
) -> Result<ObjectReplacePlan> {
    let capabilities = connection.object_replace_capabilities();
    let ddl = ddl.trim();
    let create = CreateHead::parse(ddl).ok_or_else(|| {
        ZqlzError::Query(format!(
            "Expected a CREATE statement for {} '{}'",
            object_type_label(object.object_type),
            object.name
        ))
    })?;

    // A view editor can hold a materialized view (`CREATE MATERIALIZED VIEW`), which has no
    // `OR REPLACE` form and is dropped with its own statement.
    let materialized_object;
    let object =
        if object.object_type == ObjectType::View && create.next_word_is(ddl, "MATERIALIZED") {
            materialized_object = DatabaseObject {
                object_type: ObjectType::MaterializedView,
                ..object.clone()
            };
            &materialized_object
        } else {
            object
        };

    let mut form = capabilities.form(object.object_type);
    // `CREATE OR REPLACE CONSTRAINT TRIGGER` is not valid SQL anywhere.
    if form == ReplaceForm::OrReplace && create.next_word_is(ddl, "CONSTRAINT") {
        form = ReplaceForm::DropFirst;
    }

    match form {
        ReplaceForm::OrReplace => Ok(ObjectReplacePlan::Single(
            create.with_modifier(ddl, "OR REPLACE"),
        )),
        ReplaceForm::OrAlter => Ok(ObjectReplacePlan::Single(
            create.with_modifier(ddl, "OR ALTER"),
        )),
        ReplaceForm::DropFirst => Ok(ObjectReplacePlan::DropThenCreate {
            drop: drop_object_sql(
                connection,
                &capabilities,
                object,
                create.next_word_is(ddl, "DOMAIN"),
            )?,
            create: create.without_modifier(ddl),
        }),
        ReplaceForm::Unsupported => Err(ZqlzError::NotSupported(format!(
            "Saving an existing {} is not supported by the '{}' driver",
            object_type_label(object.object_type).to_ascii_lowercase(),
            connection.driver_name()
        ))),
    }
}

/// Rewrite `ddl` into the single statement that replaces the object in place, when the driver has
/// one. Returns the DDL unchanged otherwise, so callers can show it as-is.
pub fn replayable_object_ddl(
    connection: &dyn Connection,
    object: &DatabaseObject,
    ddl: &str,
) -> String {
    match plan_object_replace(connection, object, ddl) {
        Ok(ObjectReplacePlan::Single(statement)) => statement,
        _ => ddl.to_string(),
    }
}

/// Drop any `OR REPLACE` / `OR ALTER` after the leading `CREATE`, so the statement creates a new
/// object and fails instead of overwriting one that already exists (duplicate, rename).
pub fn strip_create_modifier(ddl: &str) -> String {
    match CreateHead::parse(ddl) {
        Some(head) => head.without_modifier(ddl),
        None => ddl.to_string(),
    }
}

/// Why replacing an object failed. The object is never left dropped unless the error is
/// [`ObjectApplyError::RestoreFailed`].
#[derive(Debug, thiserror::Error)]
pub enum ObjectApplyError {
    #[error("{0}")]
    Plan(String),
    #[error("{0}")]
    Execute(String),
    #[error("{save_error}. The original {kind} was restored.")]
    Restored { kind: String, save_error: String },
    #[error("{save_error}. Restoring the original {kind} also failed: {restore_error}")]
    RestoreFailed {
        kind: String,
        save_error: String,
        restore_error: String,
        /// The definition that was dropped, so callers can keep it recoverable.
        original_definition: String,
    },
}

/// Replace `object` with `definition`, its full `CREATE` DDL; creates it when it doesn't exist.
///
/// Every save, restore and designer path goes through here so an object is never left dropped:
/// drop-then-create runs in a transaction when the driver has transactional DDL, and otherwise the
/// current definition is backed up first and restored if the create fails. The indexes of a
/// materialized view go with it when it is dropped, so they are created again on the new one.
pub async fn apply_object_definition(
    connection: &Arc<dyn Connection>,
    object: &DatabaseObject,
    definition: &str,
) -> std::result::Result<(), ObjectApplyError> {
    let execute = async |sql: &str| {
        connection
            .execute(sql, &[])
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    };

    let plan = plan_object_replace(connection.as_ref(), object, definition)
        .map_err(|error| ObjectApplyError::Plan(error.to_string()))?;
    let (drop_statement, create_statement) = match plan {
        ObjectReplacePlan::Single(statement) => {
            return execute(&statement).await.map_err(ObjectApplyError::Execute);
        }
        ObjectReplacePlan::DropThenCreate { drop, create } => (drop, create),
    };
    let kind = object_type_label(object.object_type).to_ascii_lowercase();

    if connection.object_replace_capabilities().transactional_ddl {
        let mut statements = vec![drop_statement, create_statement];
        statements.extend(
            view_index_definitions(connection, object)
                .await
                .map_err(|error| ObjectApplyError::Execute(error.to_string()))?,
        );
        let transaction = connection
            .begin_transaction()
            .await
            .map_err(|error| ObjectApplyError::Execute(error.to_string()))?;
        let mut result = Ok(());
        for statement in &statements {
            if let Err(error) = transaction.execute(statement, &[]).await {
                result = Err(error);
                break;
            }
        }
        return match result {
            Ok(()) => transaction
                .commit()
                .await
                .map_err(|error| ObjectApplyError::Execute(error.to_string())),
            Err(save_error) => match transaction.rollback().await {
                Ok(()) => Err(ObjectApplyError::Execute(save_error.to_string())),
                Err(rollback_error) => Err(ObjectApplyError::Execute(format!(
                    "{save_error}. Rolling back also failed: {rollback_error}"
                ))),
            },
        };
    }

    // Without transactional DDL, never drop what can't be put back. When the current definition
    // can't be read (usually because the object doesn't exist), only run the create: it either
    // creates the object or fails without touching the existing one.
    let original_definition = match connection.as_schema_introspection() {
        Some(introspection) => introspection.generate_ddl(object).await.ok(),
        None => None,
    };
    let Some(original_definition) = original_definition else {
        return execute(&create_statement)
            .await
            .map_err(ObjectApplyError::Execute);
    };

    execute(&drop_statement)
        .await
        .map_err(ObjectApplyError::Execute)?;
    let Err(save_error) = execute(&create_statement).await else {
        return Ok(());
    };
    match execute(original_definition.trim()).await {
        Ok(()) => Err(ObjectApplyError::Restored { kind, save_error }),
        Err(restore_error) => Err(ObjectApplyError::RestoreFailed {
            kind,
            save_error,
            restore_error,
            original_definition,
        }),
    }
}

/// `CREATE INDEX` statements of a materialized view; empty for any other object. A view editor can
/// hold a materialized view, so both view types are asked.
async fn view_index_definitions(
    connection: &Arc<dyn Connection>,
    object: &DatabaseObject,
) -> Result<Vec<String>> {
    if !matches!(
        object.object_type,
        ObjectType::View | ObjectType::MaterializedView
    ) {
        return Ok(Vec::new());
    }
    let Some(introspection) = connection.as_schema_introspection() else {
        return Ok(Vec::new());
    };
    let mut definitions = Vec::new();
    for index in introspection
        .get_indexes(object.schema.as_deref(), &object.name)
        .await?
    {
        let index_object = DatabaseObject {
            object_type: ObjectType::Index,
            schema: object.schema.clone(),
            name: index.name,
            signature: Some(object.name.clone()),
        };
        definitions.push(introspection.generate_ddl(&index_object).await?);
    }
    Ok(definitions)
}

/// Run `statements` as one unit when the connection has transactional DDL and every statement can
/// run inside a transaction block; otherwise one at a time, stopping at the first failure.
pub async fn execute_statements_atomically(
    connection: &Arc<dyn Connection>,
    statements: &[String],
) -> Result<()> {
    let atomic = statements.len() > 1
        && connection.object_replace_capabilities().transactional_ddl
        && !statements
            .iter()
            .any(|statement| crate::statement_cannot_run_in_transaction(statement));

    if !atomic {
        for (applied, statement) in statements.iter().enumerate() {
            if let Err(error) = connection.execute(statement, &[]).await {
                return Err(match applied {
                    0 => error,
                    applied => ZqlzError::Query(format!(
                        "{error} (the {applied} statement(s) before it were already applied)"
                    )),
                });
            }
        }
        return Ok(());
    }

    let transaction = connection.begin_transaction().await?;
    for statement in statements {
        if let Err(error) = transaction.execute(statement, &[]).await {
            return match transaction.rollback().await {
                Ok(()) => Err(error),
                Err(rollback_error) => Err(ZqlzError::Query(format!(
                    "{error}. Rolling back also failed: {rollback_error}"
                ))),
            };
        }
    }
    transaction.commit().await
}

/// Whether the session is inside a transaction, on MySQL, which has no
/// `SAVEPOINT` probe that fails outside one. `None` when it cannot be told.
///
/// MariaDB answers `@@in_transaction`. MySQL does not have it; its
/// performance_schema records the session's transaction as `ACTIVE`, which is
/// only trustworthy while performance_schema is on and this session's
/// transactions are instrumented. Otherwise the table is empty, not an error,
/// so the probe also checks the three consumers, the `transaction` instrument and
/// the thread, and falls back to [`mysql_savepoint_probe`] when any is off.
pub async fn mysql_in_transaction(connection: &dyn Connection) -> Option<bool> {
    const MARIADB_PROBE: &str = "SELECT @@in_transaction";
    const MYSQL_PROBE: &str = "SELECT @@performance_schema, \
        (SELECT COUNT(*) FROM performance_schema.setup_consumers WHERE ENABLED = 'YES' \
            AND NAME IN ('events_transactions_current', 'global_instrumentation', \
                'thread_instrumentation')), \
        (SELECT COUNT(*) FROM performance_schema.setup_instruments \
            WHERE NAME = 'transaction' AND ENABLED = 'YES'), \
        (SELECT COUNT(*) FROM performance_schema.threads \
            WHERE THREAD_ID = PS_CURRENT_THREAD_ID() AND INSTRUMENTED = 'YES'), \
        (SELECT COUNT(*) FROM performance_schema.events_transactions_current \
            WHERE THREAD_ID = PS_CURRENT_THREAD_ID() AND STATE = 'ACTIVE')";
    let text = |result: &crate::QueryResult, column: usize| {
        result
            .rows
            .first()
            .and_then(|row| row.values.get(column))
            .map(|value| value.to_string().trim().to_string())
    };
    if let Ok(result) = connection.query(MARIADB_PROBE, &[]).await {
        return text(&result, 0).map(|value| value != "0");
    }
    if let Ok(result) = connection.query(MYSQL_PROBE, &[]).await
        && matches!(text(&result, 0).as_deref(), Some("1" | "true"))
        && text(&result, 1).as_deref() == Some("3")
        && text(&result, 2).as_deref() == Some("1")
        && text(&result, 3).as_deref() == Some("1")
    {
        return text(&result, 4).map(|active| active != "0");
    }
    mysql_savepoint_probe(connection).await
}

/// Outside a transaction MySQL forgets a savepoint at once, so releasing it
/// fails with 1305. With `autocommit` off it is kept even before any work, so
/// that case stays unknown.
async fn mysql_savepoint_probe(connection: &dyn Connection) -> Option<bool> {
    let autocommit = connection.query("SELECT @@autocommit", &[]).await.ok()?;
    let autocommit = autocommit.rows.first()?.values.first()?.to_string();
    if !matches!(autocommit.trim(), "1" | "true") {
        return None;
    }
    connection
        .execute("SAVEPOINT zqlz_transaction_probe", &[])
        .await
        .ok()?;
    match connection
        .execute("RELEASE SAVEPOINT zqlz_transaction_probe", &[])
        .await
    {
        Ok(_) => Some(true),
        Err(error) if error.to_string().contains("1305") => Some(false),
        Err(_) => None,
    }
}

fn drop_object_sql(
    connection: &dyn Connection,
    capabilities: &ObjectReplaceCapabilities,
    object: &DatabaseObject,
    is_domain: bool,
) -> Result<String> {
    let qualified_name = match object.schema.as_deref().filter(|schema| !schema.is_empty()) {
        Some(schema) => SqlObjectName::with_namespace(schema, &object.name),
        None => SqlObjectName::new(&object.name),
    };

    let owning_table = || {
        object
            .signature
            .as_deref()
            .filter(|table| !table.is_empty())
            .map(|table| SqlObjectName {
                namespace: qualified_name.namespace.clone(),
                name: table.to_string(),
            })
            .ok_or_else(|| {
                ZqlzError::NotSupported(format!(
                    "Replacing {} '{}' needs its table",
                    object_type_label(object.object_type).to_ascii_lowercase(),
                    object.name
                ))
            })
    };
    let render_name = |name: &SqlObjectName| match &name.namespace {
        Some(namespace) => format!(
            "{}.{}",
            connection.quote_identifier(namespace),
            connection.quote_identifier(&name.name)
        ),
        None => connection.quote_identifier(&name.name),
    };

    match object.object_type {
        ObjectType::View => connection.drop_view_sql(
            &qualified_name,
            DropViewOptions {
                if_exists: true,
                cascade: false,
            },
        ),
        // MySQL has no `DROP INDEX IF EXISTS`; the backup read just before proves it exists.
        ObjectType::Index if capabilities.drop_index_needs_table => Ok(format!(
            "DROP INDEX {} ON {}",
            connection.quote_identifier(&object.name),
            render_name(&owning_table()?)
        )),
        ObjectType::Trigger if capabilities.drop_trigger_needs_table => {
            let table_name = owning_table()?;
            connection.drop_trigger_sql(
                &SqlObjectName::new(&object.name),
                Some(&table_name),
                DropTriggerOptions {
                    if_exists: true,
                    cascade: false,
                },
            )
        }
        ObjectType::Trigger => connection.drop_trigger_sql(
            &qualified_name,
            None,
            DropTriggerOptions {
                if_exists: true,
                cascade: false,
            },
        ),
        object_type => {
            let keyword = match object_type {
                ObjectType::MaterializedView => "MATERIALIZED VIEW",
                ObjectType::Function => "FUNCTION",
                ObjectType::Procedure => "PROCEDURE",
                ObjectType::Event => "EVENT",
                ObjectType::Index => "INDEX",
                // PostgreSQL lists domains with types but drops them with their own statement.
                ObjectType::Type if is_domain => "DOMAIN",
                ObjectType::Type => "TYPE",
                other => {
                    return Err(ZqlzError::NotSupported(format!(
                        "Replacing a {} by drop and create is not supported",
                        object_type_label(other).to_ascii_lowercase()
                    )));
                }
            };
            Ok(format!(
                "DROP {keyword} IF EXISTS {}",
                render_name(&qualified_name)
            ))
        }
    }
}

pub fn object_type_label(object_type: ObjectType) -> &'static str {
    match object_type {
        ObjectType::Function => "Function",
        ObjectType::Procedure => "Procedure",
        ObjectType::Trigger => "Trigger",
        ObjectType::Event => "Event",
        ObjectType::View => "View",
        ObjectType::Table => "Table",
        ObjectType::Database => "Database",
        ObjectType::Schema => "Schema",
        ObjectType::MaterializedView => "Materialized view",
        ObjectType::Index => "Index",
        ObjectType::Constraint => "Constraint",
        ObjectType::Sequence => "Sequence",
        ObjectType::Type => "Type",
    }
}

/// Byte offsets around the leading `CREATE` keyword and any `OR REPLACE` / `OR ALTER` after it.
struct CreateHead {
    /// End of the `CREATE` keyword.
    create_end: usize,
    /// Start of the first word after `CREATE` and any existing modifier.
    rest_start: usize,
}

impl CreateHead {
    fn parse(ddl: &str) -> Option<Self> {
        let create_start = skip_trivia(ddl, 0);
        let create_end = word_end(ddl, create_start);
        if !ddl[create_start..create_end].eq_ignore_ascii_case("CREATE") {
            return None;
        }

        let mut rest_start = skip_trivia(ddl, create_end);
        let first_end = word_end(ddl, rest_start);
        if ddl[rest_start..first_end].eq_ignore_ascii_case("OR") {
            let second_start = skip_trivia(ddl, first_end);
            let second_end = word_end(ddl, second_start);
            let second = &ddl[second_start..second_end];
            if second.eq_ignore_ascii_case("REPLACE") || second.eq_ignore_ascii_case("ALTER") {
                rest_start = skip_trivia(ddl, second_end);
            }
        }

        Some(Self {
            create_end,
            rest_start,
        })
    }

    fn next_word_is(&self, ddl: &str, word: &str) -> bool {
        ddl[self.rest_start..word_end(ddl, self.rest_start)].eq_ignore_ascii_case(word)
    }

    fn with_modifier(&self, ddl: &str, modifier: &str) -> String {
        format!(
            "{} {modifier} {}",
            &ddl[..self.create_end],
            &ddl[self.rest_start..]
        )
    }

    fn without_modifier(&self, ddl: &str) -> String {
        format!("{} {}", &ddl[..self.create_end], &ddl[self.rest_start..])
    }
}

/// Skip whitespace and `--` / `/* */` comments starting at `position`.
fn skip_trivia(text: &str, mut position: usize) -> usize {
    loop {
        let rest = &text[position..];
        let trimmed = rest.trim_start();
        position += rest.len() - trimmed.len();
        if trimmed.starts_with("--") {
            position += trimmed.find('\n').unwrap_or(trimmed.len());
        } else if let Some(comment) = trimmed.strip_prefix("/*") {
            position += comment.find("*/").map_or(trimmed.len(), |end| end + 4);
        } else {
            return position;
        }
    }
}

fn word_end(text: &str, start: usize) -> usize {
    text[start..]
        .find(|character: char| !(character.is_alphanumeric() || character == '_'))
        .map_or(text.len(), |offset| start + offset)
}

#[cfg(test)]
mod tests {
    use super::CreateHead;

    fn rewrite(ddl: &str, modifier: &str) -> String {
        CreateHead::parse(ddl)
            .map(|head| head.with_modifier(ddl, modifier))
            .unwrap_or_default()
    }

    #[test]
    fn inserts_modifier_after_create() {
        assert_eq!(
            rewrite("CREATE FUNCTION f() RETURNS int", "OR REPLACE"),
            "CREATE OR REPLACE FUNCTION f() RETURNS int"
        );
        assert_eq!(
            rewrite(
                "CREATE ALGORITHM=UNDEFINED DEFINER=`u`@`%` VIEW `v` AS select 1",
                "OR REPLACE"
            ),
            "CREATE OR REPLACE ALGORITHM=UNDEFINED DEFINER=`u`@`%` VIEW `v` AS select 1"
        );
        assert_eq!(
            rewrite(
                "-- header\n/* note */\ncreate proc p as select 1",
                "OR ALTER"
            ),
            "-- header\n/* note */\ncreate OR ALTER proc p as select 1"
        );
    }

    #[test]
    fn keeps_a_single_modifier() {
        assert_eq!(
            rewrite("CREATE OR REPLACE VIEW v AS SELECT 1", "OR REPLACE"),
            "CREATE OR REPLACE VIEW v AS SELECT 1"
        );
        assert_eq!(
            rewrite("CREATE or alter VIEW v AS SELECT 1", "OR ALTER"),
            "CREATE OR ALTER VIEW v AS SELECT 1"
        );
        let ddl = "CREATE OR REPLACE VIEW v AS SELECT 1";
        let head = CreateHead::parse(ddl).map(|head| head.without_modifier(ddl));
        assert_eq!(head.as_deref(), Some("CREATE VIEW v AS SELECT 1"));
    }

    #[test]
    fn rejects_non_create_statements() {
        assert!(CreateHead::parse("ALTER VIEW v AS SELECT 1").is_none());
        assert!(CreateHead::parse("-- View definition not available").is_none());
        assert!(CreateHead::parse("CREATED").is_none());
    }

    #[test]
    fn detects_constraint_triggers() {
        let ddl = "CREATE CONSTRAINT TRIGGER t AFTER INSERT ON tbl";
        assert!(CreateHead::parse(ddl).is_some_and(|head| head.next_word_is(ddl, "CONSTRAINT")));
    }
}
