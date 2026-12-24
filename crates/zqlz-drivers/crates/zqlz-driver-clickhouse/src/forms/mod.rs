//! The forms that create, change, drop and maintain ClickHouse objects.
//!
//! A form belongs to a kind and a mode. The kinds of the objects panel use their own name, and
//! other operations on them, such as optimizing a table, are kinds that only have a form.

mod access;
mod fields;
mod objects;
mod parts;
mod server;
mod tables;
#[cfg(test)]
mod tests;
mod views;

use zqlz_core::{
    ObjectFormDdlRequest, ObjectFormField, ObjectFormMode, ObjectFormSpec, ObjectFormSpecRequest,
    ObjectsPanelObjectRef, Result, Value, ZqlzError,
};

use crate::ClickHouseConnection;
use crate::sql::qualified_name;
use fields::{FieldValue, cluster_field, form, missing, section, shown_values, sql, text};
pub(crate) use fields::Submission;
pub(crate) use tables::TABLE_ENGINES;

/// What a form is opened for.
struct Context<'a> {
    connection: &'a ClickHouseConnection,
    kind: &'a str,
    mode: ObjectFormMode,
    object: Option<&'a ObjectsPanelObjectRef>,
    cluster: Option<&'a str>,
}

impl Context<'_> {
    fn name(&self) -> String {
        self.object
            .map(|object| object.name.clone())
            .unwrap_or_default()
    }

    fn database(&self) -> String {
        self.object
            .and_then(|object| object.schema.clone())
            .unwrap_or_else(|| self.connection.database().to_string())
    }

    /// The table that a column, index or part belongs to.
    fn table_name(&self) -> String {
        self.object
            .and_then(|object| object.signature.clone())
            .unwrap_or_default()
    }

    fn object_field(&self) -> ObjectFormField {
        let name = match self.object.and_then(|object| object.schema.as_deref()) {
            Some(database) => format!("{database}.{}", self.name()),
            None => self.name(),
        };
        text("object", "Object").value(name).read_only()
    }

    /// The first row of a query as text.
    async fn row(&self, sql: &str, params: &[&str]) -> Result<Vec<String>> {
        let params: Vec<Value> = params
            .iter()
            .map(|param| Value::String((*param).to_string()))
            .collect();
        let result = self.connection.read_catalog(sql, &params).await?;
        let row = result.rows.first().ok_or_else(|| {
            ZqlzError::NotFound(format!("{} is not there any more", self.name()))
        })?;
        Ok(row.values.iter().map(crate::panel::cell_text).collect())
    }

    async fn lookup(&self, sql: &str, params: &[&str]) -> Result<String> {
        Ok(self
            .row(sql, params)
            .await?
            .into_iter()
            .next()
            .unwrap_or_default())
    }

    /// The statement that made the object, starting with `replacement` so that it can be run
    /// again.
    async fn definition(&self, what: &str, replacement: &str) -> Result<String> {
        let name = qualified_name(&self.database(), &self.name());
        let created = self
            .lookup(&format!("SHOW CREATE {what} {name}"), &[])
            .await?;
        let kind = replacement.rsplit(' ').next().unwrap_or(what);
        let definition = created.replacen(&format!("CREATE {kind}"), replacement, 1);
        Ok(if kind == "VIEW" {
            without_column_list(&definition)
        } else {
            definition
        })
    }

    /// The commands this server knows about, as far as its privileges name them.
    async fn system_commands(&self, known: &[&str]) -> Vec<String> {
        let mut commands: Vec<String> = known.iter().map(|command| command.to_string()).collect();
        let caches = self
            .connection
            .read_catalog(
                "SELECT toString(privilege) FROM system.privileges \
                 WHERE toString(privilege) LIKE 'SYSTEM DROP % CACHE' AND level = 'GLOBAL'",
                &[],
            )
            .await;
        match caches {
            Ok(result) => {
                for row in &result.rows {
                    let Some(command) = row
                        .get(0)
                        .and_then(Value::as_str)
                        .and_then(|privilege| privilege.strip_prefix("SYSTEM "))
                    else {
                        continue;
                    };
                    if !known.contains(&command) {
                        commands.push(command.to_string());
                    }
                }
            }
            Err(error) => {
                tracing::debug!(%error, "could not read which ClickHouse caches there are");
            }
        }
        commands
    }
}

/// The server lists the columns of a view before its query, where they would have to match an
/// edited one.
fn without_column_list(definition: &str) -> String {
    let Some(open) = definition.find('(') else {
        return definition.to_string();
    };
    let query = definition
        .find("\nAS ")
        .or_else(|| definition.find(" AS "))
        .unwrap_or(definition.len());
    if open > query {
        return definition.to_string();
    }
    let mut depth = 0_i32;
    let mut quote = None;
    for (index, character) in definition[open..].char_indices() {
        match (quote, character) {
            (Some(current), _) if current == character => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '`') => quote = Some(character),
            (None, '(') => depth += 1,
            (None, ')') => depth -= 1,
            _ => {}
        }
        if depth == 0 {
            return format!(
                "{}{}",
                definition[..open].trim_end(),
                &definition[open + index + 1..]
            );
        }
    }
    definition.to_string()
}

fn definition_form(
    context: &Context<'_>,
    title: impl Into<String>,
    definition: String,
) -> ObjectFormSpec {
    form(
        context.kind,
        context.mode,
        title,
        vec![section(
            "Definition",
            vec![sql("definition", "Statement").value(definition).required()],
        )],
    )
}

fn definition_statements(form: &Submission) -> Result<Option<Vec<String>>> {
    let definition = form.required("definition", "Statement")?;
    Ok(Some(if form.is_changed("definition") {
        vec![definition.to_string()]
    } else {
        Vec::new()
    }))
}

fn drop_form(context: &Context<'_>, title: &str, options: Vec<ObjectFormField>) -> ObjectFormSpec {
    let mut fields = vec![context.object_field()];
    if !context.table_name().is_empty() {
        fields.push(
            text("table", "Of")
                .value(context.table_name())
                .read_only(),
        );
    }
    fields.extend(options);
    fields.push(cluster_field(context.cluster));
    fields.push(fields::checkbox("confirm", "Confirm").required());
    form(
        context.kind,
        context.mode,
        title,
        vec![section("Confirm", fields)],
    )
}

pub(crate) async fn spec(
    connection: &ClickHouseConnection,
    request: &ObjectFormSpecRequest,
) -> Result<Option<ObjectFormSpec>> {
    let context = Context {
        connection,
        kind: &request.kind_id,
        mode: request.mode,
        object: request.object_ref.as_ref(),
        cluster: connection.cluster.as_deref(),
    };
    if request.mode != ObjectFormMode::Create && request.object_ref.is_none() {
        return Err(missing("An object"));
    }
    for spec in [
        tables::spec(&context).await?,
        parts::spec(&context).await?,
        views::spec(&context).await?,
        access::spec(&context).await?,
        objects::spec(&context).await?,
        server::spec(&context).await?,
    ] {
        if spec.is_some() {
            return Ok(spec);
        }
    }
    Ok(None)
}

pub(crate) async fn ddl(
    connection: &ClickHouseConnection,
    request: &ObjectFormDdlRequest,
) -> Result<Vec<String>> {
    // Only what differs from the form as it was shown is changed.
    let before = if request.mode == ObjectFormMode::Edit {
        let spec_request = ObjectFormSpecRequest {
            kind_id: request.kind_id.clone(),
            mode: request.mode,
            object_ref: request.object_ref.clone(),
        };
        spec(connection, &spec_request)
            .await?
            .map(|spec| shown_values(&spec))
            .unwrap_or_default()
    } else {
        Default::default()
    };
    statements(
        &request.kind_id,
        request.mode,
        &Submission {
            values: request.values.clone(),
            before,
            object: request.object_ref.clone(),
            default_database: connection.database().to_string(),
        },
    )
}

/// The statements for a filled in form.
pub(crate) fn statements(
    kind: &str,
    mode: ObjectFormMode,
    form: &Submission,
) -> Result<Vec<String>> {
    if mode == ObjectFormMode::Drop && !form.is_confirmed() {
        return Err(ZqlzError::Query("Drop confirmation is required".to_string()));
    }
    let statements = [
        tables::statements,
        parts::statements,
        views::statements,
        access::statements,
        objects::statements,
        server::statements,
    ]
    .into_iter()
    .find_map(|statements| statements(kind, mode, form).transpose())
    .ok_or_else(|| {
        ZqlzError::NotSupported(format!("There is no ClickHouse form to {mode:?} a {kind}"))
    })??;
    if statements.is_empty() {
        return Err(ZqlzError::Query("Nothing was changed".to_string()));
    }
    Ok(statements)
}

impl Submission {
    fn is_confirmed(&self) -> bool {
        self.is_checked("confirm")
    }
}
