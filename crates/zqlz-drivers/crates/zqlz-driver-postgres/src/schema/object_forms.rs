//! Object-form helpers (enum/domain/procedure form specs, form value
//! decoding) shared by the `SchemaIntrospection` object-form methods.

use zqlz_core::{
    Connection, ObjectFormDdlRequest, ObjectFormField, ObjectFormFieldKind, ObjectFormMode,
    ObjectFormSection, ObjectFormSpec, ObjectFormValue, ObjectsPanelObjectRef, Result, TypeKind,
    ZqlzError,
};

use crate::PostgresConnection;

/// What a domain form is filled in with.
#[derive(Default)]
pub(crate) struct DomainFormValues {
    pub base_type: Option<String>,
    pub not_null: bool,
    pub default_value: Option<String>,
    pub check_expression: Option<String>,
    pub comment: Option<String>,
}

impl PostgresConnection {
    pub(crate) fn postgres_type_kind_id(type_kind: TypeKind) -> &'static str {
        match type_kind {
            TypeKind::Enum => "enum",
            TypeKind::Domain => "domain",
            TypeKind::Range => "range",
            TypeKind::Composite => "composite_type",
            TypeKind::Base => "type",
        }
    }

    pub(crate) fn postgres_type_kind_label(type_kind: TypeKind) -> &'static str {
        match type_kind {
            TypeKind::Enum => "Enum",
            TypeKind::Domain => "Domain",
            TypeKind::Range => "Range",
            TypeKind::Composite => "Composite Type",
            TypeKind::Base => "Type",
        }
    }

    pub(crate) fn postgres_type_object_ref(
        type_kind: TypeKind,
        name: String,
        schema: String,
    ) -> ObjectsPanelObjectRef {
        ObjectsPanelObjectRef::new(Self::postgres_type_kind_id(type_kind), name)
            .with_schema_option(Some(schema))
    }

    pub(crate) fn quote_literal(value: &str) -> String {
        format!("'{}'", value.replace('\'', "''"))
    }

    pub(crate) fn qualified_type_name(&self, schema: Option<&str>, name: &str) -> String {
        match schema.filter(|schema| !schema.trim().is_empty()) {
            Some(schema) => format!(
                "{}.{}",
                self.quote_identifier(schema),
                self.quote_identifier(name)
            ),
            None => self.quote_identifier(name),
        }
    }

    pub(crate) fn object_form_string<'a>(
        values: &'a std::collections::BTreeMap<String, ObjectFormValue>,
        id: &str,
    ) -> &'a str {
        values
            .get(id)
            .and_then(ObjectFormValue::as_string)
            .unwrap_or_default()
            .trim()
    }

    pub(crate) fn object_form_bool(
        values: &std::collections::BTreeMap<String, ObjectFormValue>,
        id: &str,
    ) -> bool {
        values
            .get(id)
            .and_then(ObjectFormValue::as_bool)
            .unwrap_or(false)
    }

    pub(crate) fn object_form_string_list(
        values: &std::collections::BTreeMap<String, ObjectFormValue>,
        id: &str,
    ) -> Vec<String> {
        values
            .get(id)
            .and_then(ObjectFormValue::as_string_list)
            .unwrap_or_default()
            .iter()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .collect()
    }

    pub(crate) fn validate_unique_values(kind: &str, values: &[String]) -> Result<()> {
        let mut seen = std::collections::BTreeSet::new();
        for value in values {
            if !seen.insert(value.as_str()) {
                return Err(ZqlzError::Schema(format!(
                    "{} contains duplicate value '{}'",
                    kind, value
                )));
            }
        }
        Ok(())
    }

    /// The labels to add as `(label, existing label to insert BEFORE)`; `None`
    /// appends. A list without any existing label is a list of labels to
    /// append. Otherwise it must keep every existing label in its current
    /// order, because `ALTER TYPE` can neither drop nor reorder enum values.
    pub(crate) fn enum_label_additions(
        labels: &[String],
        current_labels: &[String],
    ) -> Result<Vec<(String, Option<String>)>> {
        let is_existing = |label: &String| current_labels.contains(label);
        let kept: Vec<&String> = labels.iter().filter(|label| is_existing(label)).collect();
        if !kept.is_empty() && !kept.iter().copied().eq(current_labels.iter()) {
            return Err(ZqlzError::Schema(
                "Existing enum labels cannot be removed or reordered; only new labels can be added"
                    .to_string(),
            ));
        }

        Ok(labels
            .iter()
            .enumerate()
            .filter(|(_, label)| !is_existing(label))
            .map(|(index, label)| {
                let before = labels[index + 1..]
                    .iter()
                    .find(|next| is_existing(next))
                    .cloned();
                (label.clone(), before)
            })
            .collect())
    }

    /// Labels of the enum `schema.name`, in sort order.
    pub(crate) async fn enum_labels(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> Result<Vec<String>> {
        let result = self
            .catalog_query(
                "SELECT e.enumlabel
                 FROM pg_catalog.pg_enum e
                 JOIN pg_catalog.pg_type t ON t.oid = e.enumtypid
                 JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
                 WHERE n.nspname = $1 AND t.typname = $2
                 ORDER BY e.enumsortorder",
                &[
                    zqlz_core::Value::String(schema.unwrap_or("public").to_string()),
                    zqlz_core::Value::String(name.to_string()),
                ],
            )
            .await?;
        Ok(result
            .rows
            .iter()
            .filter_map(|row| {
                row.get(0)
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
            })
            .collect())
    }

    /// Comment of the type `object_ref` names.
    pub(crate) async fn type_comment(
        &self,
        object_ref: Option<&ObjectsPanelObjectRef>,
    ) -> Result<Option<String>> {
        let Some(object_ref) = object_ref else {
            return Ok(None);
        };
        let schema = object_ref.schema.as_deref().unwrap_or("public");
        let result = self
            .catalog_query(
                "SELECT pg_catalog.obj_description(t.oid, 'pg_type')
                 FROM pg_catalog.pg_type t
                 JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
                 WHERE n.nspname = $1 AND t.typname = $2",
                &[
                    zqlz_core::Value::String(schema.to_string()),
                    zqlz_core::Value::String(object_ref.name.clone()),
                ],
            )
            .await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.get(0))
            .and_then(|value| value.as_str())
            .map(str::to_string))
    }

    /// Statement that stores the submitted comment when it differs from the current one; an empty
    /// one removes it.
    pub(crate) async fn type_comment_change(
        &self,
        keyword: &str,
        qualified_name: &str,
        request: &ObjectFormDdlRequest,
    ) -> Result<Option<String>> {
        if !request.values.contains_key("comment") {
            return Ok(None);
        }
        let comment = Self::object_form_string(&request.values, "comment");
        let current = self.type_comment(request.object_ref.as_ref()).await?;
        if comment == current.as_deref().unwrap_or_default().trim() {
            return Ok(None);
        }
        let comment = if comment.is_empty() {
            "NULL".to_string()
        } else {
            Self::quote_literal(comment)
        };
        Ok(Some(format!(
            "COMMENT ON {keyword} {qualified_name} IS {comment};"
        )))
    }

    /// A schema field that can only be chosen for a new object.
    fn schema_form_field(mode: ObjectFormMode, schema: Option<String>) -> ObjectFormField {
        let field = ObjectFormField::new("schema", "Schema", ObjectFormFieldKind::Text)
            .placeholder("public")
            .default_value(ObjectFormValue::String(
                schema.unwrap_or_else(|| "public".to_string()),
            ));
        if matches!(mode, ObjectFormMode::Create) {
            field
        } else {
            field.read_only()
        }
    }

    /// A `$tag$` that does not occur in `body`, so the body cannot end the quote.
    pub(crate) fn dollar_quote_tag(body: &str) -> String {
        let mut tag = "$$".to_string();
        let mut counter = 0usize;
        while body.contains(&tag) {
            counter += 1;
            tag = format!("$zqlz{counter}$");
        }
        tag
    }

    pub(crate) fn enum_form_spec(
        mode: ObjectFormMode,
        schema: Option<String>,
        name: Option<String>,
        labels: Vec<String>,
        comment: Option<String>,
    ) -> ObjectFormSpec {
        let title = match mode {
            ObjectFormMode::Create => "New Enum",
            ObjectFormMode::Edit => "Design Enum",
            ObjectFormMode::Drop => "Drop Enum",
        };

        let name_field = ObjectFormField::new("name", "Name", ObjectFormFieldKind::Text)
            .required()
            .default_value(ObjectFormValue::String(name.unwrap_or_default()));
        let name_field = if matches!(mode, ObjectFormMode::Create) {
            name_field
        } else {
            name_field.read_only()
        };

        ObjectFormSpec::new("enum", mode, title).sections(vec![ObjectFormSection::new(vec![
            Self::schema_form_field(mode, schema),
            name_field,
            ObjectFormField::new("labels", "Labels", ObjectFormFieldKind::StringList)
                .required()
                .help_text("One enum label per line")
                .default_value(ObjectFormValue::StringList(labels)),
            ObjectFormField::new("comment", "Comment", ObjectFormFieldKind::TextArea)
                .default_value(ObjectFormValue::String(comment.unwrap_or_default())),
        ])])
    }

    pub(crate) fn domain_form_spec(
        mode: ObjectFormMode,
        schema: Option<String>,
        name: Option<String>,
        values: DomainFormValues,
    ) -> ObjectFormSpec {
        let title = match mode {
            ObjectFormMode::Create => "New Domain",
            ObjectFormMode::Edit => "Design Domain",
            ObjectFormMode::Drop => "Drop Domain",
        };

        let name_field = ObjectFormField::new("name", "Name", ObjectFormFieldKind::Text)
            .required()
            .default_value(ObjectFormValue::String(name.unwrap_or_default()));
        let name_field = if matches!(mode, ObjectFormMode::Create) {
            name_field
        } else {
            name_field.read_only()
        };

        let base_type_field =
            ObjectFormField::new("base_type", "Base Type", ObjectFormFieldKind::Text)
                .required()
                .placeholder("text")
                .default_value(ObjectFormValue::String(
                    values.base_type.unwrap_or_default(),
                ));
        // PostgreSQL has no statement that changes a domain's base type.
        let base_type_field = if matches!(mode, ObjectFormMode::Create) {
            base_type_field
        } else {
            base_type_field.read_only()
        };

        ObjectFormSpec::new("domain", mode, title).sections(vec![ObjectFormSection::new(vec![
            Self::schema_form_field(mode, schema),
            name_field,
            base_type_field,
            ObjectFormField::new("not_null", "Not Null", ObjectFormFieldKind::Checkbox)
                .default_value(ObjectFormValue::Bool(values.not_null)),
            ObjectFormField::new("default", "Default", ObjectFormFieldKind::SqlExpression)
                .default_value(ObjectFormValue::String(
                    values.default_value.unwrap_or_default(),
                )),
            ObjectFormField::new("check", "Check", ObjectFormFieldKind::SqlExpression)
                .placeholder("VALUE <> ''")
                .default_value(ObjectFormValue::String(
                    values.check_expression.unwrap_or_default(),
                )),
            ObjectFormField::new("comment", "Comment", ObjectFormFieldKind::TextArea)
                .default_value(ObjectFormValue::String(values.comment.unwrap_or_default())),
        ])])
    }

    pub(crate) fn procedure_form_spec(
        mode: ObjectFormMode,
        schema: Option<String>,
        name: Option<String>,
    ) -> ObjectFormSpec {
        let title = match mode {
            ObjectFormMode::Create => "New Procedure",
            ObjectFormMode::Edit => "Design Procedure",
            ObjectFormMode::Drop => "Drop Procedure",
        };

        ObjectFormSpec::new("procedure", mode, title).sections(vec![ObjectFormSection::new(vec![
            Self::schema_form_field(mode, schema),
            ObjectFormField::new("name", "Name", ObjectFormFieldKind::Text)
                .required()
                .default_value(ObjectFormValue::String(name.unwrap_or_default())),
            ObjectFormField::new("arguments", "Arguments", ObjectFormFieldKind::StringList)
                .help_text("One argument per line, e.g. user_id integer"),
            ObjectFormField::new("language", "Language", ObjectFormFieldKind::Text)
                .required()
                .placeholder("plpgsql")
                .default_value(ObjectFormValue::String("plpgsql".to_string())),
            ObjectFormField::new("body", "Body", ObjectFormFieldKind::SqlExpression)
                .required()
                .default_value(ObjectFormValue::String(
                    "BEGIN\n    -- procedure body\nEND".to_string(),
                )),
            ObjectFormField::new("comment", "Comment", ObjectFormFieldKind::TextArea),
        ])])
    }
}
