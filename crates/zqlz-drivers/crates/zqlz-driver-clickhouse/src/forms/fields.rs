//! Building blocks of the forms: fields, submitted values and SQL clauses.

use std::collections::BTreeMap;

use zqlz_core::{
    ObjectFormField, ObjectFormFieldKind as Kind, ObjectFormMode, ObjectFormOption,
    ObjectFormSection, ObjectFormSpec, ObjectFormValue, ObjectsPanelObjectRef, Result, ZqlzError,
};

use crate::sql::{quote_identifier, quote_string};

pub(super) fn text(id: &str, label: &str) -> ObjectFormField {
    ObjectFormField::new(id, label, Kind::Text)
}

pub(super) fn password(id: &str, label: &str) -> ObjectFormField {
    ObjectFormField::new(id, label, Kind::Password)
}

/// SQL of several lines, such as a query or a list of columns.
pub(super) fn sql(id: &str, label: &str) -> ObjectFormField {
    ObjectFormField::new(id, label, Kind::SqlExpression)
}

pub(super) fn checkbox(id: &str, label: &str) -> ObjectFormField {
    ObjectFormField::new(id, label, Kind::Checkbox).default_value(ObjectFormValue::Bool(false))
}

/// One entry per line.
pub(super) fn list(id: &str, label: &str) -> ObjectFormField {
    ObjectFormField::new(id, label, Kind::StringList)
        .default_value(ObjectFormValue::StringList(Vec::new()))
}

/// One `name=value` per line.
pub(super) fn pairs(id: &str, label: &str) -> ObjectFormField {
    ObjectFormField::new(id, label, Kind::KeyValueList)
        .default_value(ObjectFormValue::KeyValueList(Vec::new()))
}

/// The first option is chosen until another one is.
pub(super) fn select<T: AsRef<str>>(id: &str, label: &str, options: &[T]) -> ObjectFormField {
    let options: Vec<ObjectFormOption> = options
        .iter()
        .map(|option| ObjectFormOption {
            value: option.as_ref().to_string(),
            label: match option.as_ref() {
                "" => "(none)".to_string(),
                text => text.to_string(),
            },
        })
        .collect();
    let first = options
        .first()
        .map(|option| option.value.clone())
        .unwrap_or_default();
    ObjectFormField::new(id, label, Kind::Select)
        .options(options)
        .value(first)
}

pub(super) fn cluster_field(cluster: Option<&str>) -> ObjectFormField {
    text("cluster", "On Cluster")
        .value(cluster.unwrap_or_default())
        .help_text("Runs the statement on every server of the cluster")
}

pub(super) trait FieldValue {
    fn value(self, value: impl Into<String>) -> Self;
    fn checked(self, checked: bool) -> Self;
    fn entries(self, entries: Vec<(String, String)>) -> Self;
}

impl FieldValue for ObjectFormField {
    fn value(self, value: impl Into<String>) -> Self {
        let value = value.into();
        // A value from the server may be one this version has no option for.
        let mut field = self;
        if field.kind == Kind::Select && !field.options.iter().any(|option| option.value == value) {
            field.options.push(ObjectFormOption {
                value: value.clone(),
                label: value.clone(),
            });
        }
        field.default_value(ObjectFormValue::String(value))
    }

    fn checked(self, checked: bool) -> Self {
        self.default_value(ObjectFormValue::Bool(checked))
    }

    fn entries(self, entries: Vec<(String, String)>) -> Self {
        self.default_value(ObjectFormValue::KeyValueList(entries))
    }
}

pub(super) fn section(title: &str, fields: Vec<ObjectFormField>) -> ObjectFormSection {
    let mut section = ObjectFormSection::new(fields);
    section.title = Some(title.to_string());
    section
}

pub(super) fn form(
    kind: &str,
    mode: ObjectFormMode,
    title: impl Into<String>,
    sections: Vec<ObjectFormSection>,
) -> ObjectFormSpec {
    ObjectFormSpec::new(kind, mode, title).sections(sections)
}

/// What a form was sent with.
#[derive(Debug, Default)]
pub(crate) struct Submission {
    pub(crate) values: BTreeMap<String, ObjectFormValue>,
    /// What the form showed before it was edited.
    pub(crate) before: BTreeMap<String, ObjectFormValue>,
    pub(crate) object: Option<ObjectsPanelObjectRef>,
    pub(crate) default_database: String,
}

pub(super) fn shown_values(spec: &ObjectFormSpec) -> BTreeMap<String, ObjectFormValue> {
    spec.sections
        .iter()
        .flat_map(|section| &section.fields)
        .map(|field| (field.id.clone(), field.default_value.clone()))
        .collect()
}

pub(super) fn missing(what: &str) -> ZqlzError {
    ZqlzError::Query(format!("{what} is required"))
}

impl Submission {
    pub(super) fn text(&self, id: &str) -> Option<&str> {
        self.values
            .get(id)?
            .as_string()
            .map(str::trim)
            .filter(|text| !text.is_empty())
    }

    /// SQL as typed, without a semicolon at its end.
    pub(super) fn sql(&self, id: &str) -> Option<&str> {
        self.text(id)
            .map(|text| text.trim_end_matches([';', ' ', '\n']))
            .filter(|text| !text.is_empty())
    }

    pub(super) fn required(&self, id: &str, label: &str) -> Result<&str> {
        self.sql(id).ok_or_else(|| missing(label))
    }

    /// Exactly what was typed, for passwords.
    pub(super) fn raw(&self, id: &str) -> &str {
        self.values
            .get(id)
            .and_then(ObjectFormValue::as_string)
            .unwrap_or_default()
    }

    pub(super) fn is_checked(&self, id: &str) -> bool {
        self.values
            .get(id)
            .and_then(ObjectFormValue::as_bool)
            .unwrap_or(false)
    }

    pub(super) fn list(&self, id: &str) -> Vec<&str> {
        match self.values.get(id) {
            Some(ObjectFormValue::StringList(lines)) => lines
                .iter()
                .map(|line| line.trim().trim_end_matches(','))
                .filter(|line| !line.is_empty())
                .collect(),
            _ => Vec::new(),
        }
    }

    pub(super) fn pairs(&self, id: &str) -> &[(String, String)] {
        match self.values.get(id) {
            Some(ObjectFormValue::KeyValueList(pairs)) => pairs,
            _ => &[],
        }
    }

    pub(super) fn is_changed(&self, id: &str) -> bool {
        let text = |values: &BTreeMap<String, ObjectFormValue>| match values.get(id) {
            Some(ObjectFormValue::String(text)) => {
                Some(ObjectFormValue::String(text.trim().to_string()))
            }
            other => other.cloned(),
        };
        self.values.contains_key(id) && text(&self.values) != text(&self.before)
    }

    pub(super) fn previous_pairs(&self, id: &str) -> &[(String, String)] {
        match self.before.get(id) {
            Some(ObjectFormValue::KeyValueList(pairs)) => pairs,
            _ => &[],
        }
    }

    pub(super) fn object(&self) -> Result<&ObjectsPanelObjectRef> {
        self.object
            .as_ref()
            .ok_or_else(|| ZqlzError::Query("Select an object first".to_string()))
    }

    pub(super) fn object_name(&self) -> Result<String> {
        self.object().map(|object| object.name.clone())
    }

    /// The database the object is in, or the one typed for a new object.
    pub(super) fn database(&self) -> &str {
        self.object
            .as_ref()
            .and_then(|object| object.schema.as_deref())
            .or_else(|| self.text("database"))
            .unwrap_or(&self.default_database)
    }

    /// The object itself, as `` `database`.`name` ``.
    pub(super) fn relation(&self) -> Result<String> {
        Ok(self.in_database(&self.object()?.name))
    }

    /// The table that the object, such as a column or a part, belongs to.
    pub(super) fn parent_table(&self) -> Result<String> {
        match self
            .object
            .as_ref()
            .and_then(|object| object.signature.as_deref())
        {
            Some(table) => Ok(self.in_database(table)),
            None => self.table_from("table", "Table"),
        }
    }

    pub(super) fn in_database(&self, name: &str) -> String {
        format!(
            "{}.{}",
            quote_identifier(self.database()),
            quote_identifier(name)
        )
    }

    pub(super) fn new_relation(&self) -> Result<String> {
        Ok(self.in_database(self.required("name", "Name")?))
    }

    /// A table typed as `name` or `database.name`.
    pub(super) fn table_from(&self, id: &str, label: &str) -> Result<String> {
        self.required(id, label).map(|name| self.any_table(name))
    }

    pub(super) fn any_table(&self, name: &str) -> String {
        match zqlz_core::TableRef::parse(name, Some("clickhouse"), None) {
            Ok(table) => format!(
                "{}.{}",
                quote_identifier(table.schema.as_deref().unwrap_or(self.database())),
                quote_identifier(&table.name)
            ),
            Err(_) => self.in_database(name),
        }
    }

    /// ` ON CLUSTER name`, or nothing.
    pub(super) fn on_cluster(&self) -> String {
        self.text("cluster")
            .map(|cluster| format!(" ON CLUSTER {}", quote_identifier(cluster)))
            .unwrap_or_default()
    }

    /// `keyword text` on a line of its own when the field is filled in.
    pub(super) fn clause(&self, keyword: &str, id: &str) -> String {
        self.sql(id)
            .map(|text| format!("\n{keyword} {text}"))
            .unwrap_or_default()
    }

    pub(super) fn comment_clause(&self) -> String {
        self.text("comment")
            .map(|comment| format!("\nCOMMENT {}", quote_string(comment)))
            .unwrap_or_default()
    }

    pub(super) fn settings_clause(&self, id: &str) -> String {
        match settings(self.pairs(id)) {
            settings if settings.is_empty() => String::new(),
            settings => format!("\nSETTINGS {settings}"),
        }
    }

    pub(super) fn flag(&self, id: &str, words: &str) -> String {
        if self.is_checked(id) {
            format!(" {words}")
        } else {
            String::new()
        }
    }

    /// ` IN PARTITION …` when a partition is named.
    pub(super) fn in_partition(&self) -> String {
        self.sql("partition")
            .map(|partition| format!(" IN PARTITION {partition}"))
            .unwrap_or_default()
    }
}

pub(super) fn settings(pairs: &[(String, String)]) -> String {
    pairs
        .iter()
        .map(|(name, value)| format!("{name} = {}", setting_value(value)))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Numbers, quoted text and function calls are taken as typed; anything else is text.
pub(super) fn setting_value(value: &str) -> String {
    let value = value.trim();
    let is_quoted = value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'');
    let is_call = value.ends_with(')') && value.contains('(');
    let is_word = ["true", "false", "default"]
        .iter()
        .any(|word| value.eq_ignore_ascii_case(word));
    if is_quoted || is_call || is_word || value.parse::<f64>().is_ok_and(f64::is_finite) {
        value.to_string()
    } else {
        quote_string(value)
    }
}

pub(super) fn identifiers(names: &[&str]) -> String {
    names
        .iter()
        .map(|name| quote_identifier(name.trim_matches('`')))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Users and roles, where these words are not names.
pub(super) fn grantees(names: &[&str]) -> String {
    names
        .iter()
        .map(|name| {
            let is_keyword = ["ALL", "NONE", "ANY", "CURRENT_USER"]
                .iter()
                .any(|word| name.eq_ignore_ascii_case(word));
            let upper = name.to_ascii_uppercase();
            if is_keyword || upper.starts_with("ALL EXCEPT ") || upper.starts_with("ANY EXCEPT ") {
                (*name).to_string()
            } else {
                quote_identifier(name.trim_matches('`'))
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn lines(entries: &[&str]) -> String {
    entries
        .iter()
        .map(|entry| format!("    {entry}"))
        .collect::<Vec<_>>()
        .join(",\n")
}
