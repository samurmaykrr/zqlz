//! The forms behind the objects panel's actions: the fields each asks for, and the SQL its
//! answers make.
//!
//! The app shows a form, previews the statements and runs them. Building the SQL needs only the
//! answers, so [`ddl`] does not touch the database. A table is chosen by its path, written the
//! way `names` writes namespaces: `main.orders`, `lab.inner.orders`.

use std::sync::Arc;

use zqlz_core::{
    ObjectFormDdlRequest, ObjectFormField, ObjectFormFieldKind as FieldKind, ObjectFormMode,
    ObjectFormOption, ObjectFormSection, ObjectFormSpec, ObjectFormSpecRequest, ObjectFormValue,
    ObjectsPanelObjectRef, Result, Value, ZqlzError,
};

use crate::connection::Session;
use crate::names::{self, join_path, literal, qualified, quote, quote_path, split_path};
use crate::panel::is_sensitive;
use crate::schema::{Cells, DuckDbCatalog};

const KEEP: &str = "keep";

/// What DuckDB calls a kind of object in `DROP` and `COMMENT ON`, and whether its `DROP` takes
/// `CASCADE`.
fn sql_kind(kind_id: &str) -> Option<(&'static str, bool)> {
    Some(match kind_id {
        "table" => ("TABLE", true),
        "view" => ("VIEW", true),
        "schema" => ("SCHEMA", true),
        "sequence" => ("SEQUENCE", true),
        "enum" | "type" => ("TYPE", true),
        "index" => ("INDEX", true),
        "function" => ("MACRO", false),
        "table_macro" => ("MACRO TABLE", false),
        _ => return None,
    })
}

// ---- fields ----

fn field(id: &str, label: &str, kind: FieldKind) -> ObjectFormField {
    ObjectFormField::new(id, label, kind)
}

fn text(id: &str, label: &str) -> ObjectFormField {
    field(id, label, FieldKind::Text)
}

fn password(id: &str, label: &str) -> ObjectFormField {
    field(id, label, FieldKind::Password)
}

fn sql(id: &str, label: &str) -> ObjectFormField {
    field(id, label, FieldKind::SqlExpression)
}

fn list(id: &str, label: &str) -> ObjectFormField {
    field(id, label, FieldKind::StringList).default_value(ObjectFormValue::StringList(Vec::new()))
}

fn pairs(id: &str, label: &str) -> ObjectFormField {
    field(id, label, FieldKind::KeyValueList)
        .default_value(ObjectFormValue::KeyValueList(Vec::new()))
}

fn checkbox(id: &str, label: &str, checked: bool) -> ObjectFormField {
    field(id, label, FieldKind::Checkbox).default_value(ObjectFormValue::Bool(checked))
}

/// A choice between `(value, label)` pairs, the first of them chosen.
fn choice(id: &str, label: &str, options: &[(&str, &str)]) -> ObjectFormField {
    let first = options.first().map_or("", |(value, _)| value);
    field(id, label, FieldKind::Select)
        .default_value(string(first))
        .options(
            options
                .iter()
                .map(|(value, label)| ObjectFormOption {
                    value: (*value).to_string(),
                    label: (*label).to_string(),
                })
                .collect(),
        )
}

fn string(text: impl Into<String>) -> ObjectFormValue {
    ObjectFormValue::String(text.into())
}

fn fixed(id: &str, label: &str, value: &str) -> ObjectFormField {
    text(id, label).default_value(string(value)).read_only()
}

/// Reads what a form's choices are made of.
struct Choices<'a> {
    session: &'a Arc<Session>,
    object: Option<&'a ObjectsPanelObjectRef>,
}

impl Choices<'_> {
    fn name(&self) -> &str {
        self.object.map_or("", |object| object.name.as_str())
    }

    fn object_schema(&self) -> &str {
        self.object
            .and_then(|object| object.schema.as_deref())
            .unwrap_or("main")
    }

    fn select(
        id: &str,
        label: &str,
        values: Vec<String>,
        chosen: Option<String>,
    ) -> ObjectFormField {
        let chosen = chosen
            .or_else(|| values.first().cloned())
            .unwrap_or_default();
        let options: Vec<(&str, &str)> = values
            .iter()
            .map(|value| (value.as_str(), value.as_str()))
            .collect();
        choice(id, label, &options).default_value(string(chosen))
    }

    /// The first column of a catalog query, without a query's failure stopping the form.
    fn column(&self, sql: &str, params: &[Value]) -> Vec<String> {
        self.session
            .query(sql, params)
            .map(|result| {
                result
                    .rows
                    .iter()
                    .filter_map(|row| row.get(0)?.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn schema(&self) -> Result<ObjectFormField> {
        let schemas = self
            .session
            .namespaces()?
            .into_iter()
            .map(|namespace| namespace.id)
            .collect();
        let chosen = self.object_schema().to_string();
        Ok(Self::select("schema", "Schema", schemas, Some(chosen)).required())
    }

    fn relations(&self, with_views: bool) -> Result<Vec<String>> {
        let namespaces = self.session.namespaces()?;
        let views = if with_views {
            "UNION ALL SELECT database_name, schema_oid, view_name FROM duckdb_views()
             WHERE NOT internal"
        } else {
            ""
        };
        let found = self.session.query(
            &format!(
                "SELECT * FROM (SELECT database_name, schema_oid, table_name AS name
                 FROM duckdb_tables() WHERE NOT internal {views}) ORDER BY name"
            ),
            &[],
        )?;
        Ok(namespaces
            .iter()
            .flat_map(|namespace| {
                found
                    .rows
                    .iter()
                    .filter(|row| {
                        row.text("database_name").as_deref() == Some(&namespace.database)
                            && row.int("schema_oid") == Some(namespace.schema_oid)
                    })
                    .filter_map(|row| Some(table_path(&namespace.id, &row.text("name")?)))
            })
            .collect())
    }

    /// The table the form is about: the selected row's, or one to choose.
    fn table(&self) -> Result<ObjectFormField> {
        match self
            .object
            .filter(|object| matches!(object.kind_id.as_str(), "table" | "view"))
        {
            Some(object) => Ok(fixed(
                "table",
                "Table",
                &table_path(self.object_schema(), &object.name),
            )
            .required()),
            None => Ok(Self::select("table", "Table", self.relations(false)?, None).required()),
        }
    }

    fn columns(&self) -> Result<Vec<String>> {
        let namespaces = self.session.namespaces()?;
        let Some(namespace) =
            names::find_namespace(&namespaces, Some(self.object_schema()), self.session.home())
        else {
            return Ok(Vec::new());
        };
        Ok(self.column(
            "SELECT column_name FROM duckdb_columns()
             WHERE database_name = ? AND schema_oid = ? AND table_name = ? ORDER BY column_index",
            &[
                Value::String(namespace.database.clone()),
                Value::Int64(namespace.schema_oid),
                Value::String(self.name().to_string()),
            ],
        ))
    }

    fn databases(&self) -> Vec<String> {
        self.column(
            "SELECT database_name FROM duckdb_databases() WHERE NOT internal
             ORDER BY database_name <> current_database(), database_name",
            &[],
        )
    }

    fn comment(&self) -> Result<String> {
        let Some(object) = self.object else {
            return Ok(String::new());
        };
        let id = "comment";
        let data = crate::panel::data(self.session, object.schema.as_deref(), &object.kind_id)?;
        Ok(data
            .rows
            .into_iter()
            .find(|row| row.name == object.name)
            .and_then(|mut row| row.values.remove(id))
            .filter(|comment| comment != "-")
            .unwrap_or_default())
    }

    fn macro_definition(&self) -> Result<String> {
        Ok(DuckDbCatalog::new(self.session.clone())
            .macros(Some(self.object_schema()))?
            .into_iter()
            .find(|found| found.name == self.name())
            .map(|found| found.overloads())
            .unwrap_or_default())
    }
}

fn table_path(namespace: &str, name: &str) -> String {
    format!("{namespace}.{}", join_path([name]))
}

fn create_flags() -> [ObjectFormField; 2] {
    [
        checkbox(
            "or_replace",
            "Replace one that already has this name",
            false,
        ),
        checkbox(
            "temporary",
            "Temporary, gone when the connection closes",
            false,
        ),
    ]
}

/// The form for an action, or `None` for a kind that has none.
pub(crate) fn spec(
    session: &Arc<Session>,
    request: &ObjectFormSpecRequest,
) -> Result<Option<ObjectFormSpec>> {
    use ObjectFormMode::{Create, Drop, Edit};

    let choices = Choices {
        session,
        object: request.object_ref.as_ref(),
    };
    let name = choices.name().to_string();
    let named = || text("name", "Name").required();
    let comment = || text("comment", "Comment");
    let confirm = |label: &str| checkbox("confirm", label, false).required();

    let (title, fields) = match (request.kind_id.as_str(), request.mode) {
        ("schema", Create) => {
            let mut parents = choices.databases();
            let home = session.home();
            parents.extend(session.namespaces()?.into_iter().filter_map(|namespace| {
                (namespace.schema != "main" && namespace.database != "temp").then_some(namespace.id)
            }));
            let parent = choices
                .object
                .filter(|object| object.kind_id == "schema" && object.name != "main")
                .map(|object| object.name.clone())
                .unwrap_or_else(|| home.to_string());
            (
                "New Schema".to_string(),
                vec![
                    named(),
                    Choices::select("parent", "Inside", parents, Some(parent))
                        .help_text("A database, or a schema to nest this one in."),
                    checkbox("if_not_exists", "Do nothing if it already exists", false),
                ],
            )
        }
        ("table", Create) => {
            let mut fields = vec![choices.schema()?, named()];
            fields.extend([
                sql("query", "Fill from Query")
                    .placeholder("SELECT * FROM 'sales/*.parquet'")
                    .help_text("The table takes its columns and rows from this query."),
                pairs("columns", "Columns").help_text(
                    "Without a query: each column's name and type. After the type you can add \
                     DEFAULT, NOT NULL, CHECK, REFERENCES, COLLATE, USING COMPRESSION or \
                     GENERATED ALWAYS AS (…).",
                ),
                list("primary_key", "Primary Key Columns"),
                list("constraints", "Constraints")
                    .placeholder("CHECK (price > 0)")
                    .help_text("CHECK, UNIQUE or FOREIGN KEY over several columns."),
                comment(),
            ]);
            fields.extend(create_flags());
            ("New Table".to_string(), fields)
        }
        ("view", Create) => {
            let mut fields = vec![
                choices.schema()?,
                named(),
                list("columns", "Column Names").help_text("Leave empty to use the query's names."),
                sql("query", "Query").required(),
                comment(),
            ];
            fields.extend(create_flags());
            ("New View".to_string(), fields)
        }
        ("function" | "table_macro", Create) => {
            let is_table = request.kind_id == "table_macro";
            let mut fields = vec![
                choices.schema()?,
                named(),
                list("parameters", "Parameters")
                    .placeholder("price")
                    .help_text(
                        "A name, with a type (n INTEGER) or a default (n := 1) if you like.",
                    ),
                sql("body", if is_table { "Query" } else { "Expression" }).required(),
                sql("overloads", "More Overloads")
                    .placeholder(if is_table {
                        "(a, b) AS TABLE (SELECT a, b)"
                    } else {
                        "(a, b) AS a + b"
                    })
                    .help_text("Versions with other parameters, separated by commas."),
                comment(),
            ];
            fields.extend(create_flags());
            let title = if is_table {
                "New Table Macro"
            } else {
                "New Macro"
            };
            (title.to_string(), fields)
        }
        ("function" | "table_macro", Edit) => (
            format!("Edit Macro {name}"),
            vec![
                fixed("schema", "Schema", choices.object_schema()),
                fixed("name", "Name", &name),
                sql("overloads", "Definition")
                    .required()
                    .default_value(string(choices.macro_definition()?))
                    .help_text(
                        "DuckDB does not report default values, so write any the macro had \
                         again: (a, b := 1) AS a + b.",
                    ),
            ],
        ),
        ("trigger", Create) => (
            "New Trigger".to_string(),
            vec![
                choices.table()?,
                named(),
                choice(
                    "timing",
                    "When",
                    &[("AFTER", "After"), ("BEFORE", "Before")],
                ),
                choice(
                    "event",
                    "Event",
                    &[
                        ("INSERT", "Insert"),
                        ("UPDATE", "Update"),
                        ("DELETE", "Delete"),
                    ],
                ),
                list("columns", "Only for These Columns")
                    .help_text("For updates, and only without names for the changed rows."),
                choice(
                    "for_each",
                    "Run",
                    &[("STATEMENT", "Once per statement"), ("ROW", "Once per row")],
                ),
                text("old_table", "Name for the Old Rows").placeholder("old_rows"),
                text("new_table", "Name for the New Rows").placeholder("new_rows"),
                sql("body", "Statement")
                    .required()
                    .placeholder("INSERT INTO audit SELECT * FROM new_rows")
                    .help_text("One INSERT, UPDATE, DELETE or MERGE."),
                checkbox(
                    "or_replace",
                    "Replace one that already has this name",
                    false,
                ),
            ],
        ),
        ("sequence", Create) => {
            let mut fields = vec![
                choices.schema()?,
                named(),
                text("start", "Start"),
                text("increment", "Increment").default_value(string("1")),
                text("min_value", "Minimum"),
                text("max_value", "Maximum"),
                checkbox("cycle", "Start over after the last value", false),
                comment(),
            ];
            fields.extend(create_flags());
            ("New Sequence".to_string(), fields)
        }
        ("sequence", Edit) => (
            format!("Tie Sequence {name} to a Table"),
            vec![
                fixed("schema", "Schema", choices.object_schema()),
                fixed("name", "Name", &name),
                Choices::select("table", "Table", choices.relations(false)?, None)
                    .required()
                    .help_text("Dropping the table then drops the sequence."),
            ],
        ),
        ("enum", Create) => {
            let mut fields = vec![
                choices.schema()?,
                named(),
                list("labels", "Values"),
                sql("query", "Or Values from Query")
                    .placeholder("SELECT DISTINCT status FROM orders"),
                comment(),
            ];
            fields.extend(create_flags());
            ("New Enum".to_string(), fields)
        }
        ("type", Create) => {
            let mut fields = vec![
                choices.schema()?,
                named(),
                choice(
                    "kind",
                    "Kind",
                    &[
                        ("STRUCT", "Struct: every field has a value"),
                        ("UNION", "Union: one of the fields has a value"),
                        ("ALIAS", "Another name for a type"),
                    ],
                ),
                pairs("fields", "Fields").help_text("For a struct or union: name and type."),
                text("definition", "Type").placeholder("DECIMAL(18, 4)"),
                comment(),
            ];
            fields.extend(create_flags());
            ("New Type".to_string(), fields)
        }
        ("index", Create) => (
            "New Index".to_string(),
            vec![
                choices.table()?,
                named(),
                list("columns", "Columns")
                    .required()
                    .help_text("A column, or an expression such as lower(email)."),
                checkbox("unique", "Unique", false),
                choice(
                    "method",
                    "Kind",
                    &[
                        ("ART", "Lookup (ART)"),
                        ("HNSW", "Vector similarity (HNSW, vss extension)"),
                        ("RTREE", "Spatial (R-tree, spatial extension)"),
                    ],
                ),
                choice(
                    "metric",
                    "Vector Distance",
                    &[
                        ("", "Default"),
                        ("l2sq", "Euclidean"),
                        ("cosine", "Cosine"),
                        ("ip", "Inner product"),
                    ],
                ),
                checkbox(
                    "persist",
                    "Allow a vector index in a database file (experimental in DuckDB)",
                    false,
                ),
                pairs("options", "More Options")
                    .help_text("For a vector index: ef_construction, ef_search, M, M0."),
                checkbox("if_not_exists", "Do nothing if it already exists", false),
                comment(),
            ],
        ),
        ("fts_index", Create) => (
            "New Full-Text Index".to_string(),
            vec![
                choices.table()?,
                Choices::select(
                    "id_column",
                    "Column That Identifies a Row",
                    choices.columns()?,
                    None,
                )
                .required(),
                list("columns", "Columns to Search")
                    .help_text("Leave empty for every text column."),
                choice("stemmer", "Language", STEMMERS),
                text("stopwords", "Stop Words")
                    .default_value(string("english"))
                    .help_text("english, none, or a table with one word in each row."),
                checkbox("strip_accents", "Ignore accents", true),
                checkbox("lower", "Ignore case", true),
                text("ignore", "Characters to Skip").placeholder(r"(\\.|[^a-z])+"),
                checkbox("overwrite", "Replace the table's present index", false),
            ],
        ),
        ("fts_index", Drop) => (
            "Drop Full-Text Index".to_string(),
            vec![
                choices.table()?,
                confirm("Drop this table's full-text index"),
            ],
        ),
        ("column", Create) => (
            format!("Add Column to {name}"),
            vec![
                choices.table()?,
                named(),
                text("type", "Type").required().placeholder("VARCHAR"),
                sql("default", "Default"),
                checkbox("not_null", "Not null", false),
                text("inside", "Inside Struct Column")
                    .help_text("To add a field to a struct, name its column."),
                comment(),
            ],
        ),
        ("column", Edit) => (
            format!("Change Column of {name}"),
            vec![
                choices.table()?,
                Choices::select("column", "Column", choices.columns()?, None).required(),
                text("field", "Field Inside It").help_text("To rename a field of a struct."),
                text("new_name", "New Name"),
                text("type", "New Type"),
                sql("using", "Convert Values With").placeholder("CAST(amount AS DECIMAL(10, 2))"),
                choice(
                    "default_action",
                    "Default",
                    &[(KEEP, "Leave as it is"), ("set", "Set"), ("drop", "Remove")],
                ),
                sql("default", "New Default"),
                choice(
                    "nullable",
                    "Null Values",
                    &[(KEEP, "Leave as it is"), ("yes", "Allow"), ("no", "Refuse")],
                ),
            ],
        ),
        ("column", Drop) => (
            format!("Drop Column of {name}"),
            vec![
                choices.table()?,
                Choices::select("column", "Column", choices.columns()?, None).required(),
                text("field", "Field Inside It")
                    .help_text("To drop one field of a struct and keep the column."),
                checkbox("cascade", "Also drop what depends on it", false),
                confirm("Drop this column and its data"),
            ],
        ),
        ("primary_key", Create) => (
            format!("Set Primary Key of {name}"),
            vec![choices.table()?, list("columns", "Columns").required()],
        ),
        ("comment", Edit) => {
            let object_kind = choices
                .object
                .map_or("table", |object| object.kind_id.as_str());
            let mut fields = vec![
                fixed("object_kind", "Kind", object_kind),
                fixed("schema", "Schema", choices.object_schema()),
                fixed("name", "Name", &name),
            ];
            if matches!(object_kind, "table" | "view") {
                let mut columns = vec![String::new()];
                columns.extend(choices.columns()?);
                let mut options: Vec<(&str, &str)> = columns
                    .iter()
                    .map(|column| (column.as_str(), column.as_str()))
                    .collect();
                if let Some(whole) = options.first_mut() {
                    whole.1 = "The whole object";
                }
                fields.push(choice("column", "Comment On", &options));
            }
            fields.push(
                field("text", "Comment", FieldKind::TextArea)
                    .default_value(string(choices.comment()?))
                    .help_text("Leave empty to remove the comment."),
            );
            (format!("Comment on {name}"), fields)
        }
        ("analyze", Edit) => (
            format!("Update Statistics of {name}"),
            vec![
                choices.table()?,
                list("columns", "Columns").help_text("Leave empty for all of them."),
            ],
        ),

        ("database", Create) => (
            "Attach Database".to_string(),
            vec![
                text("path", "Path or Address")
                    .required()
                    .placeholder("/data/sales.duckdb"),
                text("name", "Name").help_text("Leave empty to use the file's name."),
                choice("type", "Type", DATABASE_TYPES),
                checkbox("read_only", "Read-only", false),
                password("encryption_key", "Encryption Key"),
                text("storage_version", "Storage Version")
                    .placeholder("v1.4.0")
                    .help_text("For a new file: the oldest DuckDB that must be able to open it."),
                pairs("options", "More Options").help_text(
                    "Such as BLOCK_SIZE, ROW_GROUP_SIZE, ENCRYPTION_CIPHER, SCHEMA or SECRET.",
                ),
            ],
        ),
        ("database", Edit) => (
            format!("Make {name} the Default Database"),
            vec![
                fixed("name", "Database", &name)
                    .help_text("Names without a database or schema are then looked up here."),
            ],
        ),
        ("database", Drop) => (
            format!("Detach {name}"),
            vec![
                fixed("name", "Database", &name),
                confirm("Detach this database; its file is kept"),
            ],
        ),
        ("copy_database", Create) => (
            "Copy Database".to_string(),
            vec![
                Choices::select(
                    "from",
                    "From",
                    choices.databases(),
                    (!name.is_empty()).then_some(name),
                )
                .required(),
                Choices::select("to", "To", choices.databases(), None)
                    .required()
                    .help_text("Attach the target first; it can be a new file."),
                choice(
                    "contents",
                    "Copy",
                    &[
                        ("", "Structure and data"),
                        ("SCHEMA", "Structure only"),
                        ("DATA", "Data only"),
                    ],
                ),
            ],
        ),
        ("export_database", Create) => (
            "Export Database".to_string(),
            vec![
                Choices::select("database", "Database", choices.databases(), None).required(),
                text("path", "Folder")
                    .required()
                    .placeholder("/data/export"),
                choice(
                    "format",
                    "Format",
                    &[("parquet", "Parquet"), ("csv", "CSV"), ("json", "JSON")],
                ),
                choice("compression", "Compression", COMPRESSIONS),
                pairs("options", "More Options")
                    .help_text("Options of the format, such as ROW_GROUP_SIZE or DELIMITER."),
            ],
        ),
        ("import_database", Create) => (
            "Import Database".to_string(),
            vec![
                text("path", "Folder")
                    .required()
                    .placeholder("/data/export")
                    .help_text("A folder that Export Database wrote."),
            ],
        ),
        ("checkpoint", Edit) => (
            "Checkpoint".to_string(),
            vec![
                Choices::select(
                    "name",
                    "Database",
                    choices.databases(),
                    (!name.is_empty()).then_some(name),
                )
                .required()
                .help_text("Writes the changes in the write-ahead log into the database file."),
                checkbox(
                    "force",
                    "Abort other transactions that are in the way",
                    false,
                ),
                checkbox("vacuum", "Rebuild statistics as well", false),
            ],
        ),

        ("import_file", Create) => {
            let mut fields = vec![
                text("path", "File")
                    .required()
                    .placeholder("/data/orders-*.csv")
                    .help_text("A file, a pattern, or an http(s) or s3 address."),
                choice(
                    "format",
                    "Format",
                    &[
                        ("", "By the file's name"),
                        ("read_csv", "CSV"),
                        ("read_parquet", "Parquet"),
                        ("read_json", "JSON"),
                        ("read_xlsx", "Excel"),
                    ],
                ),
                choices.schema()?,
                named(),
                choice(
                    "as",
                    "Create",
                    &[
                        ("TABLE", "A table with a copy of the data"),
                        ("VIEW", "A view that reads the file each time"),
                    ],
                ),
                pairs("options", "Read Options").help_text(
                    "With a format chosen: header, delim, skip, union_by_name, hive_partitioning, \
                     filename, sheet, …",
                ),
            ];
            fields.extend(create_flags());
            ("New Table from File".to_string(), fields)
        }
        ("copy_from", Create) => (
            format!("Add Rows to {name}"),
            vec![
                choices.table()?,
                text("path", "File")
                    .required()
                    .placeholder("/data/orders.csv"),
                choice(
                    "format",
                    "Format",
                    &[
                        ("", "By the file's name"),
                        ("read_csv", "CSV"),
                        ("read_parquet", "Parquet"),
                        ("read_json", "JSON"),
                        ("read_xlsx", "Excel"),
                    ],
                ),
                pairs("options", "Read Options")
                    .help_text("With a format chosen: header, delim, skip, …"),
                checkbox("by_name", "Match columns by name", true),
                choice(
                    "conflict",
                    "Rows That Are Already There",
                    &[
                        ("", "Stop"),
                        ("IGNORE", "Skip them"),
                        ("REPLACE", "Replace them"),
                    ],
                ),
            ],
        ),
        ("copy_to", Create) => {
            let mut fields = Vec::new();
            if choices.object.is_some() {
                fields.push(choices.table()?);
            }
            fields.push(sql("query", "Query").help_text(if fields.is_empty() {
                "The rows to write."
            } else {
                "Leave empty to write the whole table."
            }));
            fields.extend([
                text("path", "File")
                    .required()
                    .placeholder("/data/orders.parquet"),
                choice(
                    "format",
                    "Format",
                    &[
                        ("parquet", "Parquet"),
                        ("csv", "CSV"),
                        ("json", "JSON"),
                        ("xlsx", "Excel"),
                    ],
                ),
                choice("compression", "Compression", COMPRESSIONS),
                list("partition_by", "Split into Folders By").help_text("Columns to partition by."),
                choice(
                    "existing",
                    "If the Folder Has Files",
                    &[
                        ("", "Stop"),
                        ("OVERWRITE", "Delete them first"),
                        ("OVERWRITE_OR_IGNORE", "Write over those with the same name"),
                        ("APPEND", "Add new files"),
                    ],
                ),
                pairs("options", "More Options").help_text(
                    "Such as HEADER, DELIMITER, ARRAY, ROW_GROUP_SIZE, FILE_SIZE_BYTES or \
                     ENCRYPTION_CONFIG.",
                ),
            ]);
            ("Copy to File".to_string(), fields)
        }

        ("extension", Create) => (
            "Install Extension".to_string(),
            vec![
                if name.is_empty() {
                    named().placeholder("spatial")
                } else {
                    fixed("name", "Name", &name)
                },
                Choices::select(
                    "repository",
                    "From",
                    choices.column(
                        "SELECT repository_name FROM duckdb_extension_repositories()
                         WHERE repository_name NOT LIKE 'local%'
                         ORDER BY repository_name <> 'core', repository_name",
                        &[],
                    ),
                    None,
                ),
                text("address", "Or from Address")
                    .help_text("The address or folder of another repository."),
                text("version", "Version").help_text("Leave empty for the newest."),
                checkbox("force", "Download again if it is installed", false),
                checkbox("load", "Load it now", true),
            ],
        ),
        ("extension_load", Edit) => (
            format!("Load {name}"),
            vec![fixed("name", "Extension", &name)],
        ),
        ("extension", Edit) => (
            format!("Update {name}"),
            vec![
                fixed("name", "Extension", &name)
                    .help_text("A loaded extension changes the next time you connect."),
                checkbox("all", "Update every installed extension", false),
            ],
        ),
        ("secret", Create) => {
            let known = choices.column(
                "SELECT DISTINCT type FROM duckdb_secret_types() ORDER BY type",
                &[],
            );
            let mut types = SECRET_TYPES.to_vec();
            types.extend(
                known
                    .iter()
                    .filter(|known| !SECRET_TYPES.iter().any(|(id, _)| id == known))
                    .map(|known| (known.as_str(), known.as_str())),
            );
            (
                "New Secret".to_string(),
                vec![
                    text("name", "Name").help_text("Leave empty for the type's default secret."),
                    choice("type", "Type", &types),
                    choice(
                        "provider",
                        "Credentials",
                        &[
                            ("", "Entered here"),
                            (
                                "credential_chain",
                                "Found on this computer (credential chain)",
                            ),
                            ("env", "From environment variables"),
                        ],
                    ),
                    text("key_id", "Key ID"),
                    password("secret", "Secret Key"),
                    password("session_token", "Session Token"),
                    password("token", "Token").help_text("For HTTP, Hugging Face and similar."),
                    password("connection_string", "Connection String").help_text("For Azure."),
                    text("user", "User").help_text("For PostgreSQL and MySQL."),
                    password("password", "Password"),
                    text("region", "Region"),
                    text("endpoint", "Endpoint"),
                    list("scope", "Only for Addresses")
                        .placeholder("s3://my-bucket")
                        .help_text("Leave empty to use it for every address of the type."),
                    pairs("options", "More Options").help_text(
                        "Such as URL_STYLE, USE_SSL, ACCOUNT_ID, HOST, PORT or DATABASE.",
                    ),
                    checkbox("persistent", "Keep it for later connections", false)
                        .help_text("DuckDB writes persistent secrets to disk without encryption."),
                    checkbox(
                        "or_replace",
                        "Replace one that already has this name",
                        false,
                    ),
                ],
            )
        }
        ("secret", Drop) => (
            format!("Drop Secret {name}"),
            vec![fixed("name", "Name", &name), confirm("Drop this secret")],
        ),
        ("setting", Edit) => {
            let value = choices
                .column(
                    "SELECT value FROM duckdb_settings() WHERE name = ?",
                    &[Value::String(name.clone())],
                )
                .pop()
                .unwrap_or_default();
            let value_field = if is_sensitive(&name) {
                password("value", "Value")
            } else {
                text("value", "Value").default_value(string(value))
            };
            (
                format!("Change {name}"),
                vec![
                    fixed("name", "Setting", &name),
                    value_field,
                    choice(
                        "scope",
                        "For",
                        &[
                            ("", "Where the setting belongs"),
                            ("SESSION", "This connection"),
                            ("GLOBAL", "The whole database"),
                        ],
                    ),
                ],
            )
        }
        ("setting_reset", Edit) => (
            format!("Reset {name}"),
            vec![
                fixed("name", "Setting", &name).help_text("Goes back to DuckDB's own default."),
                choice(
                    "scope",
                    "For",
                    &[
                        ("", "Where the setting belongs"),
                        ("SESSION", "This connection"),
                        ("GLOBAL", "The whole database"),
                    ],
                ),
            ],
        ),
        ("variable", Create | Edit) => {
            let value = choices
                .column(
                    "SELECT value::VARCHAR FROM duckdb_variables() WHERE name = ?",
                    &[Value::String(name.clone())],
                )
                .pop();
            (
                if name.is_empty() {
                    "New Variable".to_string()
                } else {
                    format!("Change {name}")
                },
                vec![
                    if name.is_empty() {
                        named()
                    } else {
                        fixed("name", "Name", &name)
                    },
                    sql("value", "Value")
                        .required()
                        .placeholder(value.unwrap_or_else(|| "(SELECT max(id) FROM orders)".into()))
                        .help_text(
                            "A SQL expression; put text in 'quotes'. Read it back with \
                             getvariable('name').",
                        ),
                ],
            )
        }
        ("variable", Drop) => (
            format!("Remove {name}"),
            vec![
                fixed("name", "Name", &name),
                confirm("Remove this variable"),
            ],
        ),
        ("prepared_statement", Drop) => (
            format!("Deallocate {name}"),
            vec![
                fixed("name", "Name", &name),
                confirm("Deallocate this prepared statement"),
            ],
        ),
        ("logging", Edit) => (
            "Logging".to_string(),
            vec![
                choice(
                    "action",
                    "Do",
                    &[
                        ("enable", "Start logging"),
                        ("disable", "Stop logging"),
                        ("clear", "Clear the log"),
                    ],
                ),
                list("types", "Kinds of Entry")
                    .placeholder("QueryLog")
                    .help_text(
                        "QueryLog, FileSystem, HTTP, PhysicalOperator, Checkpoint, … Leave empty \
                         for everything.",
                    ),
                choice(
                    "level",
                    "Level",
                    &[
                        ("", "Default"),
                        ("trace", "Trace"),
                        ("debug", "Debug"),
                        ("info", "Info"),
                        ("warning", "Warning"),
                        ("error", "Error"),
                    ],
                ),
                choice(
                    "storage",
                    "Keep It In",
                    &[("memory", "Memory, shown under Log"), ("file", "Files")],
                ),
                text("path", "Folder for Files"),
            ],
        ),

        ("trigger", Drop) => (
            format!("Drop Trigger {name}"),
            vec![
                fixed("name", "Name", &name),
                fixed(
                    "table",
                    "Table",
                    &table_path(
                        choices.object_schema(),
                        choices
                            .object
                            .and_then(|object| object.signature.as_deref())
                            .unwrap_or_default(),
                    ),
                ),
                confirm("Drop this trigger"),
            ],
        ),
        (kind, Drop) => {
            let Some((sql_kind, cascades)) = sql_kind(kind) else {
                return Ok(None);
            };
            let mut fields = Vec::new();
            if kind != "schema" {
                fields.push(fixed("schema", "Schema", choices.object_schema()));
            }
            fields.push(fixed("name", "Name", &name));
            if cascades {
                fields.push(checkbox("cascade", "Also drop what depends on it", false));
            }
            fields.push(confirm("Drop it; this cannot be undone"));
            (format!("Drop {} {name}", sql_kind.to_lowercase()), fields)
        }
        _ => return Ok(None),
    };
    Ok(Some(
        ObjectFormSpec::new(&request.kind_id, request.mode, title)
            .sections(vec![ObjectFormSection::new(fields)]),
    ))
}

const COMPRESSIONS: &[(&str, &str)] = &[
    ("", "Default"),
    ("uncompressed", "None"),
    ("zstd", "Zstandard"),
    ("gzip", "Gzip"),
    ("snappy", "Snappy (Parquet)"),
    ("lz4", "LZ4 (Parquet)"),
    ("brotli", "Brotli (Parquet)"),
];

const DATABASE_TYPES: &[(&str, &str)] = &[
    ("", "By the path"),
    ("duckdb", "DuckDB"),
    ("sqlite", "SQLite"),
    ("postgres", "PostgreSQL"),
    ("mysql", "MySQL"),
    ("ducklake", "DuckLake"),
    ("iceberg", "Iceberg catalog"),
    ("delta", "Delta table"),
    ("unity_catalog", "Unity Catalog"),
    ("quack", "Another DuckDB over the network"),
];

const SECRET_TYPES: &[(&str, &str)] = &[
    ("s3", "Amazon S3 or compatible"),
    ("r2", "Cloudflare R2"),
    ("gcs", "Google Cloud Storage"),
    ("azure", "Azure Blob Storage"),
    ("http", "HTTP"),
    ("huggingface", "Hugging Face"),
    ("postgres", "PostgreSQL"),
    ("mysql", "MySQL"),
    ("ducklake", "DuckLake"),
    ("iceberg", "Iceberg"),
];

const STEMMERS: &[(&str, &str)] = &[
    ("porter", "English (Porter)"),
    ("none", "Match whole words only"),
    ("arabic", "Arabic"),
    ("basque", "Basque"),
    ("catalan", "Catalan"),
    ("danish", "Danish"),
    ("dutch", "Dutch"),
    ("english", "English"),
    ("finnish", "Finnish"),
    ("french", "French"),
    ("german", "German"),
    ("greek", "Greek"),
    ("hindi", "Hindi"),
    ("hungarian", "Hungarian"),
    ("indonesian", "Indonesian"),
    ("irish", "Irish"),
    ("italian", "Italian"),
    ("lithuanian", "Lithuanian"),
    ("nepali", "Nepali"),
    ("norwegian", "Norwegian"),
    ("portuguese", "Portuguese"),
    ("romanian", "Romanian"),
    ("russian", "Russian"),
    ("serbian", "Serbian"),
    ("spanish", "Spanish"),
    ("swedish", "Swedish"),
    ("tamil", "Tamil"),
    ("turkish", "Turkish"),
];

// ---- statements ----

struct Answers<'a>(&'a ObjectFormDdlRequest);

impl Answers<'_> {
    /// An answer that is not blank.
    fn text(&self, id: &str) -> Option<&str> {
        self.0
            .values
            .get(id)?
            .as_string()
            .map(str::trim)
            .filter(|text| !text.is_empty())
    }

    fn required(&self, id: &str, label: &str) -> Result<&str> {
        self.text(id)
            .ok_or_else(|| ZqlzError::Configuration(format!("{label} is required")))
    }

    fn flag(&self, id: &str) -> bool {
        self.0
            .values
            .get(id)
            .and_then(ObjectFormValue::as_bool)
            .unwrap_or(false)
    }

    fn list(&self, id: &str) -> Vec<&str> {
        self.0
            .values
            .get(id)
            .and_then(ObjectFormValue::as_string_list)
            .unwrap_or_default()
            .iter()
            .map(|item| item.trim())
            .filter(|item| !item.is_empty())
            .collect()
    }

    fn pairs(&self, id: &str) -> Vec<(&str, &str)> {
        match self.0.values.get(id) {
            Some(ObjectFormValue::KeyValueList(pairs)) => pairs
                .iter()
                .map(|(key, value)| (key.trim(), value.trim()))
                .filter(|(key, _)| !key.is_empty())
                .collect(),
            _ => Vec::new(),
        }
    }

    fn name(&self) -> Result<&str> {
        self.text("name")
            .or_else(|| {
                self.0
                    .object_ref
                    .as_ref()
                    .map(|object| object.name.as_str())
            })
            .filter(|name| !name.is_empty())
            .ok_or_else(|| ZqlzError::Configuration("Name is required".to_string()))
    }

    /// The object's qualified name. A temporary one lives in a database of its own.
    fn target(&self) -> Result<String> {
        if self.flag("temporary") {
            return Ok(quote(self.name()?));
        }
        let schema = self.text("schema").or_else(|| {
            self.0
                .object_ref
                .as_ref()
                .and_then(|object| object.schema.as_deref())
        });
        Ok(qualified(schema.or(Some("main")), self.name()?))
    }

    fn table(&self) -> Result<String> {
        self.required("table", "Table").map(quote_path)
    }

    /// `CREATE [OR REPLACE] [TEMPORARY] kind`.
    fn create(&self, kind: &str) -> String {
        let replace = if self.flag("or_replace") {
            "OR REPLACE "
        } else {
            ""
        };
        let temporary = if self.flag("temporary") {
            "TEMPORARY "
        } else {
            ""
        };
        format!("CREATE {replace}{temporary}{kind}")
    }

    fn comment(&self, kind: &str, target: &str) -> Option<String> {
        self.text("comment")
            .map(|text| format!("COMMENT ON {kind} {target} IS {}", literal(text)))
    }

    /// `option_list` entries as `KEY value`.
    fn copy_options(&self) -> Vec<String> {
        self.pairs("options")
            .iter()
            .map(|(key, value)| format!("{key} {}", option_value(value)).trim().to_string())
            .collect()
    }

    /// The file named in `path`, as what a query selects from.
    fn file_source(&self) -> Result<String> {
        let path = literal(self.required("path", "File")?);
        let Some(function) = self.text("format") else {
            return Ok(path);
        };
        let options: String = self
            .pairs("options")
            .iter()
            .map(|(key, value)| format!(", {key} = {}", option_value(value)))
            .collect();
        Ok(format!("{function}({path}{options})"))
    }

    fn confirmed(&self) -> Result<()> {
        if self.flag("confirm") {
            Ok(())
        } else {
            Err(ZqlzError::Configuration(
                "Drop confirmation is required".to_string(),
            ))
        }
    }

    fn drop_statement(&self, statement: String) -> Result<Vec<String>> {
        self.confirmed()?;
        let cascade = if self.flag("cascade") { " CASCADE" } else { "" };
        Ok(vec![format!("{statement}{cascade}")])
    }
}

/// An option's value as SQL. Numbers, booleans, lists and text already in quotes are taken as
/// written; anything else is text.
fn option_value(value: &str) -> String {
    let is_sql = value.is_empty()
        || value.parse::<f64>().is_ok()
        || ["true", "false"].contains(&value.to_ascii_lowercase().as_str())
        || value.starts_with(['(', '[', '{', '\''])
        || value.to_ascii_uppercase().starts_with("MAP");
    if is_sql {
        value.to_string()
    } else {
        literal(value)
    }
}

/// A trailing semicolon would end the statement the text is put into.
fn inner_sql(text: &str) -> &str {
    text.trim_end_matches(|c: char| c == ';' || c.is_whitespace())
}

/// A column by its name, or an expression in brackets.
fn column_or_expression(text: &str) -> String {
    if text.starts_with('"') {
        text.to_string()
    } else if text.contains(|c: char| "()+*/|:'>".contains(c)) {
        format!("({text})")
    } else {
        quote(text)
    }
}

fn quoted_list(names: &[&str]) -> String {
    names
        .iter()
        .map(|name| quote(name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn literal_list(texts: &[&str]) -> String {
    texts
        .iter()
        .map(|text| literal(text))
        .collect::<Vec<_>>()
        .join(", ")
}

/// ` (a, b)`, or nothing.
fn bracketed(options: &[String]) -> String {
    if options.is_empty() {
        String::new()
    } else {
        format!(" ({})", options.join(", "))
    }
}

/// `"parent"."field"` for a field of a struct column, given as `a.b`.
fn column_path(column: &str, field: Option<&str>) -> String {
    match field {
        Some(field) => format!("{}.{}", quote(column), quote_path(field)),
        None => quote(column),
    }
}

fn number<'a>(answers: &'a Answers<'_>, id: &str, label: &str) -> Result<Option<&'a str>> {
    match answers.text(id) {
        Some(text) if text.parse::<i64>().is_err() => Err(ZqlzError::Configuration(format!(
            "{label} must be a whole number"
        ))),
        text => Ok(text),
    }
}

fn type_fields(fields: &[(&str, &str)]) -> Result<String> {
    if fields.is_empty() {
        return Err(ZqlzError::Configuration("Fields are required".to_string()));
    }
    Ok(fields
        .iter()
        .map(|(name, data_type)| format!("{} {data_type}", quote(name)))
        .collect::<Vec<_>>()
        .join(", "))
}

/// The statements a filled-in form makes, in the order to run them.
pub(crate) fn ddl(request: &ObjectFormDdlRequest) -> Result<Vec<String>> {
    use ObjectFormMode::{Create, Drop, Edit};

    let answers = Answers(request);
    let statements = match (request.kind_id.as_str(), request.mode) {
        ("schema", Create) => {
            let parent = answers
                .text("parent")
                .map(|parent| format!("{}.", quote_path(parent)))
                .unwrap_or_default();
            let exists = if answers.flag("if_not_exists") {
                "IF NOT EXISTS "
            } else {
                ""
            };
            vec![format!(
                "CREATE SCHEMA {exists}{parent}{}",
                quote(answers.name()?)
            )]
        }
        ("table", Create) => {
            let target = answers.target()?;
            let create = answers.create("TABLE");
            let columns = answers.pairs("columns");
            let mut statements = vec![match answers.text("query") {
                Some(query) => format!("{create} {target} AS {}", inner_sql(query)),
                None if columns.is_empty() => {
                    return Err(ZqlzError::Configuration(
                        "A query or at least one column is required".to_string(),
                    ));
                }
                None => {
                    let mut parts: Vec<String> = columns
                        .iter()
                        .map(|(name, data_type)| format!("{} {data_type}", quote(name)))
                        .collect();
                    let key = answers.list("primary_key");
                    if !key.is_empty() {
                        parts.push(format!("PRIMARY KEY ({})", quoted_list(&key)));
                    }
                    parts.extend(answers.list("constraints").iter().map(ToString::to_string));
                    format!("{create} {target} (\n    {}\n)", parts.join(",\n    "))
                }
            }];
            if answers.text("query").is_some() {
                let key = answers.list("primary_key");
                if !key.is_empty() {
                    statements.push(format!(
                        "ALTER TABLE {target} ADD PRIMARY KEY ({})",
                        quoted_list(&key)
                    ));
                }
            }
            statements.extend(answers.comment("TABLE", &target));
            statements
        }
        ("view", Create) => {
            let target = answers.target()?;
            let columns = answers.list("columns");
            let columns = if columns.is_empty() {
                String::new()
            } else {
                format!(" ({})", quoted_list(&columns))
            };
            let mut statements = vec![format!(
                "{} {target}{columns} AS {}",
                answers.create("VIEW"),
                inner_sql(answers.required("query", "Query")?)
            )];
            statements.extend(answers.comment("VIEW", &target));
            statements
        }
        ("function" | "table_macro", Create) => {
            let is_table = request.kind_id == "table_macro";
            let target = answers.target()?;
            let parameters = answers.list("parameters").join(", ");
            let body = inner_sql(answers.required("body", "Body")?);
            let mut definition = if is_table {
                format!("({parameters}) AS TABLE ({body})")
            } else {
                format!("({parameters}) AS ({body})")
            };
            if let Some(overloads) = answers.text("overloads") {
                definition = format!("{definition},\n{}", inner_sql(overloads));
            }
            let mut statements = vec![format!("{} {target}{definition}", answers.create("MACRO"))];
            let kind = if is_table { "MACRO TABLE" } else { "MACRO" };
            statements.extend(answers.comment(kind, &target));
            statements
        }
        ("function" | "table_macro", Edit) => vec![format!(
            "CREATE OR REPLACE MACRO {}{}",
            answers.target()?,
            inner_sql(answers.required("overloads", "Definition")?)
        )],
        ("trigger", Create) => {
            let mut event = answers.text("event").unwrap_or("INSERT").to_string();
            let columns = answers.list("columns");
            if !columns.is_empty() {
                if event != "UPDATE" {
                    return Err(ZqlzError::Configuration(
                        "Only an update trigger can name columns".to_string(),
                    ));
                }
                event = format!("UPDATE OF {}", quoted_list(&columns));
            }
            let named_rows: String = [("OLD", "old_table"), ("NEW", "new_table")]
                .into_iter()
                .filter_map(|(rows, id)| {
                    Some(format!(" {rows} TABLE AS {}", quote(answers.text(id)?)))
                })
                .collect();
            let referencing = if named_rows.is_empty() {
                String::new()
            } else {
                format!("\nREFERENCING{named_rows}")
            };
            vec![format!(
                "{} {}\n{} {event} ON {}{referencing}\nFOR EACH {}\n{}",
                answers.create("TRIGGER"),
                quote(answers.name()?),
                answers.text("timing").unwrap_or("AFTER"),
                answers.table()?,
                answers.text("for_each").unwrap_or("STATEMENT"),
                inner_sql(answers.required("body", "Statement")?)
            )]
        }
        ("trigger", Drop) => {
            let statement = format!(
                "DROP TRIGGER {} ON {}",
                quote(answers.name()?),
                answers.table()?
            );
            answers.drop_statement(statement)?
        }
        ("sequence", Create) => {
            let target = answers.target()?;
            let mut statement = format!("{} {target}", answers.create("SEQUENCE"));
            for (keyword, id, label) in [
                ("INCREMENT BY", "increment", "Increment"),
                ("MINVALUE", "min_value", "Minimum"),
                ("MAXVALUE", "max_value", "Maximum"),
                ("START", "start", "Start"),
            ] {
                if let Some(value) = number(&answers, id, label)? {
                    statement.push_str(&format!(" {keyword} {value}"));
                }
            }
            if answers.flag("cycle") {
                statement.push_str(" CYCLE");
            }
            let mut statements = vec![statement];
            statements.extend(answers.comment("SEQUENCE", &target));
            statements
        }
        ("sequence", Edit) => vec![format!(
            "ALTER SEQUENCE {} OWNED BY {}",
            answers.target()?,
            answers.table()?
        )],
        ("enum" | "type", Create) => {
            let target = answers.target()?;
            let definition = if request.kind_id == "enum" {
                match answers.text("query") {
                    Some(query) => format!("ENUM ({})", inner_sql(query)),
                    None => format!("ENUM ({})", literal_list(&answers.list("labels"))),
                }
            } else {
                match answers.text("kind") {
                    Some(kind @ ("STRUCT" | "UNION")) => {
                        format!("{kind}({})", type_fields(&answers.pairs("fields"))?)
                    }
                    _ => answers.required("definition", "Type")?.to_string(),
                }
            };
            let mut statements = vec![format!(
                "{} {target} AS {definition}",
                answers.create("TYPE")
            )];
            statements.extend(answers.comment("TYPE", &target));
            statements
        }
        ("index", Create) => create_index(&answers)?,
        ("fts_index", Create) => {
            // The pragma takes the table's name as text.
            let mut arguments = vec![
                literal(&answers.table()?),
                literal(answers.required("id_column", "Column That Identifies a Row")?),
            ];
            let columns = answers.list("columns");
            arguments.push(if columns.is_empty() {
                "'*'".to_string()
            } else {
                literal_list(&columns)
            });
            for id in ["stemmer", "stopwords", "ignore"] {
                if let Some(value) = answers.text(id) {
                    arguments.push(format!("{id}={}", literal(value)));
                }
            }
            for id in ["strip_accents", "lower", "overwrite"] {
                arguments.push(format!("{id}={}", i32::from(answers.flag(id))));
            }
            vec![format!("PRAGMA create_fts_index({})", arguments.join(", "))]
        }
        ("fts_index", Drop) => {
            answers.confirmed()?;
            vec![format!(
                "PRAGMA drop_fts_index({})",
                literal(&answers.table()?)
            )]
        }
        ("column", Create) => {
            let table = answers.table()?;
            let column = match answers.text("inside") {
                Some(parent) => format!("{}.{}", quote_path(parent), quote(answers.name()?)),
                None => quote(answers.name()?),
            };
            let mut statement = format!(
                "ALTER TABLE {table} ADD COLUMN {column} {}",
                answers.required("type", "Type")?
            );
            if answers.flag("not_null") {
                statement.push_str(" NOT NULL");
            }
            if let Some(default) = answers.text("default") {
                statement.push_str(&format!(" DEFAULT ({})", inner_sql(default)));
            }
            let mut statements = vec![statement];
            statements.extend(answers.comment("COLUMN", &format!("{table}.{column}")));
            statements
        }
        ("column", Edit) => change_column(&answers)?,
        ("column", Drop) => {
            let statement = format!(
                "ALTER TABLE {} DROP COLUMN {}",
                answers.table()?,
                column_path(answers.required("column", "Column")?, answers.text("field"))
            );
            answers.drop_statement(statement)?
        }
        ("primary_key", Create) => {
            let columns = answers.list("columns");
            if columns.is_empty() {
                return Err(ZqlzError::Configuration("Columns are required".to_string()));
            }
            vec![format!(
                "ALTER TABLE {} ADD PRIMARY KEY ({})",
                answers.table()?,
                quoted_list(&columns)
            )]
        }
        ("comment", Edit) => {
            let object_kind = answers
                .text("object_kind")
                .or_else(|| {
                    request
                        .object_ref
                        .as_ref()
                        .map(|object| object.kind_id.as_str())
                })
                .unwrap_or("table");
            let (kind, _) = sql_kind(object_kind)
                .filter(|(kind, _)| *kind != "SCHEMA")
                .ok_or_else(|| {
                    ZqlzError::NotSupported(format!("DuckDB keeps no comment on a {object_kind}"))
                })?;
            let target = answers.target()?;
            let text = answers.text("text").map_or("NULL".to_string(), literal);
            vec![match answers.text("column") {
                Some(column) => {
                    format!("COMMENT ON COLUMN {target}.{} IS {text}", quote(column))
                }
                None => format!("COMMENT ON {kind} {target} IS {text}"),
            }]
        }
        ("analyze", Edit) => {
            let columns = answers.list("columns");
            let columns = if columns.is_empty() {
                String::new()
            } else {
                format!(" ({})", quoted_list(&columns))
            };
            vec![format!("ANALYZE {}{columns}", answers.table()?)]
        }

        ("database", Create) => {
            let mut statements = Vec::new();
            if answers.text("encryption_key").is_some() && !answers.flag("read_only") {
                // DuckDB writes encrypted files only with this extension's OpenSSL.
                statements.extend(load_extension("httpfs"));
            }
            statements.push(attach(&answers)?);
            statements
        }
        ("database", Edit) => vec![format!("USE {}", quote(answers.name()?))],
        ("database", Drop) => {
            answers.drop_statement(format!("DETACH DATABASE {}", quote(answers.name()?)))?
        }
        ("copy_database", Create) => {
            let from = answers.required("from", "From")?;
            let to = answers.required("to", "To")?;
            if from == to {
                return Err(ZqlzError::Configuration(
                    "Choose two different databases; attach the target first".to_string(),
                ));
            }
            let contents = answers
                .text("contents")
                .map(|contents| format!(" ({contents})"))
                .unwrap_or_default();
            vec![format!(
                "COPY FROM DATABASE {} TO {}{contents}",
                quote(from),
                quote(to)
            )]
        }
        ("export_database", Create) => {
            let mut options = vec![format!(
                "FORMAT {}",
                answers.text("format").unwrap_or("parquet")
            )];
            if let Some(compression) = answers.text("compression") {
                options.push(format!("COMPRESSION {compression}"));
            }
            options.extend(answers.copy_options());
            vec![format!(
                "EXPORT DATABASE {} TO {}{}",
                quote(answers.required("database", "Database")?),
                literal(answers.required("path", "Folder")?),
                bracketed(&options)
            )]
        }
        ("import_database", Create) => vec![format!(
            "IMPORT DATABASE {}",
            literal(answers.required("path", "Folder")?)
        )],
        ("checkpoint", Edit) => {
            let force = if answers.flag("force") { "FORCE " } else { "" };
            let mut statements = Vec::new();
            if answers.flag("vacuum") {
                statements.push("VACUUM ANALYZE".to_string());
            }
            statements.push(format!("{force}CHECKPOINT {}", quote(answers.name()?)));
            statements
        }

        ("import_file", Create) => {
            let kind = answers.text("as").unwrap_or("TABLE");
            vec![format!(
                "{} {} AS SELECT * FROM {}",
                answers.create(kind),
                answers.target()?,
                answers.file_source()?
            )]
        }
        ("copy_from", Create) => {
            let conflict = answers
                .text("conflict")
                .map(|conflict| format!("OR {conflict} "))
                .unwrap_or_default();
            let by_name = if answers.flag("by_name") {
                " BY NAME"
            } else {
                ""
            };
            vec![format!(
                "INSERT {conflict}INTO {}{by_name} SELECT * FROM {}",
                answers.table()?,
                answers.file_source()?
            )]
        }
        ("copy_to", Create) => {
            let source = match answers.text("query") {
                Some(query) => format!("({})", inner_sql(query)),
                None => answers
                    .table()
                    .map_err(|_| ZqlzError::Configuration("Query is required".to_string()))?,
            };
            let format = answers.text("format").unwrap_or("parquet");
            let mut options = vec![format!("FORMAT {format}")];
            if let Some(compression) = answers.text("compression") {
                options.push(format!("COMPRESSION {compression}"));
            }
            let partitions = answers.list("partition_by");
            if !partitions.is_empty() {
                options.push(format!("PARTITION_BY ({})", quoted_list(&partitions)));
            }
            options.extend(answers.text("existing").map(ToString::to_string));
            options.extend(answers.copy_options());
            let mut statements = Vec::new();
            if format == "xlsx" {
                // DuckDB loads the extension by itself for reading a file, not for writing one.
                statements.extend(load_extension("excel"));
            }
            statements.push(format!(
                "COPY {source} TO {}{}",
                literal(answers.required("path", "File")?),
                bracketed(&options)
            ));
            statements
        }

        ("extension", Create) => {
            let name = quote(answers.name()?);
            let force = if answers.flag("force") { "FORCE " } else { "" };
            let source = match (answers.text("address"), answers.text("repository")) {
                (Some(address), _) => format!(" FROM {}", literal(address)),
                (None, Some(repository)) => format!(" FROM {}", quote(repository)),
                (None, None) => String::new(),
            };
            let version = answers
                .text("version")
                .map(|version| format!(" VERSION {}", literal(version)))
                .unwrap_or_default();
            let mut statements = vec![format!("{force}INSTALL {name}{source}{version}")];
            if answers.flag("load") {
                statements.push(format!("LOAD {name}"));
            }
            statements
        }
        ("extension_load", Edit) => vec![format!("LOAD {}", quote(answers.name()?))],
        ("extension", Edit) => vec![if answers.flag("all") {
            "UPDATE EXTENSIONS".to_string()
        } else {
            format!("UPDATE EXTENSIONS ({})", quote(answers.name()?))
        }],
        ("secret", Create) => vec![create_secret(&answers)?],
        ("secret", Drop) => {
            answers.confirmed()?;
            let storage = request
                .object_ref
                .as_ref()
                .and_then(|object| object.signature.as_deref())
                .map(|storage| format!(" FROM {}", quote(storage)))
                .unwrap_or_default();
            vec![format!("DROP SECRET {}{storage}", quote(answers.name()?))]
        }
        ("setting", Edit) => {
            let scope = scope(&answers);
            vec![format!(
                "SET {scope}{} = {}",
                quote(answers.name()?),
                literal(answers.text("value").unwrap_or_default())
            )]
        }
        ("setting_reset", Edit) => {
            let scope = scope(&answers);
            vec![format!("RESET {scope}{}", quote(answers.name()?))]
        }
        ("variable", Create | Edit) => vec![format!(
            "SET VARIABLE {} = {}",
            quote(answers.name()?),
            inner_sql(answers.required("value", "Value")?)
        )],
        ("variable", Drop) => {
            answers.drop_statement(format!("RESET VARIABLE {}", quote(answers.name()?)))?
        }
        ("prepared_statement", Drop) => {
            answers.drop_statement(format!("DEALLOCATE {}", quote(answers.name()?)))?
        }
        ("logging", Edit) => vec![logging(&answers)?],

        (kind, Drop) if sql_kind(kind).is_some() => {
            let (sql_kind, _) = sql_kind(kind).unwrap_or_default();
            let target = if kind == "schema" {
                quote_path(answers.name()?)
            } else {
                answers.target()?
            };
            answers.drop_statement(format!("DROP {sql_kind} {target}"))?
        }
        (kind, mode) => {
            return Err(ZqlzError::NotSupported(format!(
                "DuckDB has no {mode:?} form for {kind}"
            )));
        }
    };
    Ok(statements)
}

fn scope(answers: &Answers) -> String {
    answers
        .text("scope")
        .map(|scope| format!("{scope} "))
        .unwrap_or_default()
}

fn load_extension(name: &str) -> [String; 2] {
    [format!("INSTALL {name}"), format!("LOAD {name}")]
}

fn create_index(answers: &Answers) -> Result<Vec<String>> {
    let columns = answers.list("columns");
    if columns.is_empty() {
        return Err(ZqlzError::Configuration("Columns are required".to_string()));
    }
    let table = answers.required("table", "Table")?;
    let name = quote(answers.name()?);
    let method = answers.text("method").filter(|method| *method != "ART");

    let mut statements = Vec::new();
    match method {
        Some("HNSW") => statements.extend(load_extension("vss")),
        Some("RTREE") => statements.extend(load_extension("spatial")),
        _ => {}
    }
    if answers.flag("persist") {
        statements.push("SET hnsw_enable_experimental_persistence = true".to_string());
    }

    let unique = if answers.flag("unique") {
        "UNIQUE "
    } else {
        ""
    };
    let exists = if answers.flag("if_not_exists") {
        "IF NOT EXISTS "
    } else {
        ""
    };
    let using = method
        .map(|method| format!(" USING {method}"))
        .unwrap_or_default();
    let mut options: Vec<String> = answers
        .text("metric")
        .filter(|_| method == Some("HNSW"))
        .map(|metric| format!("metric = {}", literal(metric)))
        .into_iter()
        .collect();
    options.extend(
        answers
            .pairs("options")
            .iter()
            .map(|(key, value)| format!("{key} = {}", option_value(value))),
    );
    let options = if options.is_empty() {
        String::new()
    } else {
        format!(" WITH{}", bracketed(&options))
    };
    let columns: Vec<String> = columns
        .iter()
        .map(|column| column_or_expression(column))
        .collect();
    statements.push(format!(
        "CREATE {unique}INDEX {exists}{name} ON {}{using} ({}){options}",
        quote_path(table),
        columns.join(", ")
    ));
    // An index lives in its table's schema.
    let mut path = split_path(table);
    path.pop();
    let schema = join_path(path.iter().map(String::as_str));
    statements.extend(answers.comment("INDEX", &qualified(Some(&schema), answers.name()?)));
    Ok(statements)
}

fn change_column(answers: &Answers) -> Result<Vec<String>> {
    let table = answers.table()?;
    let column = column_path(answers.required("column", "Column")?, answers.text("field"));
    let alter = format!("ALTER TABLE {table} ALTER COLUMN {column}");
    let mut statements = Vec::new();
    if let Some(data_type) = answers.text("type") {
        let using = answers
            .text("using")
            .map(|using| format!(" USING {}", inner_sql(using)))
            .unwrap_or_default();
        statements.push(format!("{alter} SET DATA TYPE {data_type}{using}"));
    }
    match answers.text("default_action") {
        Some("set") => statements.push(format!(
            "{alter} SET DEFAULT {}",
            inner_sql(answers.required("default", "New Default")?)
        )),
        Some("drop") => statements.push(format!("{alter} DROP DEFAULT")),
        _ => {}
    }
    match answers.text("nullable") {
        Some("yes") => statements.push(format!("{alter} DROP NOT NULL")),
        Some("no") => statements.push(format!("{alter} SET NOT NULL")),
        _ => {}
    }
    if let Some(new_name) = answers.text("new_name") {
        statements.push(format!(
            "ALTER TABLE {table} RENAME COLUMN {column} TO {}",
            quote(new_name)
        ));
    }
    if statements.is_empty() {
        return Err(ZqlzError::Configuration("Nothing was changed".to_string()));
    }
    Ok(statements)
}

fn attach(answers: &Answers) -> Result<String> {
    let mut options = Vec::new();
    if let Some(database_type) = answers.text("type") {
        options.push(format!("TYPE {database_type}"));
    }
    if answers.flag("read_only") {
        options.push("READ_ONLY".to_string());
    }
    for (option, id) in [
        ("ENCRYPTION_KEY", "encryption_key"),
        ("STORAGE_VERSION", "storage_version"),
    ] {
        if let Some(value) = answers.text(id) {
            options.push(format!("{option} {}", literal(value)));
        }
    }
    options.extend(answers.copy_options());
    let name = answers
        .text("name")
        .map(|name| format!(" AS {}", quote(name)))
        .unwrap_or_default();
    Ok(format!(
        "ATTACH {}{name}{}",
        literal(answers.required("path", "Path or Address")?),
        bracketed(&options)
    ))
}

fn create_secret(answers: &Answers) -> Result<String> {
    let mut options = vec![format!("TYPE {}", answers.required("type", "Type")?)];
    if let Some(provider) = answers.text("provider") {
        options.push(format!("PROVIDER {provider}"));
    }
    let token = match answers.text("type") {
        Some("http") => "BEARER_TOKEN",
        _ => "TOKEN",
    };
    for (option, id) in [
        ("KEY_ID", "key_id"),
        ("SECRET", "secret"),
        ("SESSION_TOKEN", "session_token"),
        (token, "token"),
        ("CONNECTION_STRING", "connection_string"),
        ("USER", "user"),
        ("PASSWORD", "password"),
        ("REGION", "region"),
        ("ENDPOINT", "endpoint"),
    ] {
        if let Some(value) = answers.text(id) {
            options.push(format!("{option} {}", literal(value)));
        }
    }
    let scope = answers.list("scope");
    if !scope.is_empty() {
        options.push(format!("SCOPE [{}]", literal_list(&scope)));
    }
    options.extend(answers.copy_options());

    let replace = if answers.flag("or_replace") {
        "OR REPLACE "
    } else {
        ""
    };
    let persistent = if answers.flag("persistent") {
        "PERSISTENT "
    } else {
        ""
    };
    let name = answers
        .text("name")
        .map(|name| format!(" {}", quote(name)))
        .unwrap_or_default();
    Ok(format!(
        "CREATE {replace}{persistent}SECRET{name}{}",
        bracketed(&options)
    ))
}

fn logging(answers: &Answers) -> Result<String> {
    match answers.text("action") {
        Some("disable") => return Ok("CALL disable_logging()".to_string()),
        Some("clear") => return Ok("CALL truncate_duckdb_logs()".to_string()),
        _ => {}
    }
    let mut arguments = Vec::new();
    let types = answers.list("types");
    if !types.is_empty() {
        arguments.push(format!("[{}]", literal_list(&types)));
    }
    if let Some(level) = answers.text("level") {
        arguments.push(format!("level := {}", literal(level)));
    }
    let storage = answers.text("storage").unwrap_or("memory");
    arguments.push(format!("storage := {}", literal(storage)));
    if storage == "file" {
        arguments.push(format!(
            "storage_config := {{'path': {}}}",
            literal(answers.required("path", "Folder for Files")?)
        ));
    }
    Ok(format!("CALL enable_logging({})", arguments.join(", ")))
}
