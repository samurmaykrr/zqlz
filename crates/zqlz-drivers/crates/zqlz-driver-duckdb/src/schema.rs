//! DuckDB schema introspection.
//!
//! Structured introspection (tables, columns, indexes, foreign keys, ...) is
//! delegated to the shared `zqlz-schema-engine` via [`DuckDbCatalog`]. The
//! objects panel is in `panel`, its forms in `forms`.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use zqlz_core::{
    AutoIncrementRules, CatalogCapabilities, CatalogSource, ColumnInfo, ConstraintInfo,
    DatabaseObject, Dependency, ForeignKeyInfo, FunctionInfo, IndexInfo, NamespaceModel,
    ObjectFormDdlRequest, ObjectFormSpec, ObjectFormSpecRequest, ObjectKindSupport, ObjectType,
    ObjectsPanelData, ObjectsPanelManifest, ParameterInfo, ParameterMode, PrimaryKeyInfo,
    ProcedureInfo, QueryResult, RawColumnRow, RawConstraintRow, RawDatabaseRow, RawDependencyRow,
    RawForeignKeyRow, RawIdentity, RawIndexRow, RawRelationRow, RawRoutineRow, RawSchemaRow,
    RawSequenceRow, RawTriggerRow, RawTypeRow, RelationRef, Result, Row, SchemaInfo,
    SchemaIntrospection, SequenceInfo, TableDetails, TableInfo, TableType, TriggerInfo, TypeInfo,
    Value, ViewInfo, ZqlzError,
};

use crate::connection::{DuckDbConnection, Session};
use crate::driver::OBJECT_KINDS;
use crate::names::{self, Namespace, literal, qualified, quote};

/// Reads named cells of a catalog query.
pub(crate) trait Cells {
    fn text(&self, name: &str) -> Option<String>;
    fn int(&self, name: &str) -> Option<i64>;
    fn flag(&self, name: &str) -> bool;
    fn list(&self, name: &str) -> Vec<String>;
}

impl Cells for Row {
    fn text(&self, name: &str) -> Option<String> {
        self.get_by_name(name)?.as_str().map(ToString::to_string)
    }

    fn int(&self, name: &str) -> Option<i64> {
        self.get_by_name(name)?.as_i64()
    }

    fn flag(&self, name: &str) -> bool {
        matches!(self.get_by_name(name), Some(Value::Bool(true)))
    }

    fn list(&self, name: &str) -> Vec<String> {
        match self.get_by_name(name) {
            Some(Value::Array(items)) => items
                .iter()
                .map(|item| match item {
                    Value::Null => String::new(),
                    item => item.to_string(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }
}

impl DuckDbConnection {
    /// The namespaces a listing covers: the one asked for, or all of them.
    fn listed_namespaces(&self, schema: Option<&str>) -> Result<Vec<String>> {
        match schema {
            Some(schema) => Ok(vec![schema.to_string()]),
            None => Ok(self
                .session
                .namespaces()?
                .into_iter()
                .map(|namespace| namespace.id)
                .collect()),
        }
    }

    /// `schema` and `name` as the catalog has them. A name it does not have is passed on, so
    /// the engine reports it missing.
    fn relation(&self, schema: Option<&str>, name: &str) -> Result<(Option<String>, String)> {
        Ok(match self.locate_relation(schema, name)? {
            Some((namespace, name)) => (Some(namespace.id), name),
            None => (schema.map(ToString::to_string), name.to_string()),
        })
    }
}

#[async_trait]
impl SchemaIntrospection for DuckDbConnection {
    fn object_kind_support(&self) -> Option<ObjectKindSupport> {
        Some(OBJECT_KINDS)
    }

    fn default_schema_name(&self) -> Option<String> {
        Some("main".to_string())
    }

    // ---- structured introspection: delegated to the shared engine ----

    async fn list_databases(&self) -> Result<Vec<zqlz_core::DatabaseInfo>> {
        self.schema_engine.list_databases().await
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        self.schema_engine.list_schemas().await
    }

    /// Without a schema, every schema is listed, those of attached databases included;
    /// names outside `main` come back as `schema.name`, like PostgreSQL's.
    async fn list_tables(&self, schema: Option<&str>) -> Result<Vec<TableInfo>> {
        let mut tables = Vec::new();
        for namespace in self.listed_namespaces(schema)? {
            for mut table in self.schema_engine.list_tables(Some(&namespace)).await? {
                if schema.is_none() {
                    table.name = qualify_outside_main(&namespace, table.name);
                }
                tables.push(table);
            }
        }
        Ok(tables)
    }

    async fn list_views(&self, schema: Option<&str>) -> Result<Vec<ViewInfo>> {
        let mut views = Vec::new();
        for namespace in self.listed_namespaces(schema)? {
            for mut view in self.schema_engine.list_views(Some(&namespace)).await? {
                if schema.is_none() {
                    view.name = qualify_outside_main(&namespace, view.name);
                }
                views.push(view);
            }
        }
        Ok(views)
    }

    async fn get_table(&self, schema: Option<&str>, name: &str) -> Result<TableDetails> {
        let (schema, name) = self.relation(schema, name)?;
        self.schema_engine.get_table(schema.as_deref(), &name).await
    }

    async fn get_columns(&self, schema: Option<&str>, table: &str) -> Result<Vec<ColumnInfo>> {
        let (schema, table) = self.relation(schema, table)?;
        self.schema_engine
            .get_columns(schema.as_deref(), &table)
            .await
    }

    async fn list_all_columns(
        &self,
        schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<ColumnInfo>>>> {
        self.schema_engine.list_all_columns(schema).await
    }

    async fn list_all_foreign_keys(
        &self,
        schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<ForeignKeyInfo>>>> {
        self.schema_engine.list_all_foreign_keys(schema).await
    }

    async fn get_indexes(&self, schema: Option<&str>, table: &str) -> Result<Vec<IndexInfo>> {
        let (schema, table) = self.relation(schema, table)?;
        self.schema_engine
            .get_indexes(schema.as_deref(), &table)
            .await
    }

    async fn get_foreign_keys(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<ForeignKeyInfo>> {
        let (schema, table) = self.relation(schema, table)?;
        self.schema_engine
            .get_foreign_keys(schema.as_deref(), &table)
            .await
    }

    async fn get_primary_key(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Option<PrimaryKeyInfo>> {
        let (schema, table) = self.relation(schema, table)?;
        self.schema_engine
            .get_primary_key(schema.as_deref(), &table)
            .await
    }

    async fn get_constraints(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<ConstraintInfo>> {
        let (schema, table) = self.relation(schema, table)?;
        self.schema_engine
            .get_constraints(schema.as_deref(), &table)
            .await
    }

    /// Macros, one entry for each overload.
    async fn list_functions(&self, schema: Option<&str>) -> Result<Vec<FunctionInfo>> {
        let mut functions = Vec::new();
        for namespace in self.listed_namespaces(schema)? {
            for overloads in self.catalog().macros(Some(&namespace))? {
                let definition = overloads.create_sql();
                functions.extend(overloads.signatures.iter().map(|overload| {
                    FunctionInfo {
                        schema: Some(overloads.namespace.clone()),
                        name: overloads.name.clone(),
                        language: "sql".to_string(),
                        return_type: if overloads.is_table { "TABLE" } else { "" }.to_string(),
                        parameters: overload
                            .parameters
                            .iter()
                            .enumerate()
                            .map(|(index, (name, data_type))| ParameterInfo {
                                name: Some(name.clone()),
                                data_type: data_type.clone(),
                                mode: ParameterMode::In,
                                default_value: None,
                                ordinal: index + 1,
                            })
                            .collect(),
                        definition: Some(definition.clone()),
                        owner: None,
                        comment: overloads.comment.clone(),
                    }
                }));
            }
        }
        Ok(functions)
    }

    async fn list_procedures(&self, schema: Option<&str>) -> Result<Vec<ProcedureInfo>> {
        self.schema_engine.list_procedures(schema).await
    }

    async fn list_triggers(
        &self,
        schema: Option<&str>,
        table: Option<&str>,
    ) -> Result<Vec<TriggerInfo>> {
        if let Some(table) = table {
            let (schema, table) = self.relation(schema, table)?;
            return self
                .schema_engine
                .list_triggers(schema.as_deref(), Some(&table))
                .await;
        }
        let mut triggers = Vec::new();
        for namespace in self.listed_namespaces(schema)? {
            triggers.extend(
                self.schema_engine
                    .list_triggers(Some(&namespace), None)
                    .await?,
            );
        }
        Ok(triggers)
    }

    async fn list_sequences(&self, schema: Option<&str>) -> Result<Vec<SequenceInfo>> {
        let mut sequences = Vec::new();
        for namespace in self.listed_namespaces(schema)? {
            sequences.extend(self.schema_engine.list_sequences(Some(&namespace)).await?);
        }
        Ok(sequences)
    }

    async fn list_types(&self, schema: Option<&str>) -> Result<Vec<TypeInfo>> {
        let mut types = Vec::new();
        for namespace in self.listed_namespaces(schema)? {
            types.extend(self.schema_engine.list_types(Some(&namespace)).await?);
        }
        Ok(types)
    }

    async fn get_dependencies(&self, object: &DatabaseObject) -> Result<Vec<Dependency>> {
        self.schema_engine.get_dependencies(object).await
    }

    // ---- DuckDB-specific presentation: kept in the driver ----

    async fn list_objects_panel_data_for_kind(
        &self,
        schema: Option<&str>,
        kind_id: &str,
    ) -> Result<ObjectsPanelData> {
        crate::panel::data(&self.session, schema, kind_id)
    }

    async fn list_objects_panel_manifest(
        &self,
        _schema: Option<&str>,
    ) -> Result<ObjectsPanelManifest> {
        Ok(crate::panel::manifest())
    }

    async fn object_form_spec(
        &self,
        request: &ObjectFormSpecRequest,
    ) -> Result<Option<ObjectFormSpec>> {
        crate::forms::spec(&self.session, request)
    }

    async fn generate_object_form_ddl(
        &self,
        request: &ObjectFormDdlRequest,
    ) -> Result<Vec<String>> {
        crate::forms::ddl(request)
    }

    /// The statements that build the object again. For a table that includes its indexes,
    /// comments and triggers.
    async fn generate_ddl(&self, object: &DatabaseObject) -> Result<String> {
        let relation = match object.object_type {
            ObjectType::Table | ObjectType::View => {
                self.locate_relation(object.schema.as_deref(), &object.name)?
            }
            _ => None,
        };
        let (schema, name) = match relation {
            Some((namespace, name)) => (Some(namespace.id), name),
            None => (object.schema.clone(), object.name.clone()),
        };
        self.catalog()
            .ddl(&DatabaseObject {
                schema,
                name,
                ..object.clone()
            })
            .map(|statements| format!("{};\n", statements.join(";\n\n")))
    }

    async fn generate_column_sequence_ddl(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<String>> {
        let (schema, table) = self.relation(schema, table)?;
        self.catalog().column_sequences(schema.as_deref(), &table)
    }

    async fn generate_table_trigger_ddl(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<String>> {
        let (schema, table) = self.relation(schema, table)?;
        let triggers = self
            .catalog()
            .fetch_triggers(schema.as_deref(), Some(&table))
            .await?;
        Ok(triggers
            .into_iter()
            .filter_map(|trigger| trigger.definition)
            .collect())
    }
}

fn qualify_outside_main(schema: &str, name: String) -> String {
    if schema == "main" {
        name
    } else {
        format!("{schema}.{name}")
    }
}

/// DuckDB implementation of the raw-catalog port.
///
/// The schema it is asked for is a namespace as [`crate::names`] writes them. Catalog rows are
/// matched by the schema's id, because nested schemas and attached databases repeat names.
pub struct DuckDbCatalog {
    session: Arc<Session>,
    capabilities: CatalogCapabilities,
}

/// The overloads of one macro.
pub(crate) struct Macro {
    pub namespace: String,
    pub name: String,
    pub is_table: bool,
    pub comment: Option<String>,
    pub signatures: Vec<MacroSignature>,
}

pub(crate) struct MacroSignature {
    /// Name and type; the type is empty when the macro does not declare one.
    pub parameters: Vec<(String, String)>,
    pub body: String,
}

impl MacroSignature {
    pub fn parameter_list(&self) -> String {
        self.parameters
            .iter()
            .map(|(name, data_type)| {
                format!("{} {data_type}", quote_if_needed(name))
                    .trim_end()
                    .to_string()
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl Macro {
    /// `(a, b) AS a + b, (a) AS a`: what follows the name in `CREATE MACRO`.
    pub fn overloads(&self) -> String {
        self.signatures
            .iter()
            .map(|signature| {
                let parameters = signature.parameter_list();
                if self.is_table {
                    format!("({parameters}) AS TABLE ({})", signature.body)
                } else {
                    format!("({parameters}) AS ({})", signature.body)
                }
            })
            .collect::<Vec<_>>()
            .join(",\n")
    }

    fn create_sql(&self) -> String {
        // The catalog drops them, and a macro created again without them breaks its callers.
        let warning = if self
            .signatures
            .iter()
            .any(|signature| !signature.parameters.is_empty())
        {
            "-- DuckDB does not report the default values of a macro's parameters.\n"
        } else {
            ""
        };
        format!(
            "{warning}CREATE OR REPLACE MACRO {}{}",
            qualified(Some(&self.namespace), &self.name),
            self.overloads()
        )
    }
}

fn quote_if_needed(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain { name.to_string() } else { quote(name) }
}

impl DuckDbConnection {
    pub(crate) fn catalog(&self) -> DuckDbCatalog {
        DuckDbCatalog::new(self.session.clone())
    }
}

impl DuckDbCatalog {
    pub(crate) fn new(session: Arc<Session>) -> Self {
        Self {
            session,
            capabilities: CatalogCapabilities {
                driver_id: "duckdb".to_string(),
                server_version: None,
                namespaces: NamespaceModel::DatabasesAndSchemas {
                    default_schema: "main".to_string(),
                },
                objects: OBJECT_KINDS,
                auto_increment: AutoIncrementRules {
                    default_markers: vec!["nextval(".to_string()],
                    integer_primary_key: false,
                },
                stored_source: Vec::new(),
                deferrable_constraints: false,
                panel_extras: Vec::new(),
            },
        }
    }

    fn namespace(&self, schema: Option<&str>) -> Result<Option<Namespace>> {
        let namespaces = self.session.namespaces()?;
        Ok(names::find_namespace(&namespaces, schema, self.session.home()).cloned())
    }

    /// Runs a catalog query whose first two parameters pick the schema: its database's name and
    /// its id. A schema that does not exist has no rows.
    fn query_schema(
        &self,
        schema: Option<&str>,
        sql: &str,
        more: &[&str],
    ) -> Result<(Namespace, QueryResult)> {
        let namespace = self.namespace(schema)?.unwrap_or_else(|| Namespace {
            id: schema.unwrap_or("main").to_string(),
            database: String::new(),
            schema_oid: -1,
            schema: String::new(),
            comment: None,
            home: false,
        });
        let mut params = vec![
            Value::String(namespace.database.clone()),
            Value::Int64(namespace.schema_oid),
        ];
        params.extend(more.iter().map(|text| Value::String(text.to_string())));
        let result = self.session.query(sql, &params)?;
        Ok((namespace, result))
    }

    fn columns(
        &self,
        schema: Option<&str>,
        table: Option<&str>,
    ) -> Result<HashMap<String, Vec<RawColumnRow>>> {
        let (_, result) = self.query_schema(
            schema,
            "SELECT c.table_name, c.column_name, c.column_index, c.data_type, c.is_nullable,
                    c.column_default, c.comment, c.is_generated, c.generation_expression,
                    c.numeric_precision, c.numeric_scale,
                    list_position(k.constraint_column_names, c.column_name)::BIGINT AS key_position
             FROM duckdb_columns() c
             LEFT JOIN duckdb_constraints() k
               ON k.constraint_type = 'PRIMARY KEY'
              AND k.database_name = c.database_name
              AND k.table_oid = c.table_oid
             WHERE c.database_name = ?1 AND c.schema_oid = ?2 AND (?3 = '' OR c.table_name = ?3)
             ORDER BY c.table_name, c.column_index",
            &[table.unwrap_or("")],
        )?;
        let mut columns: HashMap<String, Vec<RawColumnRow>> = HashMap::new();
        for row in &result.rows {
            let Some(table) = row.text("table_name") else {
                continue;
            };
            let data_type = row.text("data_type").unwrap_or_default();
            let is_generated = row.flag("is_generated");
            let is_decimal = data_type.starts_with("DECIMAL");
            let number = |name: &str| {
                row.int(name)
                    .filter(|_| is_decimal)
                    .and_then(|number| i32::try_from(number).ok())
            };
            columns.entry(table).or_default().push(RawColumnRow {
                name: row.text("column_name").unwrap_or_default(),
                ordinal: row.int("column_index").unwrap_or(0),
                is_nullable: row.flag("is_nullable"),
                // The catalog repeats a generated column's expression as its default.
                default_value: row.text("column_default").filter(|_| !is_generated),
                precision: number("numeric_precision"),
                scale: number("numeric_scale"),
                identity: RawIdentity::Unknown,
                primary_key_ordinal: row.int("key_position").filter(|position| *position > 0),
                enum_values: enum_labels(&data_type),
                comment: row.text("comment"),
                generation_expression: row.text("generation_expression").filter(|_| is_generated),
                data_type,
                ..Default::default()
            });
        }
        Ok(columns)
    }

    fn foreign_keys(
        &self,
        schema: Option<&str>,
        table: Option<&str>,
    ) -> Result<HashMap<String, Vec<RawForeignKeyRow>>> {
        let (namespace, result) = self.query_schema(
            schema,
            "SELECT table_name, constraint_name, constraint_column_names, referenced_table,
                    referenced_column_names
             FROM duckdb_constraints()
             WHERE constraint_type = 'FOREIGN KEY'
               AND database_name = ?1 AND schema_oid = ?2 AND (?3 = '' OR table_name = ?3)
             ORDER BY table_name, constraint_index",
            &[table.unwrap_or("")],
        )?;
        let mut keys: HashMap<String, Vec<RawForeignKeyRow>> = HashMap::new();
        for row in &result.rows {
            let Some(table) = row.text("table_name") else {
                continue;
            };
            keys.entry(table).or_default().push(RawForeignKeyRow {
                name: row.text("constraint_name").unwrap_or_default(),
                columns: row.list("constraint_column_names"),
                // A key cannot leave its schema, and has no action but refusing the change.
                referenced_schema: Some(namespace.id.clone()),
                referenced_table: row.text("referenced_table").unwrap_or_default(),
                referenced_columns: row.list("referenced_column_names"),
                ..Default::default()
            });
        }
        Ok(keys)
    }

    pub(crate) fn macros(&self, schema: Option<&str>) -> Result<Vec<Macro>> {
        let Some(namespace) = self.namespace(schema)? else {
            return Ok(Vec::new());
        };
        // This listing has no schema id, so a nested schema is told apart only by its own name.
        let result = self.session.query(
            "SELECT function_name, function_type, function_oid, parameters, parameter_types,
                    macro_definition, comment
             FROM duckdb_functions()
             WHERE NOT internal AND function_type IN ('macro', 'table_macro')
               AND database_name = ? AND schema_name = ?
             ORDER BY function_name, function_oid, len(parameters)",
            &[
                Value::String(namespace.database.clone()),
                Value::String(namespace.schema.clone()),
            ],
        )?;
        let mut macros: Vec<(Option<i64>, Macro)> = Vec::new();
        for row in &result.rows {
            let oid = row.int("function_oid");
            let mut types = row.list("parameter_types").into_iter();
            let signature = MacroSignature {
                parameters: row
                    .list("parameters")
                    .into_iter()
                    .map(|name| (name, types.next().unwrap_or_default()))
                    .collect(),
                body: row.text("macro_definition").unwrap_or_default(),
            };
            match macros.last_mut() {
                Some((last, overloaded)) if *last == oid => overloaded.signatures.push(signature),
                _ => macros.push((
                    oid,
                    Macro {
                        namespace: namespace.id.clone(),
                        name: row.text("function_name").unwrap_or_default(),
                        is_table: row.text("function_type").as_deref() == Some("table_macro"),
                        comment: row.text("comment"),
                        signatures: vec![signature],
                    },
                )),
            }
        }
        Ok(macros.into_iter().map(|(_, found)| found).collect())
    }

    /// `CREATE SEQUENCE` for every sequence the table's defaults call.
    fn column_sequences(&self, schema: Option<&str>, table: &str) -> Result<Vec<String>> {
        let (namespace, result) = self.query_schema(
            schema,
            "SELECT DISTINCT s.sequence_name, s.sql
             FROM duckdb_dependencies() d
             JOIN duckdb_sequences() s ON s.sequence_oid = d.objid
             JOIN duckdb_tables() t ON t.table_oid = d.refobjid
             WHERE t.database_name = ?1 AND t.schema_oid = ?2 AND t.table_name = ?3
               AND s.database_name = ?1 AND s.schema_oid = ?2",
            &[table],
        )?;
        Ok(result
            .rows
            .iter()
            .filter_map(|row| {
                let sql = row.text("sql")?;
                rename_in_create(
                    &sql,
                    "SEQUENCE",
                    &qualified(Some(&namespace.id), &row.text("sequence_name")?),
                )
            })
            .collect())
    }

    /// The statements that build `object` again, without their semicolons.
    fn ddl(&self, object: &DatabaseObject) -> Result<Vec<String>> {
        let schema = object.schema.as_deref();
        let name = object.name.as_str();
        let missing =
            || ZqlzError::NotFound(format!("{:?} '{name}' not found", object.object_type));
        let single = |sql: &str, more: &[&str]| -> Result<(Namespace, Row)> {
            let (namespace, result) = self.query_schema(schema, sql, more)?;
            let row = result.rows.into_iter().next().ok_or_else(missing)?;
            Ok((namespace, row))
        };
        let comment = |kind: &str, target: &str, row: &Row| {
            row.text("comment")
                .map(|text| format!("COMMENT ON {kind} {target} IS {}", literal(&text)))
        };
        let created = |namespace: &Namespace, row: &Row, kind: &str| {
            let target = qualified(Some(&namespace.id), name);
            let sql = row.text("sql").ok_or_else(missing)?;
            let create = rename_in_create(&sql, kind, &target).unwrap_or(sql);
            Ok::<_, ZqlzError>((target, create))
        };

        match object.object_type {
            ObjectType::Table => {
                let (namespace, row) = single(
                    "SELECT sql, comment FROM duckdb_tables()
                     WHERE database_name = ?1 AND schema_oid = ?2 AND table_name = ?3",
                    &[name],
                )?;
                let (target, create) = created(&namespace, &row, "TABLE")?;
                let mut statements = vec![one_column_per_line(&create)];
                statements.extend(comment("TABLE", &target, &row));
                let columns = self
                    .columns(Some(&namespace.id), Some(name))?
                    .remove(name)
                    .unwrap_or_default();
                statements.extend(columns.iter().filter_map(|column| {
                    let text = column.comment.as_ref()?;
                    Some(format!(
                        "COMMENT ON COLUMN {target}.{} IS {}",
                        quote(&column.name),
                        literal(text)
                    ))
                }));
                let more = "SELECT sql FROM (
                        SELECT database_name, schema_oid, table_name, 1 AS part, index_name AS name, sql
                        FROM duckdb_indexes()
                        UNION ALL
                        SELECT database_name, schema_oid, table_name, 2, trigger_name, sql
                        FROM duckdb_triggers()
                     )
                     WHERE database_name = ?1 AND schema_oid = ?2 AND table_name = ?3
                     ORDER BY part, name";
                let (_, result) = self.query_schema(Some(&namespace.id), more, &[name])?;
                statements.extend(
                    result.rows.iter().filter_map(|row| {
                        row.text("sql").map(|sql| trim_statement(&sql).to_string())
                    }),
                );
                Ok(statements)
            }
            ObjectType::View => {
                let (namespace, row) = single(
                    "SELECT sql, comment FROM duckdb_views()
                     WHERE database_name = ?1 AND schema_oid = ?2 AND view_name = ?3",
                    &[name],
                )?;
                let (target, create) = created(&namespace, &row, "VIEW")?;
                Ok([Some(create), comment("VIEW", &target, &row)]
                    .into_iter()
                    .flatten()
                    .collect())
            }
            ObjectType::Sequence => {
                let (namespace, row) = single(
                    "SELECT sql, comment FROM duckdb_sequences()
                     WHERE database_name = ?1 AND schema_oid = ?2 AND sequence_name = ?3",
                    &[name],
                )?;
                let (target, create) = created(&namespace, &row, "SEQUENCE")?;
                Ok([Some(create), comment("SEQUENCE", &target, &row)]
                    .into_iter()
                    .flatten()
                    .collect())
            }
            ObjectType::Index => {
                let (namespace, row) = single(
                    "SELECT sql, comment FROM duckdb_indexes()
                     WHERE database_name = ?1 AND schema_oid = ?2 AND index_name = ?3",
                    &[name],
                )?;
                let sql = row.text("sql").ok_or_else(missing)?;
                let target = qualified(Some(&namespace.id), name);
                Ok([
                    Some(trim_statement(&sql).to_string()),
                    comment("INDEX", &target, &row),
                ]
                .into_iter()
                .flatten()
                .collect())
            }
            ObjectType::Trigger => {
                // Two tables of a schema can each have a trigger of this name.
                let (_, row) = single(
                    "SELECT sql FROM duckdb_triggers()
                     WHERE database_name = ?1 AND schema_oid = ?2 AND trigger_name = ?3
                       AND (?4 = '' OR table_name = ?4)",
                    &[name, object.signature.as_deref().unwrap_or("")],
                )?;
                let sql = row.text("sql").ok_or_else(missing)?;
                Ok(vec![trim_statement(&sql).to_string()])
            }
            ObjectType::Function => {
                let found = self
                    .macros(schema)?
                    .into_iter()
                    .find(|found| found.name.eq_ignore_ascii_case(name))
                    .ok_or_else(missing)?;
                let mut statements = vec![found.create_sql()];
                if let Some(text) = &found.comment {
                    statements.push(format!(
                        "COMMENT ON MACRO {}{} IS {}",
                        if found.is_table { "TABLE " } else { "" },
                        qualified(Some(&found.namespace), &found.name),
                        literal(text)
                    ));
                }
                Ok(statements)
            }
            ObjectType::Type => {
                let namespace = self.namespace(schema)?.ok_or_else(missing)?;
                let found = self
                    .types(&namespace)?
                    .into_iter()
                    .find(|found| found.name.eq_ignore_ascii_case(name))
                    .ok_or_else(missing)?;
                let target = qualified(Some(&namespace.id), &found.name);
                let definition = found.definition.ok_or_else(|| {
                    ZqlzError::NotSupported(format!(
                        "DuckDB does not report how the type '{name}' was defined"
                    ))
                })?;
                let mut statements = vec![format!("CREATE TYPE {target} AS {definition}")];
                if let Some(text) = &found.comment {
                    statements.push(format!("COMMENT ON TYPE {target} IS {}", literal(text)));
                }
                Ok(statements)
            }
            ObjectType::Schema => Ok(vec![format!("CREATE SCHEMA {}", names::quote_path(name))]),
            _ => Err(ZqlzError::NotSupported(format!(
                "DuckDB has no definition for {:?}",
                object.object_type
            ))),
        }
    }

    fn types(&self, namespace: &Namespace) -> Result<Vec<RawTypeRow>> {
        let result = self.session.query(
            "SELECT type_name, logical_type, labels, comment FROM duckdb_types()
             WHERE NOT internal AND database_name = ? AND schema_oid = ?
             ORDER BY type_name",
            &[
                Value::String(namespace.database.clone()),
                Value::Int64(namespace.schema_oid),
            ],
        )?;
        result
            .rows
            .iter()
            .map(|row| {
                let name = row.text("type_name").unwrap_or_default();
                let logical_type = row.text("logical_type").unwrap_or_default();
                let is_enum = logical_type == "ENUM";
                let labels = is_enum.then(|| row.list("labels"));
                let definition = match &labels {
                    Some(labels) => Some(enum_type(labels)),
                    None => self.type_definition(namespace, &name),
                };
                Ok(RawTypeRow {
                    kind: match logical_type.as_str() {
                        "ENUM" => "ENUM",
                        "STRUCT" | "UNION" => "COMPOSITE",
                        // A name for another type, which is what a domain without a check is.
                        _ => "DOMAIN",
                    }
                    .to_string(),
                    schema: Some(namespace.id.clone()),
                    values: labels,
                    definition,
                    owner: None,
                    comment: row.text("comment"),
                    name,
                })
            })
            .collect()
    }

    /// The catalog has no definition for a type that is not an enum, but describing a value of
    /// it spells the type out.
    fn type_definition(&self, namespace: &Namespace, name: &str) -> Option<String> {
        let database = if namespace.home {
            format!("{}.", quote(&namespace.database))
        } else {
            String::new()
        };
        let described = self
            .session
            .query(
                &format!(
                    "SELECT column_type FROM (DESCRIBE SELECT NULL::{database}{} AS value)",
                    qualified(Some(&namespace.id), name)
                ),
                &[],
            )
            .ok()?;
        described
            .rows
            .first()?
            .text("column_type")
            .filter(|described| !described.eq_ignore_ascii_case(name))
    }
}

fn enum_type(labels: &[String]) -> String {
    format!(
        "ENUM ({})",
        labels
            .iter()
            .map(|label| literal(label))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// The labels in `ENUM('a', 'b')`, the way the catalog writes an enum column's type.
fn enum_labels(data_type: &str) -> Option<Vec<String>> {
    let list = data_type.strip_prefix("ENUM(")?.strip_suffix(')')?;
    let mut labels = Vec::new();
    let mut chars = list.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\'' {
            continue;
        }
        let mut label = String::new();
        while let Some(c) = chars.next() {
            if c != '\'' {
                label.push(c);
            } else if chars.peek() == Some(&'\'') {
                label.push('\'');
                chars.next();
            } else {
                break;
            }
        }
        labels.push(label);
    }
    Some(labels)
}

fn trim_statement(sql: &str) -> &str {
    sql.trim().trim_end_matches(';').trim_end()
}

/// `sql` with the name after `CREATE … kind` replaced. The catalog leaves a view's or
/// sequence's schema out, and never names an attached database.
fn rename_in_create(sql: &str, kind: &str, name: &str) -> Option<String> {
    let sql = trim_statement(sql);
    let after_kind = sql.find(&format!("{kind} "))? + kind.len() + 1;
    let mut quoted = false;
    let end = sql[after_kind..]
        .char_indices()
        .find(|(_, c)| {
            if *c == '"' {
                quoted = !quoted;
            }
            !quoted && (c.is_whitespace() || *c == '(')
        })
        .map_or(sql.len(), |(index, _)| after_kind + index);
    Some(format!("{}{name}{}", &sql[..after_kind], &sql[end..]))
}

/// Breaks a `CREATE TABLE` the catalog wrote on one line after each column and constraint.
fn one_column_per_line(sql: &str) -> String {
    let mut formatted = String::with_capacity(sql.len() + 64);
    let mut depth = 0usize;
    let mut quote = None;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(open), c) if c == open => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => {
                depth += 1;
                if depth == 1 {
                    formatted.push_str(if formatted.ends_with(' ') {
                        "(\n    "
                    } else {
                        " (\n    "
                    });
                    continue;
                }
            }
            (None, ')') => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    formatted.push('\n');
                }
            }
            (None, ',') if depth == 1 => {
                formatted.push_str(",\n    ");
                while chars.peek() == Some(&' ') {
                    chars.next();
                }
                continue;
            }
            _ => {}
        }
        formatted.push(c);
    }
    formatted
}

/// The columns of `[id, '(lower("name"))']`, the way the catalog writes an index's keys.
pub(crate) fn index_keys(expressions: &str) -> Vec<String> {
    let list = expressions
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']');
    let mut keys = Vec::new();
    let mut key = String::new();
    let mut quoted = false;
    let mut chars = list.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' if quoted => key.extend(chars.next()),
            '\'' if quoted && chars.peek() == Some(&'\'') => {
                key.push('\'');
                chars.next();
            }
            '\'' => quoted = !quoted,
            ',' if !quoted => keys.push(std::mem::take(&mut key).trim().to_string()),
            c => key.push(c),
        }
    }
    keys.push(key.trim().to_string());
    keys.retain(|key| !key.is_empty());
    for key in &mut keys {
        if let Some(inner) = key
            .strip_prefix('(')
            .and_then(|key| key.strip_suffix(')'))
            .filter(|inner| inner.contains('('))
        {
            *key = inner.to_string();
        } else if let Some(name) = key.strip_prefix('"').and_then(|key| key.strip_suffix('"')) {
            *key = name.replace("\"\"", "\"");
        }
    }
    keys
}

/// `HNSW` in `CREATE INDEX i ON t USING hnsw (…)`. DuckDB's own index is an ART.
pub(crate) fn index_method(sql: &str) -> String {
    let words = zqlz_core::leading_sql_words(sql, 32);
    words
        .iter()
        .position(|word| word == "USING")
        .and_then(|position| words.get(position + 1))
        .cloned()
        .unwrap_or_else(|| "ART".to_string())
}

#[async_trait]
impl CatalogSource for DuckDbCatalog {
    fn capabilities(&self) -> &CatalogCapabilities {
        &self.capabilities
    }

    async fn fetch_relations(&self, schema: Option<&str>) -> Result<Vec<RawRelationRow>> {
        let (namespace, result) = self.query_schema(
            schema,
            "SELECT t.table_name AS name, false AS is_view, t.estimated_size, t.index_count,
                    (SELECT count(*) FROM duckdb_triggers() g
                     WHERE g.database_name = t.database_name AND g.schema_oid = t.schema_oid
                       AND g.table_name = t.table_name) AS trigger_count,
                    t.comment, NULL AS sql
             FROM duckdb_tables() t
             WHERE t.database_name = ?1 AND t.schema_oid = ?2 AND NOT t.internal
             UNION ALL
             SELECT view_name, true, NULL, NULL, NULL, comment, sql
             FROM duckdb_views()
             WHERE database_name = ?1 AND schema_oid = ?2 AND NOT internal
             ORDER BY is_view, name",
            &[],
        )?;
        Ok(result
            .rows
            .iter()
            .map(|row| {
                let table_type = if row.flag("is_view") {
                    TableType::View
                } else {
                    TableType::Table
                };
                let mut relation =
                    RawRelationRow::new(row.text("name").unwrap_or_default(), table_type);
                relation.schema = Some(namespace.id.clone());
                relation.row_estimate = row.int("estimated_size");
                relation.index_count = row.int("index_count");
                relation.trigger_count = row.int("trigger_count");
                relation.comment = row.text("comment");
                relation.view_definition = row.text("sql");
                relation
            })
            .collect())
    }

    async fn fetch_columns(&self, relation: &RelationRef) -> Result<Vec<RawColumnRow>> {
        Ok(self
            .columns(relation.schema.as_deref(), Some(&relation.name))?
            .remove(&relation.name)
            .unwrap_or_default())
    }

    async fn fetch_all_columns(
        &self,
        schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<RawColumnRow>>>> {
        self.columns(schema, None).map(Some)
    }

    async fn fetch_indexes(&self, relation: &RelationRef) -> Result<Vec<RawIndexRow>> {
        let (_, result) = self.query_schema(
            relation.schema.as_deref(),
            "SELECT index_name, is_unique, is_primary, expressions, comment, sql
             FROM duckdb_indexes()
             WHERE database_name = ?1 AND schema_oid = ?2 AND table_name = ?3
             ORDER BY index_name",
            &[&relation.name],
        )?;
        Ok(result
            .rows
            .iter()
            .map(|row| RawIndexRow {
                name: row.text("index_name").unwrap_or_default(),
                columns: index_keys(&row.text("expressions").unwrap_or_default()),
                is_unique: row.flag("is_unique"),
                is_primary: row.flag("is_primary"),
                method: Some(index_method(&row.text("sql").unwrap_or_default())),
                comment: row.text("comment"),
                ..Default::default()
            })
            .collect())
    }

    async fn fetch_foreign_keys(&self, relation: &RelationRef) -> Result<Vec<RawForeignKeyRow>> {
        Ok(self
            .foreign_keys(relation.schema.as_deref(), Some(&relation.name))?
            .remove(&relation.name)
            .unwrap_or_default())
    }

    async fn fetch_all_foreign_keys(
        &self,
        schema: Option<&str>,
    ) -> Result<Option<HashMap<String, Vec<RawForeignKeyRow>>>> {
        self.foreign_keys(schema, None).map(Some)
    }

    async fn fetch_constraints(&self, relation: &RelationRef) -> Result<Vec<RawConstraintRow>> {
        // NOT NULL is reported as a constraint too, but the column already says it.
        let (_, result) = self.query_schema(
            relation.schema.as_deref(),
            "SELECT constraint_name, constraint_type, constraint_text, constraint_column_names
             FROM duckdb_constraints()
             WHERE database_name = ?1 AND schema_oid = ?2 AND table_name = ?3
               AND constraint_type <> 'NOT NULL'
             ORDER BY constraint_index",
            &[&relation.name],
        )?;
        Ok(result
            .rows
            .iter()
            .map(|row| RawConstraintRow {
                name: row.text("constraint_name").unwrap_or_default(),
                kind: row.text("constraint_type").unwrap_or_default(),
                columns: row.list("constraint_column_names"),
                definition: row.text("constraint_text"),
            })
            .collect())
    }

    async fn fetch_databases(&self) -> Result<Vec<RawDatabaseRow>> {
        let result = self.session.query(
            "SELECT database_name, path FROM duckdb_databases()
             WHERE NOT internal ORDER BY database_name <> ?, database_name",
            &[Value::String(self.session.home().to_string())],
        )?;
        Ok(result
            .rows
            .iter()
            .map(|row| RawDatabaseRow {
                name: row.text("database_name").unwrap_or_default(),
                comment: row.text("path"),
                ..Default::default()
            })
            .collect())
    }

    async fn fetch_schemas(&self) -> Result<Vec<RawSchemaRow>> {
        Ok(self
            .session
            .namespaces()?
            .into_iter()
            .map(|namespace| RawSchemaRow {
                name: namespace.id,
                owner: None,
                comment: namespace.comment,
            })
            .collect())
    }

    async fn fetch_routines(&self, schema: Option<&str>) -> Result<Vec<RawRoutineRow>> {
        Ok(self
            .macros(schema)?
            .into_iter()
            .map(|found| RawRoutineRow {
                definition: Some(found.create_sql()),
                schema: Some(found.namespace),
                name: found.name,
                is_procedure: false,
                language: "sql".to_string(),
                return_type: if found.is_table { "TABLE" } else { "" }.to_string(),
                owner: None,
                comment: found.comment,
            })
            .collect())
    }

    async fn fetch_triggers(
        &self,
        schema: Option<&str>,
        table: Option<&str>,
    ) -> Result<Vec<RawTriggerRow>> {
        let (namespace, result) = self.query_schema(
            schema,
            "SELECT trigger_name, table_name, action_timing, event_manipulation, for_each, sql
             FROM duckdb_triggers()
             WHERE database_name = ?1 AND schema_oid = ?2 AND (?3 = '' OR table_name = ?3)
             ORDER BY table_name, trigger_name",
            &[table.unwrap_or("")],
        )?;
        Ok(result
            .rows
            .iter()
            .map(|row| RawTriggerRow {
                schema: Some(namespace.id.clone()),
                name: row.text("trigger_name").unwrap_or_default(),
                table_name: row.text("table_name").unwrap_or_default(),
                timing: row.text("action_timing"),
                events: row.text("event_manipulation").into_iter().collect(),
                for_each: row.text("for_each"),
                definition: row.text("sql").map(|sql| trim_statement(&sql).to_string()),
                enabled: true,
            })
            .collect())
    }

    async fn fetch_sequences(&self, schema: Option<&str>) -> Result<Vec<RawSequenceRow>> {
        let (namespace, result) = self.query_schema(
            schema,
            "SELECT sequence_name, start_value, min_value, max_value, increment_by, last_value,
                    comment
             FROM duckdb_sequences()
             WHERE database_name = ?1 AND schema_oid = ?2
             ORDER BY sequence_name",
            &[],
        )?;
        Ok(result
            .rows
            .iter()
            .map(|row| RawSequenceRow {
                name: row.text("sequence_name").unwrap_or_default(),
                schema: Some(namespace.id.clone()),
                data_type: "BIGINT".to_string(),
                start_value: row.int("start_value").unwrap_or(1),
                min_value: row.int("min_value").unwrap_or(1),
                max_value: row.int("max_value").unwrap_or(i64::MAX),
                increment_by: row.int("increment_by").unwrap_or(1),
                current_value: row.int("last_value"),
                owner: None,
                comment: row.text("comment"),
            })
            .collect())
    }

    async fn fetch_types(&self, schema: Option<&str>) -> Result<Vec<RawTypeRow>> {
        match self.namespace(schema)? {
            Some(namespace) => self.types(&namespace),
            None => Ok(Vec::new()),
        }
    }

    async fn fetch_dependencies(&self, object: &DatabaseObject) -> Result<Vec<RawDependencyRow>> {
        let namespaces = self.session.namespaces()?;
        // DuckDB records what an object is built on under `objid`. A foreign key is recorded only
        // as a constraint, and what a view reads is not recorded at all.
        let result = self.session.query(
            "WITH objects AS (
                SELECT 'table' AS kind, database_name, schema_oid, table_oid AS oid,
                       table_name AS name FROM duckdb_tables()
                UNION ALL
                SELECT 'sequence', database_name, schema_oid, sequence_oid, sequence_name
                FROM duckdb_sequences()
                UNION ALL
                SELECT 'index', database_name, schema_oid, index_oid, index_name
                FROM duckdb_indexes()
                UNION ALL
                SELECT 'type', database_name, schema_oid, type_oid, type_name
                FROM duckdb_types() WHERE NOT internal
                UNION ALL
                SELECT 'trigger', database_name, schema_oid, trigger_oid, trigger_name
                FROM duckdb_triggers()
             ),
             edges AS (
                SELECT refobjid AS dependent, objid AS referenced, deptype FROM duckdb_dependencies()
                UNION
                SELECT k.table_oid, t.table_oid, 'n'
                FROM duckdb_constraints() k
                JOIN duckdb_tables() t ON t.database_name = k.database_name
                                      AND t.schema_oid = k.schema_oid
                                      AND t.table_name = k.referenced_table
                WHERE k.constraint_type = 'FOREIGN KEY'
             )
             SELECT a.kind AS dependent_kind, a.database_name AS dependent_database,
                    a.schema_oid AS dependent_schema, a.name AS dependent_name,
                    b.kind AS referenced_kind, b.database_name AS referenced_database,
                    b.schema_oid AS referenced_schema, b.name AS referenced_name,
                    e.deptype
             FROM edges e
             JOIN objects a ON a.oid = e.dependent
             JOIN objects b ON b.oid = e.referenced AND b.database_name = a.database_name
             WHERE a.name = ?1 OR b.name = ?1
             ORDER BY ALL",
            &[Value::String(object.name.clone())],
        )?;
        let wanted =
            names::find_namespace(&namespaces, object.schema.as_deref(), self.session.home())
                .map(|namespace| namespace.id.clone());
        let end = |row: &Row, side: &str| -> Option<DatabaseObject> {
            let database = row.text(&format!("{side}_database"))?;
            let schema = row.int(&format!("{side}_schema"))?;
            Some(DatabaseObject {
                object_type: match row.text(&format!("{side}_kind"))?.as_str() {
                    "table" => ObjectType::Table,
                    "sequence" => ObjectType::Sequence,
                    "index" => ObjectType::Index,
                    "type" => ObjectType::Type,
                    _ => ObjectType::Trigger,
                },
                schema: namespaces
                    .iter()
                    .find(|namespace| {
                        namespace.database == database && namespace.schema_oid == schema
                    })
                    .map(|namespace| namespace.id.clone()),
                name: row.text(&format!("{side}_name"))?,
                signature: None,
            })
        };
        let is_wanted = |found: &DatabaseObject| {
            found.object_type == object.object_type
                && found.name == object.name
                && found.schema == wanted
        };
        Ok(result
            .rows
            .iter()
            .filter_map(|row| {
                Some(RawDependencyRow {
                    dependent: end(row, "dependent")?,
                    referenced: end(row, "referenced")?,
                    dependency_type: row.text("deptype").unwrap_or_default(),
                })
            })
            .filter(|edge| is_wanted(&edge.dependent) || is_wanted(&edge.referenced))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_keys_are_read_from_the_catalog_text() {
        assert_eq!(index_keys("[id]"), ["id"]);
        assert_eq!(
            index_keys(r#"[ax, '(lower("we(ird, x"))']"#),
            ["ax", r#"lower("we(ird, x")"#]
        );
    }

    #[test]
    fn enum_labels_keep_quotes_and_commas() {
        assert_eq!(
            enum_labels("ENUM('a, b', 'it''s')"),
            Some(vec!["a, b".to_string(), "it's".to_string()])
        );
        assert_eq!(enum_labels("VARCHAR"), None);
    }

    #[test]
    fn create_statements_are_renamed_and_broken_into_lines() {
        let sql = r#"CREATE TABLE lab."we(ird"(a INTEGER, b DECIMAL(10,2) DEFAULT('x,y('));"#;
        let renamed = rename_in_create(sql, "TABLE", "\"new\"").expect("renamed");
        assert_eq!(
            one_column_per_line(&renamed),
            "CREATE TABLE \"new\" (\n    a INTEGER,\n    b DECIMAL(10,2) DEFAULT('x,y(')\n)"
        );
        assert_eq!(
            rename_in_create("CREATE TEMP VIEW v (x) AS SELECT 1;", "VIEW", "w").as_deref(),
            Some("CREATE TEMP VIEW w (x) AS SELECT 1")
        );
    }
}
