//! What the schema tree, the table designer and the objects panel show.

use std::collections::HashMap;

use async_trait::async_trait;
use zqlz_core::{
    ColumnInfo, ConstraintInfo, DatabaseInfo, DatabaseObject, Dependency, DependencyType,
    ForeignKeyInfo, FunctionInfo, IndexInfo, ObjectFormDdlRequest, ObjectFormSpec,
    ObjectFormSpecRequest, ObjectKindSupport, ObjectType, ObjectsPanelData, ObjectsPanelManifest,
    PrimaryKeyInfo, ProcedureInfo, Result, SchemaInfo, SchemaIntrospection, SequenceInfo,
    TableDetails, TableInfo, TableType, TriggerInfo, TypeInfo, Value, ViewInfo, ZqlzError,
};

use crate::catalog::{count, some_text, table_type, text};
use crate::sql::{qualified_name, quote_identifier};
use crate::{ClickHouseConnection, forms, panel};

impl ClickHouseConnection {
    async fn relations(&self, schema: Option<&str>) -> Result<Vec<Relation>> {
        let database = schema.unwrap_or(self.database());
        let result = self
            .read_catalog(
                "SELECT name, engine, total_rows, total_bytes, comment, as_select \
                 FROM system.tables WHERE database = ? AND is_temporary = 0 ORDER BY name",
                &[Value::String(database.to_string())],
            )
            .await?;
        let relations: Vec<_> = result
            .rows
            .iter()
            .map(|row| Relation {
                name: text(row, 0),
                engine: text(row, 1),
                row_count: count(row, 2),
                size_bytes: count(row, 3),
                comment: some_text(row, 4),
                query: some_text(row, 5),
            })
            .collect();
        self.remember_engines(
            database,
            relations
                .iter()
                .map(|relation| (relation.name.clone(), relation.engine.clone())),
        );
        Ok(relations)
    }

    async fn views(&self, schema: Option<&str>, wanted: TableType) -> Result<Vec<ViewInfo>> {
        let database = schema.unwrap_or(self.database());
        Ok(self
            .relations(schema)
            .await?
            .into_iter()
            .filter(|relation| table_type(&relation.engine) == wanted)
            .map(|relation| ViewInfo {
                schema: Some(database.to_string()),
                name: relation.name,
                is_materialized: wanted == TableType::MaterializedView,
                definition: relation.query,
                owner: None,
                comment: relation.comment,
            })
            .collect())
    }

    async fn show_create(&self, what: &str) -> Result<String> {
        let result = self
            .read_catalog(&format!("SHOW CREATE {what}"), &[])
            .await?;
        result
            .rows
            .first()
            .and_then(|row| some_text(row, 0))
            .ok_or_else(|| ZqlzError::NotFound(format!("The server has no statement for {what}")))
    }

    /// One text value of the only row of a query about `object`.
    async fn describe(
        &self,
        sql: &str,
        params: &[&str],
        object: &DatabaseObject,
    ) -> Result<String> {
        let params: Vec<_> = params
            .iter()
            .map(|param| Value::String((*param).to_string()))
            .collect();
        self.read_catalog(sql, &params)
            .await?
            .rows
            .first()
            .and_then(|row| some_text(row, 0))
            .ok_or_else(|| ZqlzError::NotFound(format!("There is no {} any more", object.name)))
    }
}

struct Relation {
    name: String,
    engine: String,
    row_count: Option<i64>,
    size_bytes: Option<i64>,
    comment: Option<String>,
    query: Option<String>,
}

/// The table that an index or constraint is on.
fn table_of(object: &DatabaseObject) -> Result<&str> {
    object
        .signature
        .as_deref()
        .filter(|table| !table.is_empty())
        .ok_or_else(|| ZqlzError::Schema(format!("Which table {} is on is missing", object.name)))
}

#[async_trait]
impl SchemaIntrospection for ClickHouseConnection {
    fn object_kind_support(&self) -> Option<ObjectKindSupport> {
        Some(crate::driver::OBJECT_KINDS)
    }

    async fn list_databases(&self) -> Result<Vec<DatabaseInfo>> {
        let result = self
            .read_catalog(
                "SELECT d.name, d.engine, d.comment, s.bytes FROM system.databases AS d \
                 LEFT JOIN (SELECT database, sum(total_bytes) AS bytes FROM system.tables \
                 GROUP BY database) AS s ON s.database = d.name ORDER BY d.name",
                &[],
            )
            .await?;
        Ok(result
            .rows
            .iter()
            .map(|row| DatabaseInfo {
                name: text(row, 0),
                owner: None,
                encoding: None,
                size_bytes: count(row, 3),
                comment: some_text(row, 2)
                    .or_else(|| some_text(row, 1).map(|engine| format!("Engine: {engine}"))),
            })
            .collect())
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        // A database is all the grouping there is.
        Ok(self
            .list_databases()
            .await?
            .into_iter()
            .map(|database| SchemaInfo {
                name: database.name,
                owner: None,
                comment: database.comment,
            })
            .collect())
    }

    async fn list_tables(&self, schema: Option<&str>) -> Result<Vec<TableInfo>> {
        let database = schema.unwrap_or(self.database());
        Ok(self
            .relations(schema)
            .await?
            .into_iter()
            .filter(|relation| !relation.engine.ends_with("View"))
            .map(|relation| TableInfo {
                table_type: table_type(&relation.engine),
                schema: Some(database.to_string()),
                name: relation.name,
                owner: None,
                row_count: relation.row_count,
                size_bytes: relation.size_bytes,
                comment: relation.comment,
                index_count: None,
                trigger_count: None,
                key_value_info: None,
            })
            .collect())
    }

    async fn list_views(&self, schema: Option<&str>) -> Result<Vec<ViewInfo>> {
        self.views(schema, TableType::View).await
    }

    async fn list_materialized_views(&self, schema: Option<&str>) -> Result<Vec<ViewInfo>> {
        self.views(schema, TableType::MaterializedView).await
    }

    /// The relations together, each with the columns of its own kind.
    async fn list_tables_extended(&self, schema: Option<&str>) -> Result<ObjectsPanelData> {
        let mut data = self.panel_data(schema, "table").await?;
        for kind in ["view", "materialized_view"] {
            data.rows.extend(self.panel_data(schema, kind).await?.rows);
        }
        Ok(data)
    }

    async fn list_objects_panel_data_for_kind(
        &self,
        schema: Option<&str>,
        kind_id: &str,
    ) -> Result<ObjectsPanelData> {
        self.panel_data(schema, kind_id).await
    }

    async fn list_objects_panel_manifest(
        &self,
        _schema: Option<&str>,
    ) -> Result<ObjectsPanelManifest> {
        Ok(panel::manifest(&*self.read_system_tables().await?))
    }

    async fn object_form_spec(
        &self,
        request: &ObjectFormSpecRequest,
    ) -> Result<Option<ObjectFormSpec>> {
        forms::spec(self, request).await
    }

    async fn generate_object_form_ddl(
        &self,
        request: &ObjectFormDdlRequest,
    ) -> Result<Vec<String>> {
        forms::ddl(self, request).await
    }

    async fn get_table(&self, schema: Option<&str>, name: &str) -> Result<TableDetails> {
        let mut details = self.schema_engine.get_table(schema, name).await?;
        // Many rows can share a primary key, so nothing may tell rows apart by it. The columns
        // stay marked, and the key itself is among the constraints.
        details.primary_key = None;
        Ok(details)
    }

    async fn get_columns(&self, schema: Option<&str>, table: &str) -> Result<Vec<ColumnInfo>> {
        self.schema_engine.get_columns(schema, table).await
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
        self.schema_engine.get_indexes(schema, table).await
    }

    async fn get_foreign_keys(
        &self,
        _schema: Option<&str>,
        _table: &str,
    ) -> Result<Vec<ForeignKeyInfo>> {
        Ok(Vec::new())
    }

    async fn get_primary_key(
        &self,
        _schema: Option<&str>,
        _table: &str,
    ) -> Result<Option<PrimaryKeyInfo>> {
        // As in `get_table`.
        Ok(None)
    }

    async fn get_constraints(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<ConstraintInfo>> {
        self.schema_engine.get_constraints(schema, table).await
    }

    async fn list_functions(&self, _schema: Option<&str>) -> Result<Vec<FunctionInfo>> {
        let result = self
            .read_catalog(
                "SELECT name, toString(origin), create_query FROM system.functions \
                 WHERE origin != 'System' ORDER BY name",
                &[],
            )
            .await?;
        Ok(result
            .rows
            .iter()
            .map(|row| FunctionInfo {
                schema: None,
                name: text(row, 0),
                language: match text(row, 1).as_str() {
                    "SQLUserDefined" => "SQL".to_string(),
                    "ExecutableUserDefined" => "Executable".to_string(),
                    other => other.trim_end_matches("UserDefined").to_string(),
                },
                return_type: String::new(),
                parameters: Vec::new(),
                definition: some_text(row, 2),
                owner: None,
                comment: None,
            })
            .collect())
    }

    async fn list_procedures(&self, _schema: Option<&str>) -> Result<Vec<ProcedureInfo>> {
        Ok(Vec::new())
    }

    async fn list_triggers(
        &self,
        _schema: Option<&str>,
        _table: Option<&str>,
    ) -> Result<Vec<TriggerInfo>> {
        // A materialized view is what runs on an insert.
        Ok(Vec::new())
    }

    async fn list_sequences(&self, _schema: Option<&str>) -> Result<Vec<SequenceInfo>> {
        Ok(Vec::new())
    }

    async fn list_types(&self, _schema: Option<&str>) -> Result<Vec<TypeInfo>> {
        // Types are written out where they are used, and none can be defined.
        Ok(Vec::new())
    }

    async fn generate_ddl(&self, object: &DatabaseObject) -> Result<String> {
        let database = object.schema.as_deref().unwrap_or(self.database());
        match object.object_type {
            ObjectType::Table | ObjectType::View | ObjectType::MaterializedView => {
                self.show_create(&format!("TABLE {}", qualified_name(database, &object.name)))
                    .await
            }
            ObjectType::Database | ObjectType::Schema => {
                self.show_create(&format!("DATABASE {}", quote_identifier(&object.name)))
                    .await
            }
            ObjectType::Function => {
                self.describe(
                    "SELECT create_query FROM system.functions WHERE name = ?",
                    &[&object.name],
                    object,
                )
                .await
            }
            ObjectType::Index => {
                let table = table_of(object)?;
                let definition = self
                    .describe(
                        "SELECT concat(expr, ' TYPE ', type_full, ' GRANULARITY ', \
                         toString(granularity)) FROM system.data_skipping_indices \
                         WHERE database = ? AND table = ? AND name = ?",
                        &[database, table, &object.name],
                        object,
                    )
                    .await?;
                Ok(format!(
                    "ALTER TABLE {} ADD INDEX {} {definition}",
                    qualified_name(database, table),
                    quote_identifier(&object.name)
                ))
            }
            ObjectType::Constraint => {
                let table = table_of(object)?;
                let constraints = self.get_constraints(Some(database), table).await?;
                let definition = constraints
                    .into_iter()
                    .find(|constraint| constraint.name == object.name)
                    .and_then(|constraint| constraint.definition)
                    .filter(|definition| !definition.starts_with("PRIMARY KEY"))
                    .ok_or_else(|| {
                        ZqlzError::NotSupported(
                            "The primary key is part of the statement of its table".to_string(),
                        )
                    })?;
                Ok(format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} {definition}",
                    qualified_name(database, table),
                    quote_identifier(&object.name)
                ))
            }
            ObjectType::Procedure
            | ObjectType::Trigger
            | ObjectType::Event
            | ObjectType::Sequence
            | ObjectType::Type => Err(ZqlzError::NotSupported(format!(
                "ClickHouse has no {:?}",
                object.object_type
            ))),
        }
    }

    async fn get_dependencies(&self, object: &DatabaseObject) -> Result<Vec<Dependency>> {
        let database = object.schema.as_deref().unwrap_or(self.database());
        // The first two are the views that read the table, the other what must exist before it.
        let result = self
            .read_catalog(
                "SELECT d.1, d.2, d.3, r.engine FROM (SELECT arrayJoin(arrayConcat( \
                     arrayMap((db, t) -> (db, t, 'reader'), dependencies_database, dependencies_table), \
                     arrayMap((db, t) -> (db, t, 'reader'), loading_dependent_database, loading_dependent_table), \
                     arrayMap((db, t) -> (db, t, 'source'), loading_dependencies_database, loading_dependencies_table) \
                 )) AS d FROM system.tables WHERE database = ? AND name = ?) AS l \
                 LEFT JOIN system.tables AS r ON r.database = d.1 AND r.name = d.2 \
                 ORDER BY 3, 1, 2",
                &[
                    Value::String(database.to_string()),
                    Value::String(object.name.clone()),
                ],
            )
            .await?;
        Ok(result
            .rows
            .iter()
            .map(|row| {
                let other = DatabaseObject {
                    object_type: match table_type(&text(row, 3)) {
                        TableType::View => ObjectType::View,
                        TableType::MaterializedView => ObjectType::MaterializedView,
                        _ => ObjectType::Table,
                    },
                    schema: some_text(row, 0),
                    name: text(row, 1),
                    signature: None,
                };
                let (dependent, referenced) = if text(row, 2) == "reader" {
                    (other, object.clone())
                } else {
                    (object.clone(), other)
                };
                Dependency {
                    dependent,
                    referenced,
                    dependency_type: DependencyType::Normal,
                }
            })
            .collect())
    }
}
