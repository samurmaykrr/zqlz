use super::*;

#[async_trait]
impl Connection for MongoDbConnection {
    fn driver_name(&self) -> &str {
        "mongodb"
    }

    fn dialect_id(&self) -> Option<&'static str> {
        Some("mongodb")
    }

    fn driver_category(&self) -> DriverCategory {
        DriverCategory::Document
    }

    fn requires_database_scoped_connection(&self) -> bool {
        true
    }

    async fn resolve_scope(&self, scope: ConnectionScope) -> Result<ResolvedConnectionScope> {
        let mut resolved = ResolvedConnectionScope::default_scope();
        resolved.requested_scope = scope.clone();

        match scope {
            ConnectionScope::Default => {
                resolved.normalized_scope = ConnectionScope::Default;
                resolved.effective_database = Some(self.database.clone());
            }
            ConnectionScope::Database(database_name)
            | ConnectionScope::Namespace(database_name) => {
                let database_name = database_name.trim().to_string();
                resolved.normalized_scope = ConnectionScope::Database(database_name.clone());
                resolved.physical_database_key = Some(database_name.clone());
                resolved.effective_database = Some(database_name);
                resolved.requires_dedicated_connection = true;
            }
            ConnectionScope::KeyValueDatabase(index) => {
                resolved.normalized_scope = ConnectionScope::KeyValueDatabase(index);
            }
        }

        Ok(resolved)
    }

    async fn current_database_name(&self) -> Result<Option<String>> {
        Ok(Some(self.database.clone()))
    }

    fn explain_parser_kind(&self) -> ExplainParserKind {
        ExplainParserKind::Raw
    }

    fn explain_config(&self) -> ExplainConfig {
        ExplainConfig {
            explain_format: Cow::Borrowed("{sql}.explain()"),
            query_plan_format: None,
            analyze_format: Some(Cow::Borrowed("{sql}.explain(\"executionStats\")")),
            explain_description: Cow::Borrowed("MongoDB queryPlanner explain"),
            query_plan_description: None,
            analyze_is_safe: true,
        }
    }

    async fn explain_command(&self, command: &str, analyze: bool) -> Option<Result<QueryResult>> {
        Some(self.explain_console_command(command, analyze).await)
    }

    fn rename_table_sql(
        &self,
        _table_name: &SqlObjectName,
        _new_table_name: &str,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL table rename operations".to_string(),
        ))
    }

    fn drop_table_sql(
        &self,
        _table_name: &SqlObjectName,
        _options: DropTableOptions,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL DROP TABLE operations".to_string(),
        ))
    }

    fn drop_view_sql(
        &self,
        _view_name: &SqlObjectName,
        _options: DropViewOptions,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL DROP VIEW operations".to_string(),
        ))
    }

    fn drop_trigger_sql(
        &self,
        _trigger_name: &SqlObjectName,
        _table_name: Option<&SqlObjectName>,
        _options: DropTriggerOptions,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL DROP TRIGGER operations".to_string(),
        ))
    }

    fn truncate_table_sql(&self, _table_name: &SqlObjectName) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL TRUNCATE TABLE operations".to_string(),
        ))
    }

    fn duplicate_table_sql(
        &self,
        _source_table_name: &SqlObjectName,
        _new_table_name: &SqlObjectName,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL table duplication operations".to_string(),
        ))
    }

    fn clear_table_sql(&self, _table_name: &SqlObjectName) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL table clear operations".to_string(),
        ))
    }

    fn table_has_rows_sql(&self, _table_name: &SqlObjectName) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL table row-existence queries".to_string(),
        ))
    }

    fn select_rows_sql(
        &self,
        _table_name: &SqlObjectName,
        _projected_columns: &[String],
        _where_clause_sql: Option<&str>,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL row-selection queries".to_string(),
        ))
    }

    fn select_distinct_rows_sql(
        &self,
        _table_name: &SqlObjectName,
        _projected_columns: &[String],
        _where_clause_sql: Option<&str>,
        _order_by_columns: &[String],
        _limit: u64,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL distinct-row queries".to_string(),
        ))
    }

    fn insert_row_sql(
        &self,
        _table_name: &SqlObjectName,
        _column_names: &[String],
        _value_count: usize,
    ) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL INSERT-row statement generation".to_string(),
        ))
    }

    fn performance_metrics_query_sql(&self) -> Result<String> {
        Err(ZqlzError::NotSupported(
            "MongoDB does not support SQL performance metrics queries".to_string(),
        ))
    }

    async fn execute(&self, sql: &str, _params: &[Value]) -> Result<StatementResult> {
        self.ensure_not_closed()?;

        let start = Instant::now();
        let command = Self::parse_query(sql)?;
        let result = self.run_command(command).await?;
        let execution_time_ms = start.elapsed().as_millis() as u64;

        // Check for errors in the response
        if let Some(ok) = result.get("ok")
            && ok.as_f64().unwrap_or(0.0) != 1.0
        {
            let err_msg = result
                .get("errmsg")
                .and_then(|e| e.as_str())
                .unwrap_or("Unknown error");
            return Ok(StatementResult {
                is_query: false,
                result: None,
                affected_rows: 0,
                error: Some(format!("MongoDB error: {}", err_msg)),
            });
        }

        // Extract affected count if present
        let affected_rows = result.get("n").and_then(|n| n.as_i64()).unwrap_or(0) as u64;

        // For execute, we return a simple result without query data
        Ok(StatementResult {
            is_query: false,
            result: Some(QueryResult {
                id: Uuid::new_v4(),
                columns: Vec::new(),
                rows: Vec::new(),
                total_rows: Some(affected_rows),
                is_estimated_total: false,
                affected_rows,
                execution_time_ms,
                warnings: Vec::new(),
            }),
            affected_rows,
            error: None,
        })
    }

    async fn query(&self, sql: &str, _params: &[Value]) -> Result<QueryResult> {
        self.ensure_not_closed()?;

        const ROW_LIMIT: usize = 10_000;
        const COLUMN_LIMIT: usize = 256;
        let start = Instant::now();
        let command = Self::parse_query(sql)?;
        let cursor_command = Self::is_cursor_command(&command);
        let streaming = cursor_command && Self::is_streaming_cursor_command(&command);
        let (documents, truncated) = if cursor_command {
            self.run_cursor_command(command, ROW_LIMIT).await?
        } else {
            let reply = self.run_command(command).await?;
            let documents = match reply
                .get_document("cursor")
                .and_then(|cursor| cursor.get_array("firstBatch"))
            {
                Ok(batch) => batch
                    .iter()
                    .filter_map(Bson::as_document)
                    .cloned()
                    .collect(),
                Err(_) => vec![reply],
            };
            (documents, false)
        };

        let mut fields = BTreeSet::new();
        for key in documents.iter().flat_map(Document::keys) {
            if fields.insert(key) && fields.len() > COLUMN_LIMIT {
                return Err(ZqlzError::Driver(format!(
                    "MongoDB console results exceed {COLUMN_LIMIT} columns. Use a projection or filter to narrow the results."
                )));
            }
        }

        let mut result =
            Self::documents_to_query_result(documents, start.elapsed().as_millis() as u64);
        if truncated {
            result.total_rows = None;
            result.warnings.push(format!(
                "MongoDB console stopped at {ROW_LIMIT} rows. Use a filter or a smaller limit to narrow the results."
            ));
        }
        if streaming {
            result.total_rows = None;
            result
                .warnings
                .push("MongoDB console shows only the first batch of a streaming cursor.".into());
        }
        Ok(result)
    }

    fn cancel_handle(&self) -> Option<Arc<dyn zqlz_core::QueryCancelHandle>> {
        Some(self.cancel.clone())
    }

    async fn begin_transaction(&self) -> Result<Box<dyn Transaction>> {
        Err(ZqlzError::NotImplemented(
            "MongoDB transactions require session management - use start_session() instead"
                .to_string(),
        ))
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn ping_query_sql(&self) -> &'static str {
        MONGODB_PING_COMMAND
    }

    fn as_document_store(&self) -> Option<&dyn DocumentStore> {
        Some(self)
    }

    fn as_schema_introspection(&self) -> Option<&dyn SchemaIntrospection> {
        Some(self)
    }
}
