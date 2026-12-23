//! `Transaction` implementation for `PostgresTransaction`.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio_postgres::Client;
use zqlz_core::{QueryResult, Result, StatementResult, Transaction, Value, ZqlzError};

use super::{
    NoticeBuffer, RunningStatements, format_postgres_error, get_postgres_runtime,
    leading_sql_keyword, money::MoneyFormatCache, requires_simple_query_protocol,
    run_postgres_statement, statement_result_from_query_result,
};

/// PostgreSQL transaction wrapper
///
/// This transaction holds an exclusive lock on the PostgreSQL client for the entire
/// duration of the transaction. This ensures that all operations within the transaction
/// execute in the correct order and that no other operations can interfere.
pub(crate) struct PostgresTransaction {
    pub(crate) client: Arc<Mutex<Client>>,
    pub(crate) statements: Arc<RunningStatements>,
    pub(crate) notices: NoticeBuffer,
    pub(crate) money_format: MoneyFormatCache,
    pub(crate) committed: bool,
    pub(crate) rolled_back: bool,
}

impl Drop for PostgresTransaction {
    fn drop(&mut self) {
        // If transaction is neither committed nor rolled back, automatically roll back
        if !self.committed && !self.rolled_back {
            tracing::warn!(
                "PostgreSQL transaction dropped without commit or rollback, auto-rolling back"
            );
            // The session is shared, so an open BEGIN would swallow every later
            // statement. Take the lock now (when free) so nothing can run before
            // the ROLLBACK.
            let client = Arc::clone(&self.client);
            let guard = client.clone().try_lock_owned();
            get_postgres_runtime().spawn(async move {
                let guard = match guard {
                    Ok(guard) => guard,
                    Err(_) => client.lock_owned().await,
                };
                if let Err(error) = guard.batch_execute("ROLLBACK").await {
                    tracing::warn!(%error, "failed to roll back dropped PostgreSQL transaction");
                }
            });
        }
    }
}

#[async_trait]
impl Transaction for PostgresTransaction {
    async fn commit(mut self: Box<Self>) -> Result<()> {
        tracing::debug!("committing PostgreSQL transaction");

        if self.rolled_back {
            return Err(ZqlzError::Query("Transaction already rolled back".into()));
        }

        if self.committed {
            return Err(ZqlzError::Query("Transaction already committed".into()));
        }

        let client = self.client.lock().await;
        // COMMIT on an aborted transaction "succeeds" with a ROLLBACK tag, so
        // probe the state first rather than report a commit that never happened.
        if let Err(error) = client.batch_execute("SELECT 1").await {
            if error.code() == Some(&tokio_postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION) {
                client.batch_execute("ROLLBACK").await.map_err(|e| {
                    ZqlzError::Query(format!(
                        "Failed to roll back aborted transaction: {}",
                        format_postgres_error(&e)
                    ))
                })?;
                self.rolled_back = true;
                return Err(ZqlzError::Query(
                    "Transaction was aborted by an earlier error and has been rolled back".into(),
                ));
            }
            return Err(ZqlzError::Query(format!(
                "Failed to commit transaction: {}",
                format_postgres_error(&error)
            )));
        }
        client.execute("COMMIT", &[]).await.map_err(|e| {
            let message = format_postgres_error(&e);
            ZqlzError::Query(format!("Failed to commit transaction: {}", message))
        })?;

        self.committed = true;
        tracing::debug!("PostgreSQL transaction committed successfully");
        Ok(())
    }

    async fn rollback(mut self: Box<Self>) -> Result<()> {
        tracing::debug!("rolling back PostgreSQL transaction");

        if self.committed {
            return Err(ZqlzError::Query("Transaction already committed".into()));
        }

        if self.rolled_back {
            return Ok(()); // Already rolled back, that's fine
        }

        let client = self.client.lock().await;
        client.execute("ROLLBACK", &[]).await.map_err(|e| {
            let message = format_postgres_error(&e);
            ZqlzError::Query(format!("Failed to rollback transaction: {}", message))
        })?;

        self.rolled_back = true;
        tracing::debug!("PostgreSQL transaction rolled back successfully");
        Ok(())
    }

    async fn query(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        tracing::debug!(sql_preview = %sql.chars().take(100).collect::<String>(), "executing query in transaction");
        reject_non_transactable(sql)?;

        let client = self.client.lock().await;
        self.statements
            .track(run_postgres_statement(
                &client,
                &self.notices,
                &self.money_format,
                sql,
                params,
                "query",
            ))
            .await
    }

    async fn execute(&self, sql: &str, params: &[Value]) -> Result<StatementResult> {
        tracing::debug!(sql_preview = %sql.chars().take(100).collect::<String>(), "executing statement in transaction");
        reject_non_transactable(sql)?;

        let client = self.client.lock().await;
        let result = self
            .statements
            .track(run_postgres_statement(
                &client,
                &self.notices,
                &self.money_format,
                sql,
                params,
                "statement",
            ))
            .await?;
        Ok(statement_result_from_query_result(result))
    }
}

fn reject_non_transactable(sql: &str) -> Result<()> {
    if requires_simple_query_protocol(sql) {
        let keyword = leading_sql_keyword(sql).unwrap_or_else(|| "This".to_string());
        return Err(ZqlzError::Query(format!(
            "{} cannot run inside a transaction block; run it as a standalone statement",
            keyword
        )));
    }
    Ok(())
}
