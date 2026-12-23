//! DB-free engine coverage: drive the engine with a recorded snapshot and run
//! the shared contract plus targeted normalization/composition assertions.

use std::sync::Arc;

use zqlz_core::{
    AutoIncrementRules, CatalogCapabilities, CatalogSource, ForeignKeyAction, NamespaceModel,
    ObjectKindSupport, PanelExtraColumn, RawColumnRow, RawConstraintRow, RawForeignKeyRow,
    RawIdentity, RawIndexRow, RawRelationRow, RelationRef, SchemaIntrospection, TableType,
};
use zqlz_schema_engine::{
    CatalogSnapshot, DefaultDialect, RecordedCatalog, SchemaEngine,
    contract::{ContractExpectations, run_schema_contract},
};

fn postgres_like_capabilities() -> CatalogCapabilities {
    CatalogCapabilities {
        driver_id: "fixture-pg".to_string(),
        server_version: Some("16.0".to_string()),
        namespaces: NamespaceModel::DatabasesAndSchemas {
            default_schema: "public".to_string(),
        },
        objects: ObjectKindSupport::ALL_RELATIONAL,
        auto_increment: AutoIncrementRules {
            default_markers: vec!["nextval(".to_string()],
            integer_primary_key: false,
        },
        stored_source: Vec::new(),
        deferrable_constraints: true,
        panel_extras: Vec::new(),
    }
}

fn orders_relation() -> RelationRef {
    RelationRef::new(Some("public".to_string()), "orders")
}

fn build_snapshot() -> CatalogSnapshot {
    let orders = orders_relation();
    CatalogSnapshot::new(postgres_like_capabilities())
        .with_relations(
            Some("public"),
            vec![{
                let mut row = RawRelationRow::new("orders", TableType::Table);
                row.schema = Some("public".to_string());
                row.row_estimate = Some(42);
                row.index_count = Some(1);
                row
            }],
        )
        .with_columns(
            &orders,
            vec![
                RawColumnRow {
                    name: "id".to_string(),
                    ordinal: 1,
                    data_type: "integer".to_string(),
                    is_nullable: false,
                    default_value: Some("nextval('orders_id_seq'::regclass)".to_string()),
                    identity: RawIdentity::Unknown,
                    ..Default::default()
                },
                RawColumnRow {
                    name: "customer_id".to_string(),
                    ordinal: 2,
                    data_type: "integer".to_string(),
                    is_nullable: true,
                    identity: RawIdentity::None,
                    ..Default::default()
                },
            ],
        )
        .with_constraints(
            &orders,
            vec![RawConstraintRow {
                name: "orders_pkey".to_string(),
                kind: "PRIMARY KEY".to_string(),
                columns: vec!["id".to_string()],
                definition: None,
            }],
        )
        .with_indexes(
            &orders,
            vec![RawIndexRow {
                name: "orders_pkey".to_string(),
                columns: vec!["id".to_string()],
                is_unique: true,
                is_primary: true,
                ..Default::default()
            }],
        )
        .with_foreign_keys(
            &orders,
            vec![RawForeignKeyRow {
                name: "orders_customer_id_fkey".to_string(),
                columns: vec!["customer_id".to_string()],
                referenced_table: "customers".to_string(),
                referenced_columns: vec!["id".to_string()],
                on_delete: Some("CASCADE".to_string()),
                on_update: Some("a".to_string()),
                ..Default::default()
            }],
        )
}

fn engine() -> SchemaEngine {
    let source = Arc::new(RecordedCatalog::new(build_snapshot()));
    SchemaEngine::new(source, Arc::new(DefaultDialect))
}

#[tokio::test]
async fn recorded_engine_satisfies_contract() {
    let engine = engine();
    let expectations = ContractExpectations {
        schema: Some("public".to_string()),
        tables: vec!["orders".to_string()],
        expect_table_ddl: false,
    };
    run_schema_contract(&engine, &expectations)
        .await
        .expect("contract should hold");
}

#[tokio::test]
async fn engine_applies_auto_increment_and_fk_heuristics() {
    let engine = engine();
    let details = engine
        .get_table(Some("public"), "orders")
        .await
        .expect("get_table");

    let id = details
        .columns
        .iter()
        .find(|column| column.name == "id")
        .expect("id column");
    assert!(id.is_primary_key, "id should be flagged primary key");
    assert!(
        id.is_auto_increment,
        "id should be auto-increment via the nextval( marker"
    );

    let customer_id = details
        .columns
        .iter()
        .find(|column| column.name == "customer_id")
        .expect("customer_id column");
    assert!(
        customer_id.foreign_key.is_some(),
        "customer_id should carry a backfilled foreign key reference"
    );

    let foreign_key = details.foreign_keys.first().expect("one foreign key");
    assert_eq!(foreign_key.on_delete, ForeignKeyAction::Cascade);
    assert_eq!(
        foreign_key.on_update,
        ForeignKeyAction::NoAction,
        "the 'a' code should parse to NO ACTION"
    );
}

/// A catalog that declares a Size column and fills it from the panel-only size
/// map, the way SQLite does.
struct SizesOnlyCatalog {
    inner: RecordedCatalog,
    capabilities: CatalogCapabilities,
}

#[async_trait::async_trait]
impl CatalogSource for SizesOnlyCatalog {
    fn capabilities(&self) -> &CatalogCapabilities {
        &self.capabilities
    }

    async fn fetch_relations(
        &self,
        schema: Option<&str>,
    ) -> zqlz_core::Result<Vec<RawRelationRow>> {
        self.inner.fetch_relations(schema).await
    }

    async fn fetch_columns(&self, relation: &RelationRef) -> zqlz_core::Result<Vec<RawColumnRow>> {
        self.inner.fetch_columns(relation).await
    }

    async fn fetch_indexes(&self, relation: &RelationRef) -> zqlz_core::Result<Vec<RawIndexRow>> {
        self.inner.fetch_indexes(relation).await
    }

    async fn fetch_constraints(
        &self,
        relation: &RelationRef,
    ) -> zqlz_core::Result<Vec<RawConstraintRow>> {
        self.inner.fetch_constraints(relation).await
    }

    async fn fetch_foreign_keys(
        &self,
        relation: &RelationRef,
    ) -> zqlz_core::Result<Vec<RawForeignKeyRow>> {
        self.inner.fetch_foreign_keys(relation).await
    }

    async fn fetch_relation_sizes(
        &self,
        _schema: Option<&str>,
    ) -> zqlz_core::Result<std::collections::HashMap<String, i64>> {
        Ok([("orders".to_string(), 1_572_864)].into_iter().collect())
    }
}

#[tokio::test]
async fn objects_panel_fills_sizes_from_the_panel_only_source() {
    let mut capabilities = postgres_like_capabilities();
    capabilities.panel_extras.push(PanelExtraColumn {
        kind_id: "table".to_string(),
        extra_key: "size".to_string(),
        title: "Size".to_string(),
        align_right: true,
    });
    let source = Arc::new(SizesOnlyCatalog {
        inner: RecordedCatalog::new(build_snapshot()),
        capabilities,
    });
    let sized_engine = SchemaEngine::new(source, Arc::new(DefaultDialect));

    // `list_tables` is the hot path (details, completions) and must not pay for
    // the size scan.
    let tables = sized_engine
        .list_tables(Some("public"))
        .await
        .expect("list_tables");
    let orders = tables
        .iter()
        .find(|table| table.name == "orders")
        .expect("orders");
    assert_eq!(orders.size_bytes, None);

    // The panel does pay for it, so its Size column has a value to sort on.
    let panel = sized_engine
        .list_tables_extended(Some("public"))
        .await
        .expect("list_tables_extended");
    let row = panel
        .rows
        .iter()
        .find(|row| row.name == "orders")
        .expect("orders row");
    assert_eq!(row.values.get("size").map(String::as_str), Some("1.5 MB"));
    assert!(
        panel
            .columns
            .iter()
            .any(|column| column.id == "size" && column.sortable)
    );

    // A driver that declares no Size column does not grow one.
    let panel = engine()
        .list_tables_extended(Some("public"))
        .await
        .expect("list_tables_extended");
    assert!(panel.columns.iter().all(|column| column.id != "size"));
}
