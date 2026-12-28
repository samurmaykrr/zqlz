//! Live check that what the driver reports about a schema is what the server holds, and that the
//! DDL it generates recreates the same objects. Gated on `PG_CONTRACT_INTEGRATION=1`; connects to
//! `PG_CONTRACT_PORT` (user, password and database `zqlz`).

use std::collections::BTreeMap;
use std::sync::Arc;

use zqlz_core::{
    ColumnInfo, Connection, ConnectionConfig, ConstraintType, DatabaseDriver, DatabaseObject,
    ObjectFormDdlRequest, ObjectFormMode, ObjectFormSpec, ObjectFormSpecRequest, ObjectFormValue,
    ObjectType, ObjectsPanelObjectRef, SchemaIntrospection, apply_object_definition,
};
use zqlz_driver_postgres::PostgresDriver;

async fn connect() -> Option<Arc<dyn Connection>> {
    if !zqlz_live_tests::enabled("postgres", "PG_CONTRACT_INTEGRATION") {
        return None;
    }
    let port: u16 = std::env::var("PG_CONTRACT_PORT")
        .unwrap_or_else(|_| "55432".to_string())
        .parse()
        .expect("port");
    let mut config = ConnectionConfig::new_postgres("127.0.0.1", port, "zqlz", "zqlz");
    config.password = Some("zqlz".to_string());
    Some(
        PostgresDriver::new()
            .connect(&config)
            .await
            .expect("connect to postgres"),
    )
}

async fn exec(connection: &Arc<dyn Connection>, sql: &str) {
    connection
        .execute(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("exec failed ({sql}): {error}"));
}

/// Every generated statement ends its line with `;`.
async fn exec_script(connection: &Arc<dyn Connection>, script: &str) {
    for statement in script.split_inclusive(";\n") {
        exec(connection, statement.trim()).await;
    }
}

async fn scalar(connection: &Arc<dyn Connection>, sql: &str) -> String {
    let result = connection
        .query(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("query failed ({sql}): {error}"));
    result
        .rows
        .first()
        .and_then(|row| row.get(0))
        .map(|value| value.to_string())
        .unwrap_or_default()
}

async fn recreate_schema(connection: &Arc<dyn Connection>, schema: &str) {
    exec(
        connection,
        &format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
    )
    .await;
    exec(connection, &format!("CREATE SCHEMA {schema}")).await;
}

fn introspection(connection: &Arc<dyn Connection>) -> &dyn SchemaIntrospection {
    connection
        .as_schema_introspection()
        .expect("postgres exposes schema introspection")
}

async fn ddl(
    connection: &Arc<dyn Connection>,
    object_type: ObjectType,
    schema: &str,
    name: &str,
    signature: Option<&str>,
) -> String {
    let object = DatabaseObject {
        object_type,
        schema: Some(schema.to_string()),
        name: name.to_string(),
        signature: signature.map(str::to_string),
    };
    introspection(connection)
        .generate_ddl(&object)
        .await
        .unwrap_or_else(|error| panic!("generate_ddl({object:?}) failed: {error}"))
}

/// Everything the catalog knows about one table that its DDL has to carry over.
async fn table_facts(connection: &Arc<dyn Connection>, schema: &str, table: &str) -> String {
    scalar(
        connection,
        &format!(
            "SELECT jsonb_pretty(jsonb_build_object(
                'kind', c.relkind, 'persistence', c.relpersistence, 'options', c.reloptions,
                'row_security', c.relrowsecurity, 'forced', c.relforcerowsecurity,
                'replica_identity', c.relreplident, 'comment', obj_description(c.oid, 'pg_class'),
                'partition_key', pg_get_partkeydef(c.oid),
                'bound', pg_get_expr(c.relpartbound, c.oid),
                'parents', (SELECT jsonb_agg(inhparent::regclass::text ORDER BY inhseqno)
                            FROM pg_inherits WHERE inhrelid = c.oid),
                'columns', (SELECT jsonb_agg(jsonb_build_array(
                                a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull,
                                a.attislocal, a.attidentity, a.attgenerated,
                                a.attcollation::regcollation::text, a.attfdwoptions,
                                pg_get_expr(d.adbin, d.adrelid), col_description(c.oid, a.attnum),
                                (SELECT jsonb_build_array(q.seqstart, q.seqincrement, q.seqmin,
                                                          q.seqmax, q.seqcache, q.seqcycle)
                                 FROM pg_depend dep JOIN pg_sequence q ON q.seqrelid = dep.objid
                                 WHERE dep.refobjid = c.oid AND dep.refobjsubid = a.attnum
                                   AND dep.deptype = 'i'))
                                ORDER BY a.attnum)
                            FROM pg_attribute a
                            LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
                            WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
                'constraints', (SELECT jsonb_agg(jsonb_build_array(
                                    conname, conislocal, pg_get_constraintdef(oid)) ORDER BY conname)
                                FROM pg_constraint WHERE conrelid = c.oid AND contype <> 'n'),
                'indexes', (SELECT jsonb_agg(jsonb_build_array(
                                pg_get_indexdef(i.indexrelid), i.indisvalid,
                                obj_description(i.indexrelid, 'pg_class'),
                                (SELECT inhparent::regclass::text FROM pg_inherits
                                 WHERE inhrelid = i.indexrelid))
                                ORDER BY pg_get_indexdef(i.indexrelid))
                            FROM pg_index i WHERE i.indrelid = c.oid),
                'policies', (SELECT jsonb_agg(to_jsonb(p) ORDER BY policyname) FROM pg_policies p
                             WHERE p.schemaname = n.nspname AND p.tablename = c.relname)
             ))
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = '{schema}' AND c.relname = '{table}'"
        ),
    )
    .await
}

#[tokio::test]
async fn generated_table_ddl_recreates_the_same_tables() {
    let Some(connection) = connect().await else {
        return;
    };
    const SCHEMA: &str = "ddl_round_trip";
    // In the order they have to be created again.
    const TABLES: &[&str] = &[
        "customers",
        "odd \"name\"",
        "scratch",
        "parent",
        "child",
        "events",
        "events_2026",
        "events_default",
        "secured",
        "remote",
    ];

    recreate_schema(&connection, SCHEMA).await;
    exec(
        &connection,
        "DROP SERVER IF EXISTS ddl_round_trip_srv CASCADE",
    )
    .await;
    exec(
        &connection,
        "DROP FOREIGN DATA WRAPPER IF EXISTS ddl_round_trip_fdw CASCADE",
    )
    .await;
    for statement in [
        "CREATE FOREIGN DATA WRAPPER ddl_round_trip_fdw",
        "CREATE SERVER ddl_round_trip_srv FOREIGN DATA WRAPPER ddl_round_trip_fdw",
        "CREATE TYPE ddl_round_trip.mood AS ENUM ('sad', 'it''s ok')",
        "CREATE DOMAIN ddl_round_trip.zip AS text CHECK (VALUE <> '')",
        "CREATE TYPE ddl_round_trip.address AS (street text, zip ddl_round_trip.zip)",
        "CREATE TABLE ddl_round_trip.customers (
            id bigint GENERATED ALWAYS AS IDENTITY (START WITH 100 INCREMENT BY 10) PRIMARY KEY,
            small smallint GENERATED BY DEFAULT AS IDENTITY,
            down int GENERATED ALWAYS AS IDENTITY (INCREMENT BY -1 CYCLE),
            serial_no serial,
            name varchar(80) COLLATE \"C\" DEFAULT 'x''y' NOT NULL,
            mood ddl_round_trip.mood DEFAULT 'sad',
            moods ddl_round_trip.mood[],
            home ddl_round_trip.address,
            upper_name text GENERATED ALWAYS AS (upper(name)) STORED,
            during tstzrange,
            CONSTRAINT no_overlap EXCLUDE USING gist (during WITH &&)
        )",
        "CREATE INDEX customers_lower ON ddl_round_trip.customers (lower(name) DESC NULLS LAST) WHERE id > 0",
        "COMMENT ON TABLE ddl_round_trip.customers IS 'All the customer''s'",
        "COMMENT ON COLUMN ddl_round_trip.customers.name IS 'Display name'",
        "COMMENT ON INDEX ddl_round_trip.customers_lower IS 'search'",
        "CREATE TABLE ddl_round_trip.\"odd \"\"name\"\"\" (\"a b\" int)",
        "COMMENT ON COLUMN ddl_round_trip.\"odd \"\"name\"\"\".\"a b\" IS 'spaced'",
        "CREATE UNLOGGED TABLE ddl_round_trip.scratch (a int) WITH (fillfactor = 70, autovacuum_enabled = false)",
        "ALTER TABLE ddl_round_trip.scratch REPLICA IDENTITY FULL",
        "CREATE TABLE ddl_round_trip.parent (id int NOT NULL, note text)",
        "CREATE TABLE ddl_round_trip.child (extra int) INHERITS (ddl_round_trip.parent)",
        "CREATE TABLE ddl_round_trip.events (id int NOT NULL, at date NOT NULL, kind text, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
        "CREATE INDEX events_kind ON ddl_round_trip.events (kind)",
        "CREATE TABLE ddl_round_trip.events_2026 PARTITION OF ddl_round_trip.events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "CREATE INDEX events_2026_local ON ddl_round_trip.events_2026 (at)",
        "CREATE TABLE ddl_round_trip.events_default PARTITION OF ddl_round_trip.events DEFAULT",
        "CREATE TABLE ddl_round_trip.secured (id int PRIMARY KEY, owner text)",
        "ALTER TABLE ddl_round_trip.secured ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE ddl_round_trip.secured FORCE ROW LEVEL SECURITY",
        "CREATE POLICY own_rows ON ddl_round_trip.secured FOR SELECT USING (owner = current_user)",
        "CREATE POLICY no_blanks ON ddl_round_trip.secured AS RESTRICTIVE FOR INSERT TO zqlz WITH CHECK (owner <> '')",
        "CREATE FOREIGN TABLE ddl_round_trip.remote (id int OPTIONS (column_name 'ID'), t text COLLATE \"C\") SERVER ddl_round_trip_srv OPTIONS (table_name 'orders')",
    ] {
        exec(&connection, statement).await;
    }

    let mut before = BTreeMap::new();
    let mut types = Vec::new();
    let mut scripts = Vec::new();
    for table in TABLES {
        before.insert(*table, table_facts(&connection, SCHEMA, table).await);
        let schema = introspection(&connection);
        for statement in schema
            .generate_column_type_ddl(Some(SCHEMA), table)
            .await
            .expect("column types")
        {
            if !types.contains(&statement) {
                types.push(statement);
            }
        }
        let sequences = schema
            .generate_column_sequence_ddl(Some(SCHEMA), table)
            .await
            .expect("column sequences");
        let table_ddl = ddl(&connection, ObjectType::Table, SCHEMA, table, None).await;
        let after_rows = schema
            .generate_table_trigger_ddl(Some(SCHEMA), table)
            .await
            .expect("triggers and policies");
        scripts.push([sequences, vec![table_ddl], after_rows].concat());
    }

    recreate_schema(&connection, SCHEMA).await;
    for statement in &types {
        exec(&connection, statement).await;
    }
    for script in scripts.iter().flatten() {
        exec_script(&connection, script).await;
    }

    for table in TABLES {
        let after = table_facts(&connection, SCHEMA, table).await;
        assert_eq!(after, before[table], "{table} changed in the round trip");
    }
}

#[tokio::test]
async fn generated_type_routine_and_index_ddl_recreates_the_same_objects() {
    let Some(connection) = connect().await else {
        return;
    };
    const SCHEMA: &str = "ddl_objects";
    recreate_schema(&connection, SCHEMA).await;
    for statement in [
        "CREATE DOMAIN ddl_objects.code AS text COLLATE \"C\" DEFAULT 'a' NOT NULL
            CONSTRAINT not_blank CHECK (VALUE <> '') CONSTRAINT short CHECK (length(VALUE) < 10)",
        "CREATE TYPE ddl_objects.speed AS RANGE (subtype = float8, subtype_diff = float8mi)",
        "CREATE TYPE ddl_objects.words AS RANGE (subtype = text, collation = \"C\")",
        "CREATE TYPE ddl_objects.pair AS (a text COLLATE \"C\", b numeric(5,2))",
        "CREATE AGGREGATE ddl_objects.total(int) (sfunc = int4pl, stype = int, initcond = '0')",
        "CREATE AGGREGATE ddl_objects.tally(*) (sfunc = int8inc, stype = int8, initcond = '0')",
        "CREATE TABLE ddl_objects.logs (at date, kind text) PARTITION BY RANGE (at)",
        "CREATE TABLE ddl_objects.logs_all PARTITION OF ddl_objects.logs DEFAULT",
        "CREATE INDEX \"Logs Kind\" ON ddl_objects.logs (kind)",
    ] {
        exec(&connection, statement).await;
    }

    let cases = [
        (
            ObjectType::Type,
            "code",
            None,
            "DROP DOMAIN ddl_objects.code",
            "SELECT format_type(typbasetype, typtypmod) || typnotnull || typdefault
                || typcollation::regcollation
                || (SELECT string_agg(conname || pg_get_constraintdef(oid), ',' ORDER BY conname)
                    FROM pg_constraint WHERE contypid = t.oid)
             FROM pg_type t WHERE oid = 'ddl_objects.code'::regtype",
        ),
        (
            ObjectType::Type,
            "speed",
            None,
            "DROP TYPE ddl_objects.speed",
            "SELECT rngsubtype::regtype::text || rngsubdiff FROM pg_range
             WHERE rngtypid = 'ddl_objects.speed'::regtype",
        ),
        (
            ObjectType::Type,
            "words",
            None,
            "DROP TYPE ddl_objects.words",
            "SELECT rngsubtype::regtype::text || rngcollation::regcollation FROM pg_range
             WHERE rngtypid = 'ddl_objects.words'::regtype",
        ),
        (
            ObjectType::Type,
            "pair",
            None,
            "DROP TYPE ddl_objects.pair",
            "SELECT string_agg(attname || format_type(atttypid, atttypmod)
                || attcollation::regcollation, ',' ORDER BY attnum)
             FROM pg_attribute WHERE attrelid = 'ddl_objects.pair'::regclass",
        ),
        (
            ObjectType::Function,
            "total",
            Some("integer"),
            "DROP AGGREGATE ddl_objects.total(int)",
            "SELECT ddl_objects.total(g) FROM generate_series(1, 4) g",
        ),
        (
            ObjectType::Function,
            "tally",
            None,
            "DROP AGGREGATE ddl_objects.tally(*)",
            "SELECT ddl_objects.tally(*) FROM generate_series(1, 4) g",
        ),
        (
            ObjectType::Index,
            "Logs Kind",
            None,
            "DROP INDEX ddl_objects.\"Logs Kind\"",
            "SELECT string_agg(indexrelid::regclass || ':' || indisvalid, ',' ORDER BY indrelid)
             FROM pg_index WHERE indrelid IN ('ddl_objects.logs'::regclass, 'ddl_objects.logs_all'::regclass)",
        ),
    ];
    for (object_type, name, signature, drop, facts) in cases {
        let before = scalar(&connection, facts).await;
        assert!(!before.is_empty(), "{name} has facts to compare");
        let statement = ddl(&connection, object_type, SCHEMA, name, signature).await;
        exec(&connection, drop).await;
        exec(&connection, &statement).await;
        assert_eq!(scalar(&connection, facts).await, before, "{statement}");
    }
}

#[tokio::test]
async fn reported_metadata_matches_the_server() {
    let Some(connection) = connect().await else {
        return;
    };
    const SCHEMA: &str = "metadata_live";
    recreate_schema(&connection, SCHEMA).await;
    for statement in [
        "CREATE SEQUENCE metadata_live.odd AS smallint INCREMENT BY -2 MINVALUE -100 MAXVALUE 50 START 50",
        "COMMENT ON SEQUENCE metadata_live.odd IS 'counts down'",
        "CREATE TABLE metadata_live.rooms (
            id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            name text,
            during tstzrange,
            CONSTRAINT rooms_free EXCLUDE USING gist (during WITH &&)
        )",
        "COMMENT ON COLUMN metadata_live.rooms.name IS 'Door sign'",
        "CREATE INDEX rooms_name ON metadata_live.rooms (name)",
        "COMMENT ON INDEX metadata_live.rooms_name IS 'by sign'",
        "CREATE VIEW metadata_live.room_names AS SELECT name FROM metadata_live.rooms",
        "COMMENT ON VIEW metadata_live.room_names IS 'signs only'",
        "CREATE MATERIALIZED VIEW metadata_live.room_count AS SELECT count(*) AS n FROM metadata_live.rooms",
        "COMMENT ON MATERIALIZED VIEW metadata_live.room_count IS 'how many'",
        "CREATE TYPE metadata_live.span AS RANGE (subtype = int)",
        "CREATE FUNCTION metadata_live.greet(OUT said text, who text, greeting text DEFAULT 'hi, there', times int DEFAULT 2)
            LANGUAGE sql AS $$ SELECT greeting || who $$",
    ] {
        exec(&connection, statement).await;
    }
    exec(&connection, "SELECT nextval('metadata_live.odd')").await;
    let schema = introspection(&connection);

    let sequences = schema
        .list_sequences(Some(SCHEMA))
        .await
        .expect("sequences");
    let [odd] = sequences.as_slice() else {
        panic!("the identity column's sequence belongs to its column: {sequences:?}");
    };
    assert_eq!(
        (
            odd.data_type.as_str(),
            odd.start_value,
            odd.increment_by,
            odd.min_value,
            odd.max_value,
            odd.current_value,
            odd.owner.as_deref(),
            odd.comment.as_deref(),
        ),
        (
            "smallint",
            50,
            -2,
            -100,
            50,
            Some(50),
            Some("zqlz"),
            Some("counts down"),
        )
    );

    let name_comment = |columns: &[ColumnInfo]| {
        let column = columns
            .iter()
            .find(|column| column.name == "name")
            .expect("name column");
        column.comment.clone()
    };
    let expected = Some("Door sign".to_string());
    let rooms = schema
        .get_table(Some(SCHEMA), "rooms")
        .await
        .expect("rooms");
    assert_eq!(name_comment(&rooms.columns), expected);
    let all = schema
        .list_all_columns(Some(SCHEMA))
        .await
        .expect("all columns")
        .expect("listed in one query");
    assert_eq!(name_comment(&all["rooms"]), expected);
    assert_eq!(
        rooms.columns[2].comment, None,
        "a column without a comment stays without one"
    );

    let index = rooms
        .indexes
        .iter()
        .find(|index| index.name == "rooms_name")
        .expect("rooms_name");
    assert_eq!(index.comment.as_deref(), Some("by sign"));

    let exclusion = rooms
        .constraints
        .iter()
        .find(|constraint| constraint.name == "rooms_free")
        .expect("the exclusion constraint is listed");
    assert_eq!(exclusion.constraint_type, ConstraintType::Exclusion);
    assert_eq!(
        exclusion.definition.as_deref(),
        Some("EXCLUDE USING gist (during WITH &&)")
    );

    let views = schema.list_views(Some(SCHEMA)).await.expect("views");
    assert_eq!(views[0].comment.as_deref(), Some("signs only"));
    let materialized = schema
        .list_materialized_views(Some(SCHEMA))
        .await
        .expect("materialized views");
    assert_eq!(materialized[0].comment.as_deref(), Some("how many"));

    let functions = schema
        .list_functions(Some(SCHEMA))
        .await
        .expect("functions");
    assert_eq!(
        functions.len(),
        1,
        "the constructors of a range type are part of the type"
    );
    let defaults: Vec<_> = functions[0]
        .parameters
        .iter()
        .map(|parameter| {
            (
                parameter.name.as_deref(),
                parameter.default_value.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        defaults,
        [
            (Some("said"), None),
            (Some("who"), None),
            (Some("greeting"), Some("'hi, there'::text")),
            (Some("times"), Some("2")),
        ]
    );
}

#[tokio::test]
async fn an_inheriting_table_is_not_listed_as_a_partition() {
    let Some(connection) = connect().await else {
        return;
    };
    const SCHEMA: &str = "inherits_live";
    recreate_schema(&connection, SCHEMA).await;
    for statement in [
        "CREATE TABLE inherits_live.base (id int)",
        "CREATE TABLE inherits_live.derived () INHERITS (inherits_live.base)",
        "CREATE TABLE inherits_live.whole (id int) PARTITION BY LIST (id)",
        "CREATE TABLE inherits_live.part PARTITION OF inherits_live.whole DEFAULT",
    ] {
        exec(&connection, statement).await;
    }

    let schema = introspection(&connection);
    let extended = schema
        .list_tables_extended(Some(SCHEMA))
        .await
        .expect("extended tables");
    let panel = schema
        .list_objects_panel_data_for_kind(Some(SCHEMA), "table")
        .await
        .expect("tables of the objects panel");
    for data in [extended, panel] {
        let partition_of = |name: &str| {
            data.rows
                .iter()
                .find(|row| row.name == name)
                .and_then(|row| row.values.get("partition_of"))
                .cloned()
                .unwrap_or_else(|| panic!("{name} has a partition_of value"))
        };
        assert_eq!(partition_of("derived"), "-");
        assert_eq!(partition_of("part"), "inherits_live.whole");
    }
}

#[tokio::test]
async fn initial_objects_panel_tables_match_the_per_kind_inventory() {
    let Some(connection) = connect().await else {
        return;
    };
    const SCHEMA: &str = "table_inventory_live";
    recreate_schema(&connection, SCHEMA).await;
    for statement in [
        "CREATE TABLE table_inventory_live.plain (id int)",
        "CREATE TABLE table_inventory_live.partitioned (id int) PARTITION BY LIST (id)",
        "CREATE FOREIGN DATA WRAPPER table_inventory_live_fdw",
        "CREATE SERVER table_inventory_live_srv FOREIGN DATA WRAPPER table_inventory_live_fdw",
        "CREATE FOREIGN TABLE table_inventory_live.remote (id int) SERVER table_inventory_live_srv",
        "CREATE VIEW table_inventory_live.not_a_table AS SELECT 1 AS id",
    ] {
        exec(&connection, statement).await;
    }

    let schema = introspection(&connection);
    let full = schema.list_tables_extended(Some(SCHEMA)).await.expect("full inventory");
    let tables = schema
        .list_objects_panel_data_for_kind(Some(SCHEMA), "table")
        .await
        .expect("table inventory");
    let identities = |data: zqlz_core::ObjectsPanelData| {
        data.rows
            .into_iter()
            .map(|row| row.object_ref.expect("table reference").identity_key)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let expected = ["plain", "partitioned", "remote"].into_iter().map(|name| {
        ObjectsPanelObjectRef::new("table", name)
            .with_schema_option(Some(SCHEMA.into()))
            .identity_key
    }).collect();
    assert_eq!(identities(full.for_kind_and_scope("table", None)), expected);
    assert_eq!(identities(tables), expected);
    assert_eq!(full.for_kind_and_scope("partitioned_table", None).rows.len(), 1);
    assert_eq!(full.for_kind_and_scope("foreign_table", None).rows.len(), 1);

    exec(&connection, "DROP FOREIGN DATA WRAPPER table_inventory_live_fdw CASCADE").await;
}

#[tokio::test]
async fn saving_a_materialized_view_keeps_its_indexes() {
    let Some(connection) = connect().await else {
        return;
    };
    const SCHEMA: &str = "matview_live";
    recreate_schema(&connection, SCHEMA).await;
    for statement in [
        "CREATE MATERIALIZED VIEW matview_live.totals AS SELECT 1 AS n",
        "CREATE UNIQUE INDEX totals_n ON matview_live.totals (n)",
    ] {
        exec(&connection, statement).await;
    }
    let object = DatabaseObject {
        object_type: ObjectType::MaterializedView,
        schema: Some(SCHEMA.to_string()),
        name: "totals".to_string(),
        signature: None,
    };
    let save = async |definition: &str| {
        apply_object_definition(&connection, &object, definition)
            .await
            .map_err(|error| error.to_string())
    };

    save("CREATE MATERIALIZED VIEW matview_live.totals AS SELECT 2 AS n")
        .await
        .expect("save the view");
    exec(
        &connection,
        "REFRESH MATERIALIZED VIEW CONCURRENTLY matview_live.totals",
    )
    .await;
    assert_eq!(
        scalar(&connection, "SELECT n FROM matview_live.totals").await,
        "2"
    );

    save("CREATE MATERIALIZED VIEW matview_live.totals AS SELECT 3 AS renamed")
        .await
        .expect_err("the index needs column n");
    assert_eq!(
        scalar(&connection, "SELECT n FROM matview_live.totals").await,
        "2",
        "a failed save leaves the view as it was"
    );
}

fn form_field<'a>(spec: &'a ObjectFormSpec, id: &str) -> &'a zqlz_core::ObjectFormField {
    spec.sections
        .iter()
        .flat_map(|section| &section.fields)
        .find(|field| field.id == id)
        .unwrap_or_else(|| panic!("the form has a {id} field"))
}

/// What the app submits when a form is opened and saved with `changes` applied.
fn submitted(
    spec: &ObjectFormSpec,
    changes: &[(&str, ObjectFormValue)],
) -> BTreeMap<String, ObjectFormValue> {
    let mut values: BTreeMap<String, ObjectFormValue> = spec
        .sections
        .iter()
        .flat_map(|section| &section.fields)
        .map(|field| (field.id.clone(), field.default_value.clone()))
        .collect();
    for (id, value) in changes {
        values.insert(id.to_string(), value.clone());
    }
    values
}

#[tokio::test]
async fn enum_and_domain_edit_forms_open_with_the_current_values() {
    let Some(connection) = connect().await else {
        return;
    };
    const SCHEMA: &str = "form_live";
    recreate_schema(&connection, SCHEMA).await;
    for statement in [
        "CREATE TYPE form_live.mood AS ENUM ('sad')",
        "COMMENT ON TYPE form_live.mood IS 'how it''s going'",
        "CREATE DOMAIN form_live.zip AS text CHECK (VALUE <> '')",
        "COMMENT ON DOMAIN form_live.zip IS 'postal'",
    ] {
        exec(&connection, statement).await;
    }

    for (kind, name, comment) in [
        ("enum", "mood", "how it's going"),
        ("domain", "zip", "postal"),
    ] {
        let object_ref =
            ObjectsPanelObjectRef::new(kind, name).with_schema_option(Some(SCHEMA.to_string()));
        let spec = introspection(&connection)
            .object_form_spec(&ObjectFormSpecRequest {
                kind_id: kind.to_string(),
                mode: ObjectFormMode::Edit,
                object_ref: Some(object_ref.clone()),
            })
            .await
            .expect("form spec")
            .expect("an edit form");
        assert_eq!(
            form_field(&spec, "comment").default_value,
            ObjectFormValue::String(comment.to_string())
        );
        assert!(form_field(&spec, "schema").read_only);
        if kind == "domain" {
            assert!(form_field(&spec, "base_type").read_only);
        }

        let save = async |changes: &[(&str, ObjectFormValue)]| {
            let statements = introspection(&connection)
                .generate_object_form_ddl(&ObjectFormDdlRequest {
                    kind_id: kind.to_string(),
                    mode: ObjectFormMode::Edit,
                    object_ref: Some(object_ref.clone()),
                    values: submitted(&spec, changes),
                })
                .await
                .expect("form ddl");
            for statement in &statements {
                exec(&connection, statement).await;
            }
        };
        let stored = format!(
            "SELECT coalesce(obj_description('form_live.{name}'::regtype, 'pg_type'), 'none')"
        );
        save(&[]).await;
        assert_eq!(scalar(&connection, &stored).await, comment);
        save(&[("comment", ObjectFormValue::String(String::new()))]).await;
        assert_eq!(scalar(&connection, &stored).await, "none");
    }
}
