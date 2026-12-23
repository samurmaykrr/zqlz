//! Row-value decoding (`tokio-postgres` `Row` -> `zqlz_core::Value`) and
//! identifier/table-name escaping.

use std::collections::{BTreeSet, HashMap};

use tokio_postgres::binary_copy::BinaryCopyOutRow;
use tokio_postgres::types::FromSql;
use tokio_postgres::{Client, Column, Error as PgError, Row as PgRow};
use zqlz_core::{ColumnMeta, Result, Row, Value, ZqlzError};

use super::money::{MONEY_PROBE_SQL, MoneyFormat, MoneyFormatCache};
use super::pg_value::{
    PgArrayValue, PgBinaryDisplayString, PgCompositeValue, PgFallbackBytes, PgFallbackString,
    PgInetString, PgJsonValue, PgNumericString, PgTemporal, PgTstzRangeString, PgTsvectorString,
};
use super::value_format::{is_postgres_composite_array_type, is_postgres_composite_type};
use super::{format_postgres_error, with_postgres_catalog_savepoint, with_postgres_savepoint};

fn may_contain_money(ty: &postgres_types::Type) -> bool {
    use postgres_types::Kind;
    ty.name() == "money"
        || match ty.kind() {
            Kind::Array(inner) | Kind::Domain(inner) => may_contain_money(inner),
            Kind::Composite(fields) => fields.iter().any(|field| may_contain_money(field.type_())),
            _ => false,
        }
}

/// The session's `money` layout, probed from the server on first use and then
/// cached on the connection. Only results that can hold money pay for the probe.
/// A probe that fails or can't be parsed caches the C-locale form (warned once)
/// until the cache is next invalidated, instead of re-probing every result.
pub(crate) async fn money_format_for(
    client: &Client,
    cache: &MoneyFormatCache,
    columns: &[tokio_postgres::Column],
) -> MoneyFormat {
    if !columns
        .iter()
        .any(|column| may_contain_money(column.type_()))
    {
        return MoneyFormat::default();
    }
    if let Some(format) = cache.lock().unwrap_or_else(|e| e.into_inner()).clone() {
        return format;
    }

    let probe = with_postgres_catalog_savepoint(client, |_| async {
        client
            .query_one(MONEY_PROBE_SQL, &[])
            .await
            .map_err(|error| ZqlzError::Query(format_postgres_error(&error)))
    });
    let format = match probe.await {
        Ok(row) => match (
            row.try_get::<_, String>(0),
            row.try_get::<_, String>(1),
            row.try_get::<_, String>(2),
        ) {
            (Ok(large), Ok(negative), Ok(small)) => {
                MoneyFormat::parse_probe(&large, &negative, &small)
            }
            _ => None,
        }
        .unwrap_or_else(|| {
            tracing::warn!("money format probe returned an unrecognised layout; showing money in the C-locale form");
            MoneyFormat::default()
        }),
        Err(error) => {
            tracing::warn!(%error, "money format probe failed; showing money in the C-locale form");
            MoneyFormat::default()
        }
    };
    *cache.lock().unwrap_or_else(|e| e.into_inner()) = Some(format.clone());
    format
}

/// A row in binary form, from a query or from a `COPY`.
pub(crate) trait BinaryRow {
    fn cell<'a, T: FromSql<'a>>(&'a self, idx: usize) -> std::result::Result<T, PgError>;
}

impl BinaryRow for PgRow {
    fn cell<'a, T: FromSql<'a>>(&'a self, idx: usize) -> std::result::Result<T, PgError> {
        self.try_get(idx)
    }
}

impl BinaryRow for BinaryCopyOutRow {
    fn cell<'a, T: FromSql<'a>>(&'a self, idx: usize) -> std::result::Result<T, PgError> {
        self.try_get(idx)
    }
}

/// Convert PostgreSQL row value to our Value type
///
/// A value that fails to decode is never shown as NULL: it is logged and kept
/// as its raw bytes so the cell still tells the user something is there.
pub(crate) fn postgres_to_value(
    row: &impl BinaryRow,
    column: &Column,
    idx: usize,
) -> Result<Value> {
    match decode_value(row, column, idx) {
        Ok(value) => Ok(value),
        Err(error) => {
            tracing::warn!(
                column = column.name(),
                pg_type = column.type_().name(),
                %error,
                "failed to decode PostgreSQL value; showing raw bytes"
            );
            Ok(row
                .cell::<Option<PgFallbackBytes>>(idx)
                .ok()
                .flatten()
                .map(|value| Value::Bytes(value.0))
                .unwrap_or(Value::Null))
        }
    }
}

fn decode_value(
    row: &impl BinaryRow,
    col: &Column,
    idx: usize,
) -> std::result::Result<Value, PgError> {
    let type_name = col.type_().name();

    // Composite types have user-chosen names, so they are matched by kind and
    // must be checked before the name-based arms.
    if is_postgres_composite_type(col.type_()) || is_postgres_composite_array_type(col.type_()) {
        return Ok(row
            .cell::<Option<PgCompositeValue>>(idx)?
            .map(|value| value.0)
            .unwrap_or(Value::Null));
    }

    // Try to extract value based on type
    let value = match type_name {
        "bool" => row
            .cell::<Option<bool>>(idx)?
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        "int2" | "smallint" => row
            .cell::<Option<i16>>(idx)?
            .map(Value::Int16)
            .unwrap_or(Value::Null),
        "int4" | "int" | "integer" => row
            .cell::<Option<i32>>(idx)?
            .map(Value::Int32)
            .unwrap_or(Value::Null),
        "int8" | "bigint" => row
            .cell::<Option<i64>>(idx)?
            .map(Value::Int64)
            .unwrap_or(Value::Null),
        "float4" | "real" => row
            .cell::<Option<f32>>(idx)?
            .map(Value::Float32)
            .unwrap_or(Value::Null),
        "float8" | "double precision" => row
            .cell::<Option<f64>>(idx)?
            .map(Value::Float64)
            .unwrap_or(Value::Null),
        // `"char"` is a single byte on the wire, which String refuses to decode.
        "char" => row
            .cell::<Option<i8>>(idx)?
            .map(|byte| Value::String(char::from(byte as u8).to_string()))
            .unwrap_or(Value::Null),
        "text" | "varchar" | "bpchar" | "name" => row
            .cell::<Option<String>>(idx)?
            .map(Value::String)
            .unwrap_or(Value::Null),
        "bytea" => row
            .cell::<Option<Vec<u8>>>(idx)?
            .map(Value::Bytes)
            .unwrap_or(Value::Null),
        // PostGIS sends EWKB, which the fallback below would take for text whenever it happens to
        // be valid UTF-8, as `POINT(2 2)` is.
        "geometry" | "geography" => row
            .cell::<Option<PgFallbackBytes>>(idx)?
            .map(|value| Value::Bytes(value.0))
            .unwrap_or(Value::Null),
        "uuid" => row
            .cell::<Option<uuid::Uuid>>(idx)?
            .map(Value::Uuid)
            .unwrap_or(Value::Null),
        "json" | "jsonb" => row
            .cell::<Option<PgJsonValue>>(idx)?
            .map(|value| value.0)
            .unwrap_or(Value::Null),
        "date" | "timestamp" | "timestamptz" => row
            .cell::<Option<PgTemporal>>(idx)?
            .map(|value| value.0)
            .unwrap_or(Value::Null),
        "time" => row
            .cell::<Option<PgTemporal>>(idx)?
            .map(|value| value.0)
            .unwrap_or(Value::Null),
        "numeric" | "decimal" => row
            .cell::<Option<PgNumericString>>(idx)?
            .map(|value| Value::Decimal(value.0))
            .unwrap_or(Value::Null),
        "inet" | "cidr" => row
            .cell::<Option<PgInetString>>(idx)?
            .map(|value| Value::String(value.0))
            .unwrap_or(Value::Null),
        "tsvector" => row
            .cell::<Option<PgTsvectorString>>(idx)?
            .map(|value| Value::String(value.0))
            .unwrap_or(Value::Null),
        "tstzrange" => row
            .cell::<Option<PgTstzRangeString>>(idx)?
            .map(|value| Value::String(value.0))
            .unwrap_or(Value::Null),
        "hstore" | "macaddr" | "macaddr8" | "point" | "line" | "lseg" | "box" | "path"
        | "polygon" | "circle" | "int4range" | "int8range" | "numrange" | "tsrange"
        | "daterange" | "money" | "interval" | "timetz" | "bit" | "varbit" | "oid" | "xid"
        | "cid" | "regclass" | "regtype" | "regproc" | "regprocedure" | "regoper"
        | "regoperator" | "regnamespace" | "regrole" | "regconfig" | "regdictionary"
        | "regcollation" | "xid8" | "jsonpath" | "ltree" | "lquery" | "ltxtquery" | "pg_lsn"
        | "vector" | "halfvec" | "sparsevec" | "int4multirange" | "int8multirange"
        | "nummultirange" | "tsmultirange" | "tstzmultirange" | "datemultirange" | "tsquery"
        | "txid_snapshot" | "pg_snapshot" => row
            .cell::<Option<PgBinaryDisplayString>>(idx)?
            .map(|value| Value::String(value.0))
            .unwrap_or(Value::Null),
        // Array types: one decoder handles NULL elements and any dimensionality.
        _ if matches!(col.type_().kind(), postgres_types::Kind::Array(_)) => row
            .cell::<Option<PgArrayValue>>(idx)?
            .map(|value| value.0)
            .unwrap_or(Value::Null),
        _ => {
            // Fallback for custom PostgreSQL types: enums and text-like domains decode as
            // UTF-8. Types with a non-UTF-8 binary payload are preserved as raw bytes so
            // real values never silently collapse to NULL.
            match row.cell::<Option<PgFallbackString>>(idx) {
                Ok(value) => value
                    .map(|value| Value::String(value.0))
                    .unwrap_or(Value::Null),
                Err(_) => row
                    .cell::<Option<PgFallbackBytes>>(idx)
                    .ok()
                    .flatten()
                    .map(|value| Value::Bytes(value.0))
                    .unwrap_or(Value::Null),
            }
        }
    };

    Ok(value)
}

/// OID alias types that psql shows by name but the binary protocol sends as a bare OID.
pub(crate) const OID_ALIAS_TYPES: &[&str] = &[
    "regclass",
    "regtype",
    "regproc",
    "regprocedure",
    "regoper",
    "regoperator",
    "regnamespace",
    "regrole",
    "regconfig",
    "regdictionary",
    "regcollation",
];

/// The name lookups a result needs: (column index, alias type, distinct OIDs)
/// for every OID alias column that holds at least one OID.
fn oid_alias_lookups(columns: &[ColumnMeta], rows: &[Row]) -> Vec<(usize, &'static str, Vec<u32>)> {
    columns
        .iter()
        .enumerate()
        .filter_map(|(idx, column)| {
            let type_name = OID_ALIAS_TYPES
                .iter()
                .find(|name| **name == column.data_type)?;
            let oids: Vec<u32> = rows
                .iter()
                .filter_map(|row| match row.values.get(idx) {
                    Some(Value::String(oid)) => oid.parse().ok(),
                    _ => None,
                })
                .collect::<BTreeSet<u32>>()
                .into_iter()
                .collect();
            (!oids.is_empty()).then_some((idx, *type_name, oids))
        })
        .collect()
}

/// Replace the OIDs decoded for `regclass`-style columns with the names the
/// server prints for them (`19306` -> `zqlz_lab.orders_2025`), one lookup per
/// such column. Values stay as OIDs if the lookup fails.
pub(crate) async fn resolve_oid_alias_names(
    client: &Client,
    columns: &[ColumnMeta],
    rows: &mut [Row],
) {
    let lookups = oid_alias_lookups(columns, rows);
    if lookups.is_empty() {
        return;
    }
    // The casts themselves never error (unknown OIDs print as numbers), but a
    // cancel or statement_timeout can still fail a lookup mid-transaction. Each
    // lookup gets its own savepoint inside the guarded block so one failure
    // neither aborts the transaction nor stops the other columns.
    let resolved = with_postgres_catalog_savepoint(client, |in_transaction| async move {
        for (idx, type_name, oids) in &lookups {
            let lookup = async {
                let sql = format!("SELECT o, o::{type_name}::text FROM unnest($1::oid[]) AS o");
                client
                    .query(&sql, &[oids])
                    .await
                    .map_err(|error| ZqlzError::Query(format_postgres_error(&error)))
            };
            let name_rows = if in_transaction {
                with_postgres_savepoint(client, "zqlz_oid_alias", lookup).await
            } else {
                lookup.await
            };
            let name_rows = match name_rows {
                Ok(name_rows) => name_rows,
                Err(error) => {
                    tracing::warn!(%error, type_name, "OID alias name lookup failed; showing OIDs");
                    continue;
                }
            };
            let names: HashMap<u32, String> = name_rows
                .iter()
                .filter_map(|row| Some((row.try_get(0).ok()?, row.try_get(1).ok()?)))
                .collect();
            for row in rows.iter_mut() {
                if let Some(Value::String(value)) = row.values.get_mut(*idx)
                    && let Some(name) = value.parse().ok().and_then(|oid: u32| names.get(&oid))
                {
                    *value = name.clone();
                }
            }
        }
        Ok(())
    });
    if let Err(error) = resolved.await {
        tracing::warn!(%error, "OID alias name lookup failed; showing OIDs");
    }
}

/// Escape a PostgreSQL identifier (column name, etc.)
pub(crate) fn escape_identifier_pg(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace("\"", "\"\""))
}

/// Escape a table name which may include schema (e.g., "schema.table")
pub(crate) fn escape_table_name_pg(table_name: &str) -> String {
    if table_name.contains('.') {
        // Handle schema.table format
        let parts: Vec<&str> = table_name.splitn(2, '.').collect();
        if parts.len() == 2 {
            format!(
                "{}.{}",
                escape_identifier_pg(parts[0]),
                escape_identifier_pg(parts[1])
            )
        } else {
            escape_identifier_pg(table_name)
        }
    } else {
        escape_identifier_pg(table_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(data_type: &str) -> ColumnMeta {
        ColumnMeta {
            data_type: data_type.to_string(),
            ..Default::default()
        }
    }

    fn row(values: Vec<Value>) -> Row {
        Row::new(Vec::new(), values)
    }

    #[test]
    fn oid_alias_lookups_cover_only_alias_columns_holding_oids() {
        let text = |value: &str| Value::String(value.to_string());
        let columns = [column("text"), column("regclass"), column("regtype")];
        let rows = [
            row(vec![text("17"), text("1259"), Value::Null]),
            row(vec![text("18"), text("16"), Value::Null]),
            row(vec![text("19"), text("1259"), Value::Null]),
        ];
        assert_eq!(
            oid_alias_lookups(&columns, &rows),
            vec![(1, "regclass", vec![16, 1259])]
        );
        assert!(oid_alias_lookups(&columns[..1], &rows).is_empty());
        assert!(oid_alias_lookups(&columns, &[]).is_empty());
    }
}
