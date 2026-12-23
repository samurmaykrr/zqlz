//! SQL literal formatting for `Value`s (used for cell-update `SET` clauses
//! and default-value DDL rendering).

use zqlz_core::Value;

use super::row_conversion::escape_identifier_pg;

fn value_to_pg_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(v) => if *v { "TRUE" } else { "FALSE" }.to_string(),
        Value::Int8(v) => v.to_string(),
        Value::Int16(v) => v.to_string(),
        Value::Int32(v) => v.to_string(),
        Value::Int64(v) => v.to_string(),
        // A bare `0.1` is numeric, and `real_col = 0.1` compares in float8,
        // where the stored float4 never equals it.
        Value::Float32(v) => format!("'{}'::float4", v),
        // NaN and the infinities must be quoted to be read as float8 values.
        Value::Float64(v) if !v.is_finite() => format!("'{}'", value),
        Value::Float64(_) => value.to_string(),
        Value::String(v) => format!("'{}'", v.replace("'", "''")),
        Value::Bytes(v) => {
            // Convert bytes to hex string for PostgreSQL bytea
            let hex: String = v.iter().map(|b| format!("{:02x}", b)).collect();
            format!("E'\\\\x{}'", hex)
        }
        Value::Uuid(v) => format!("'{}'", v),
        Value::Json(v) => format!("'{}'", v.to_string().replace("'", "''")),
        Value::DateTimeUtc(v) => format!("'{}'", v.to_rfc3339()),
        Value::Date(v) => format!("'{}'", v),
        Value::Time(v) => format!("'{}'", v),
        Value::DateTime(v) => format!("'{}'", v),
        // Emitted unquoted to preserve precision. A non-numeric payload would be
        // injected as SQL, so quote it instead and let Postgres reject the type.
        Value::Decimal(v) => {
            if Value::is_sql_numeric_literal(v) {
                v.to_string()
            } else {
                format!("'{}'", v.replace('\'', "''"))
            }
        }
        Value::Array(arr) => {
            // Format as PostgreSQL array literal: ARRAY[val1, val2, ...]
            let values: Vec<String> = arr.iter().map(value_to_pg_literal).collect();
            format!("ARRAY[{}]", values.join(", "))
        }
    }
}

fn pg_array_cast_type(column_type: Option<&str>, value: &Value) -> Option<String> {
    if let Some(column_type) = column_type {
        let normalized = Value::normalize_data_type(column_type);
        if let Some(element_type) = Value::array_element_type(&normalized) {
            let element_cast = pg_array_element_cast_type(&element_type);
            // Normalizing lowercased the name; recover a user type's spelling.
            let element_cast = match column_type.trim().strip_suffix("[]").map(str::trim) {
                Some(raw) if raw.eq_ignore_ascii_case(&element_cast) => pg_cast_type_name(raw),
                _ => element_cast,
            };
            return Some(format!("{}[]", element_cast));
        }
    }

    let Value::Array(values) = value else {
        return None;
    };

    values
        .iter()
        .find(|value| !value.is_null())
        .map(pg_array_element_cast_type_for_value)
        .map(|element_type| format!("{}[]", element_type))
}

fn pg_array_element_cast_type(element_type: &str) -> String {
    match element_type {
        "text" | "string" => "text",
        "bool" | "boolean" => "bool",
        "int2" | "smallint" => "int2",
        "int4" | "int" | "integer" => "int4",
        "int8" | "bigint" => "int8",
        "float4" | "real" | "float" => "float4",
        "float8" | "double" | "double precision" => "float8",
        "numeric" | "decimal" => "numeric",
        "money" => "money",
        "bytea" | "binary" | "varbinary" => "bytea",
        "uuid" => "uuid",
        "date" => "date",
        "time" => "time",
        "timetz" | "time with time zone" => "timetz",
        "timestamp" | "datetime" => "timestamp",
        "timestamptz" | "timestamp with time zone" => "timestamptz",
        "json" => "json",
        "jsonb" => "jsonb",
        other => other,
    }
    .to_string()
}

fn pg_array_element_cast_type_for_value(value: &Value) -> String {
    match value {
        Value::Bool(_) => "bool",
        Value::Int8(_) | Value::Int16(_) => "int2",
        Value::Int32(_) => "int4",
        Value::Int64(_) => "int8",
        Value::Float32(_) => "float4",
        Value::Float64(_) => "float8",
        Value::Decimal(_) => "numeric",
        Value::Bytes(_) => "bytea",
        Value::Uuid(_) => "uuid",
        Value::Date(_) => "date",
        Value::Time(_) => "time",
        Value::DateTime(_) => "timestamp",
        Value::DateTimeUtc(_) => "timestamptz",
        Value::Json(_) => "jsonb",
        _ => "text",
    }
    .to_string()
}

fn pg_scalar_cast_type(column_type: Option<&str>) -> Option<String> {
    let column_type = column_type?.trim();
    let normalized = Value::normalize_data_type(column_type);

    if Value::is_array_data_type(&normalized) || Value::is_json_data_type(&normalized) {
        return None;
    }

    let base_type = normalized
        .split_once('(')
        .map_or(normalized.as_str(), |(base, _)| base);
    let is_builtin_without_cast = matches!(
        base_type,
        "text"
            | "varchar"
            | "char"
            | "bpchar"
            | "name"
            | "citext"
            | "character varying"
            | "character"
            | "bool"
            | "int2"
            | "int4"
            | "int8"
            | "float4"
            | "float8"
            | "numeric"
            | "uuid"
            | "date"
            | "time"
            | "timetz"
            | "timestamp"
            | "timestamptz"
            | "bytea"
    );

    if is_builtin_without_cast {
        return None;
    }

    Some(pg_cast_type_name(column_type))
}

/// Result-set metadata names a type by its bare `typname`, so a mixed-case
/// `"Status"` arrives as `Status` and would fold to `status` unquoted. Names
/// already quoted, qualified or carrying modifiers are used as given.
fn pg_cast_type_name(type_name: &str) -> String {
    let is_bare_identifier = type_name
        .chars()
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && type_name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_');
    let is_mixed_case = type_name
        .chars()
        .any(|character| character.is_ascii_uppercase())
        && type_name
            .chars()
            .any(|character| character.is_ascii_lowercase());
    if is_bare_identifier && is_mixed_case {
        escape_identifier_pg(type_name)
    } else {
        type_name.to_string()
    }
}

pub(crate) fn value_to_pg_literal_for_type(value: &Value, column_type: Option<&str>) -> String {
    match value {
        Value::Array(values) => {
            let values: Vec<String> = values.iter().map(value_to_pg_literal).collect();
            let array_literal = format!("ARRAY[{}]", values.join(", "));
            match pg_array_cast_type(column_type, value) {
                Some(array_type) => format!("{}::{}", array_literal, array_type),
                None => array_literal,
            }
        }
        Value::Float64(v)
            if column_type
                .is_some_and(|column_type| Value::normalize_data_type(column_type) == "float4") =>
        {
            format!("'{}'::float4", v)
        }
        // PostGIS reads EWKB as bare hex, not in `bytea`'s spelling.
        Value::Bytes(bytes) if column_type.is_some_and(is_postgis_type) => {
            let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
            format!("'{hex}'")
        }
        Value::String(_) => match pg_scalar_cast_type(column_type) {
            Some(column_type) => format!("{}::{}", value_to_pg_literal(value), column_type),
            None => value_to_pg_literal(value),
        },
        _ => value_to_pg_literal(value),
    }
}

pub(crate) fn is_postgis_type(column_type: &str) -> bool {
    let normalized = Value::normalize_data_type(column_type);
    let base = normalized.split('(').next().unwrap_or_default().trim();
    let name = base.rsplit('.').next().unwrap_or_default();
    matches!(name, "geometry" | "geography")
}

pub(crate) fn row_column_type<'a>(
    column_types: &'a [(String, String)],
    column_name: &str,
) -> Option<&'a str> {
    column_types
        .iter()
        .find(|(name, _)| name == column_name)
        .map(|(_, data_type)| data_type.as_str())
}

/// A `WHERE` clause matching a row on these column values, as literals.
///
/// `= NULL` matches nothing, so a NULL is matched with `IS NULL`.
pub(crate) fn pg_row_match_where_clause(
    row_values: &[(String, Value)],
    column_types: &[(String, String)],
) -> String {
    row_values
        .iter()
        .map(|(column, value)| {
            let column_type = row_column_type(column_types, column);
            if value.is_null() {
                format!("{} IS NULL", escape_identifier_pg(column))
            } else if column_type
                .is_some_and(|column_type| Value::normalize_data_type(column_type) == "json")
            {
                // `json` has no equality operator; compare as jsonb.
                format!(
                    "{}::jsonb = {}::jsonb",
                    escape_identifier_pg(column),
                    value_to_pg_literal_for_type(value, column_type)
                )
            } else {
                format!(
                    "{} = {}",
                    escape_identifier_pg(column),
                    value_to_pg_literal_for_type(value, column_type)
                )
            }
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_match_uses_is_null_for_null_values() {
        let row_values = vec![
            ("id".to_string(), Value::Int64(7)),
            ("note".to_string(), Value::Null),
        ];
        assert_eq!(
            pg_row_match_where_clause(&row_values, &[]),
            "\"id\" = 7 AND \"note\" IS NULL"
        );
    }
}
