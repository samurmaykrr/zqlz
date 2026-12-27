//! Conversion between DuckDB values and types and the shared ones.

use chrono::{DateTime, Duration, NaiveDate, NaiveTime};
use duckdb::core::{LogicalTypeHandle, LogicalTypeId};
use duckdb::types::{TimeUnit, ToSqlOutput, Value as DuckValue};
use zqlz_core::Value;

/// How a result column has to be selected for its value to arrive intact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transfer {
    /// The client library reads the type as it is.
    Native,
    /// Selected as text: the library would lose part of the value (`TIMETZ` loses its offset)
    /// or cannot read it at all (`TIME_NS`).
    Text,
    /// Selected as JSON: `VARIANT`, or a nested type holding one of the types above.
    Json,
}

/// A result column as DuckDB describes it, before the statement runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnShape {
    pub type_name: String,
    pub transfer: Transfer,
    is_uuid: bool,
    is_utc: bool,
}

impl ColumnShape {
    pub fn of(logical_type: &LogicalTypeHandle) -> Self {
        let id = logical_type.id();
        Self {
            type_name: type_name(logical_type),
            transfer: transfer(logical_type),
            is_uuid: id == LogicalTypeId::Uuid,
            is_utc: id == LogicalTypeId::TimestampTZ,
        }
    }

    pub fn read(&self, value: DuckValue) -> Value {
        match (self.transfer, value) {
            (Transfer::Json, DuckValue::Text(text)) => match serde_json::from_str(&text) {
                Ok(serde_json::Value::Array(items)) => {
                    Value::Array(items.into_iter().map(json_element).collect())
                }
                Ok(json) => Value::Json(json),
                Err(_) => Value::String(text),
            },
            (_, DuckValue::Text(text)) if self.is_uuid => uuid::Uuid::parse_str(&text)
                .map(Value::Uuid)
                .unwrap_or(Value::String(text)),
            (_, value) => duckdb_value(value, self.is_utc),
        }
    }
}

/// An element of a list that travelled as JSON, as close as JSON gets to the way the same
/// list reads natively.
fn json_element(element: serde_json::Value) -> Value {
    match element {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(value) => Value::Bool(value),
        serde_json::Value::String(value) => Value::String(value),
        serde_json::Value::Number(number) => match (number.as_i64(), number.as_f64()) {
            (Some(value), _) => Value::Int64(value),
            (None, Some(value)) => Value::Float64(value),
            (None, None) => Value::Decimal(number.to_string()),
        },
        serde_json::Value::Array(items) => {
            Value::Array(items.into_iter().map(json_element).collect())
        }
        object => Value::Json(object),
    }
}

fn transfer(logical_type: &LogicalTypeHandle) -> Transfer {
    match logical_type.id() {
        LogicalTypeId::Variant => Transfer::Json,
        LogicalTypeId::Bit
        | LogicalTypeId::Bignum
        | LogicalTypeId::TimeNs
        | LogicalTypeId::TimeTZ
        | LogicalTypeId::Geometry => Transfer::Text,
        LogicalTypeId::List
        | LogicalTypeId::Array
        | LogicalTypeId::Struct
        | LogicalTypeId::Map
        | LogicalTypeId::Union => {
            let children = (0..logical_type.num_children()).map(|index| logical_type.child(index));
            if children.into_iter().any(|child| {
                child.id() == LogicalTypeId::UHugeint || transfer(&child) != Transfer::Native
            }) {
                Transfer::Json
            } else {
                Transfer::Native
            }
        }
        // A type newer than the client library, such as `TIMESTAMPTZ_NS`.
        LogicalTypeId::Unsupported => Transfer::Text,
        _ => Transfer::Native,
    }
}

/// The type as DuckDB's own `DESCRIBE` spells it, except for the two facts the client library
/// does not expose: an array's size (`INTEGER[?]`) and the labels of an unnamed enum.
fn type_name(logical_type: &LogicalTypeHandle) -> String {
    // JSON and named types are aliases over a physical type.
    if let Some(alias) = logical_type.get_alias().filter(|alias| !alias.is_empty()) {
        return alias;
    }
    let fields = || {
        (0..logical_type.num_children())
            .map(|index| {
                format!(
                    "{} {}",
                    field_name(&logical_type.child_name(index)),
                    type_name(&logical_type.child(index))
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    match logical_type.id() {
        LogicalTypeId::Boolean => "BOOLEAN".into(),
        LogicalTypeId::Tinyint => "TINYINT".into(),
        LogicalTypeId::Smallint => "SMALLINT".into(),
        LogicalTypeId::Integer => "INTEGER".into(),
        LogicalTypeId::Bigint => "BIGINT".into(),
        LogicalTypeId::Hugeint => "HUGEINT".into(),
        LogicalTypeId::UTinyint => "UTINYINT".into(),
        LogicalTypeId::USmallint => "USMALLINT".into(),
        LogicalTypeId::UInteger => "UINTEGER".into(),
        LogicalTypeId::UBigint => "UBIGINT".into(),
        LogicalTypeId::UHugeint => "UHUGEINT".into(),
        LogicalTypeId::Bignum => "BIGNUM".into(),
        LogicalTypeId::Float => "FLOAT".into(),
        LogicalTypeId::Double => "DOUBLE".into(),
        LogicalTypeId::Decimal => format!(
            "DECIMAL({},{})",
            logical_type.decimal_width(),
            logical_type.decimal_scale()
        ),
        LogicalTypeId::Varchar | LogicalTypeId::StringLiteral => "VARCHAR".into(),
        LogicalTypeId::Blob => "BLOB".into(),
        LogicalTypeId::Bit => "BIT".into(),
        LogicalTypeId::Uuid => "UUID".into(),
        LogicalTypeId::Date => "DATE".into(),
        LogicalTypeId::Time => "TIME".into(),
        LogicalTypeId::TimeNs => "TIME_NS".into(),
        LogicalTypeId::TimeTZ => "TIME WITH TIME ZONE".into(),
        LogicalTypeId::Timestamp => "TIMESTAMP".into(),
        LogicalTypeId::TimestampS => "TIMESTAMP_S".into(),
        LogicalTypeId::TimestampMs => "TIMESTAMP_MS".into(),
        LogicalTypeId::TimestampNs => "TIMESTAMP_NS".into(),
        LogicalTypeId::TimestampTZ => "TIMESTAMP WITH TIME ZONE".into(),
        LogicalTypeId::Interval => "INTERVAL".into(),
        LogicalTypeId::Enum => "ENUM".into(),
        LogicalTypeId::Variant => "VARIANT".into(),
        LogicalTypeId::Geometry => match logical_type.geometry_crs() {
            Some(crs) if !crs.is_empty() => format!("GEOMETRY('{}')", crs.replace('\'', "''")),
            _ => "GEOMETRY".into(),
        },
        LogicalTypeId::List => format!("{}[]", type_name(&logical_type.child(0))),
        LogicalTypeId::Array => format!("{}[?]", type_name(&logical_type.child(0))),
        LogicalTypeId::Struct => format!("STRUCT({})", fields()),
        LogicalTypeId::Union => format!("UNION({})", fields()),
        LogicalTypeId::Map => format!(
            "MAP({}, {})",
            type_name(&logical_type.child(0)),
            type_name(&logical_type.child(1))
        ),
        LogicalTypeId::IntegerLiteral => "INTEGER".into(),
        LogicalTypeId::SqlNull => "NULL".into(),
        // A bare `?`, or a type newer than this driver.
        _ => "UNKNOWN".into(),
    }
}

fn field_name(name: &str) -> String {
    let plain = name.starts_with(|first: char| first.is_ascii_lowercase() || first == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain {
        name.to_string()
    } else {
        crate::names::quote(name)
    }
}

/// Reads a cell by DuckDB's own type rather than guessing: guessing `i64`
/// first turned TIMESTAMP into raw microseconds, and nested types (STRUCT,
/// LIST, MAP) matched nothing and came back as NULL.
fn duckdb_value(value: DuckValue, utc: bool) -> Value {
    use duckdb::types::Value as D;
    match value {
        D::Null => Value::Null,
        D::Boolean(b) => Value::Bool(b),
        D::TinyInt(n) => Value::Int8(n),
        D::SmallInt(n) => Value::Int16(n),
        D::Int(n) => Value::Int32(n),
        D::BigInt(n) => Value::Int64(n),
        D::UTinyInt(n) => Value::Int16(n.into()),
        D::USmallInt(n) => Value::Int32(n.into()),
        D::UInt(n) => Value::Int64(n.into()),
        D::UBigInt(n) => {
            i64::try_from(n).map_or_else(|_| Value::Decimal(n.to_string()), Value::Int64)
        }
        D::HugeInt(n) => {
            i64::try_from(n).map_or_else(|_| Value::Decimal(n.to_string()), Value::Int64)
        }
        D::UHugeInt(n) => {
            i64::try_from(n).map_or_else(|_| Value::Decimal(n.to_string()), Value::Int64)
        }
        D::Float(n) => Value::Float32(n),
        D::Double(n) => Value::Float64(n),
        D::Decimal(d) => Value::Decimal(d.to_string()),
        D::Timestamp(unit, ticks) => timestamp(unit, ticks, utc),
        D::Date32(i32::MAX) => Value::String("infinity".into()),
        D::Date32(days) if days == -i32::MAX => Value::String("-infinity".into()),
        D::Date32(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(Duration::days(days.into())))
            .map_or(Value::Int32(days), Value::Date),
        D::Time64(unit, ticks) => {
            let micros = unit.to_micros(ticks);
            // The one time of day chrono has no value for.
            if micros == 86_400_000_000 {
                return Value::String("24:00:00".into());
            }
            u32::try_from(micros / 1_000_000)
                .ok()
                .zip(u32::try_from(micros % 1_000_000 * 1000).ok())
                .and_then(|(seconds, nanos)| {
                    NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos)
                })
                .map_or(Value::Int64(ticks), Value::Time)
        }
        D::Interval {
            months,
            days,
            nanos,
        } => Value::String(format_interval(months, days, nanos)),
        D::Text(s) | D::Enum(s) => Value::String(s),
        D::Blob(b) | D::Geometry(b) => Value::Bytes(b),
        D::List(items) | D::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| duckdb_value(item, utc))
                .collect(),
        ),
        D::Struct(fields) => Value::Json(serde_json::Value::Object(
            fields
                .iter()
                .map(|(key, field)| {
                    (
                        key.clone(),
                        duckdb_value(field.clone(), utc).to_json_value(),
                    )
                })
                .collect(),
        )),
        D::Map(entries) => Value::Json(serde_json::Value::Object(
            entries
                .iter()
                .map(|(key, entry)| {
                    let key = match duckdb_value(key.clone(), utc) {
                        Value::String(s) => s,
                        other => match other.to_json_value() {
                            serde_json::Value::String(s) => s,
                            json => json.to_string(),
                        },
                    };
                    (key, duckdb_value(entry.clone(), utc).to_json_value())
                })
                .collect(),
        )),
        D::Union(inner) => duckdb_value(*inner, utc),
        other => Value::String(format!("{other:?}")),
    }
}

fn timestamp(unit: TimeUnit, ticks: i64, utc: bool) -> Value {
    // DuckDB keeps infinity as the two ends of the range, whatever the unit.
    if ticks == i64::MAX {
        return Value::String("infinity".into());
    }
    if ticks == -i64::MAX {
        return Value::String("-infinity".into());
    }
    let at = match unit {
        TimeUnit::Second => DateTime::from_timestamp(ticks, 0),
        TimeUnit::Millisecond => DateTime::from_timestamp_millis(ticks),
        TimeUnit::Microsecond => DateTime::from_timestamp_micros(ticks),
        TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(ticks)),
    };
    match at {
        Some(at) if utc => Value::DateTimeUtc(at),
        Some(at) => Value::DateTime(at.naive_utc()),
        None => Value::Int64(ticks),
    }
}

/// `1 year 2 months 3 days 04:05:06.5`, the way DuckDB prints intervals.
pub(crate) fn format_interval(months: i32, days: i32, nanos: i64) -> String {
    let mut parts = Vec::new();
    let (years, months) = (months / 12, months % 12);
    for (n, unit) in [(years, "year"), (months, "month"), (days, "day")] {
        if n != 0 {
            parts.push(format!("{n} {unit}{}", if n.abs() == 1 { "" } else { "s" }));
        }
    }
    if nanos != 0 || parts.is_empty() {
        let sign = if nanos < 0 { "-" } else { "" };
        let nanos = nanos.unsigned_abs();
        let seconds = nanos / 1_000_000_000;
        let mut time = format!(
            "{sign}{:02}:{:02}:{:02}",
            seconds / 3600,
            seconds / 60 % 60,
            seconds % 60
        );
        let micros = nanos % 1_000_000_000 / 1000;
        if micros != 0 {
            time.push_str(format!(".{micros:06}").trim_end_matches('0'));
        }
        parts.push(time);
    }
    parts.join(" ")
}

/// A bound parameter. DuckDB casts text to the type the statement needs, which covers every
/// type without a carrier here.
pub(crate) struct Param<'a>(pub &'a Value);

impl duckdb::ToSql for Param<'_> {
    fn to_sql(&self) -> duckdb::Result<ToSqlOutput<'_>> {
        let text = |text: String| Ok(ToSqlOutput::Owned(DuckValue::Text(text)));
        match self.0 {
            Value::Null => duckdb::types::Null.to_sql(),
            Value::Bool(v) => v.to_sql(),
            Value::Int8(v) => v.to_sql(),
            Value::Int16(v) => v.to_sql(),
            Value::Int32(v) => v.to_sql(),
            Value::Int64(v) => v.to_sql(),
            Value::Float32(v) => v.to_sql(),
            Value::Float64(v) => v.to_sql(),
            Value::String(v) | Value::Decimal(v) => v.to_sql(),
            Value::Bytes(v) => v.to_sql(),
            other => text(plain_text(other)),
        }
    }
}

/// The value as text DuckDB casts back to the same value.
pub(crate) fn plain_text(value: &Value) -> String {
    match value {
        Value::DateTimeUtc(at) => at.to_rfc3339(),
        Value::Json(json) => json.to_string(),
        Value::Array(_) => value.to_json_value().to_string(),
        Value::Bytes(bytes) => bytes.iter().map(|byte| format!("\\x{byte:02X}")).collect(),
        Value::Date(v) => v.to_string(),
        Value::Time(v) => v.to_string(),
        Value::DateTime(v) => v.to_string(),
        Value::Uuid(v) => v.to_string(),
        other => other.to_string(),
    }
}

/// Whether values of this declared type are written and compared through JSON.
pub(crate) fn is_nested_type(declared_type: &str) -> bool {
    let declared = declared_type.trim().to_ascii_uppercase();
    declared.ends_with(']')
        || ["STRUCT", "MAP", "UNION", "VARIANT"]
            .iter()
            .any(|kind| declared.starts_with(kind))
}

/// Whether `value` came from, or was typed as, JSON. Other text is left for DuckDB to read in
/// its own notation, such as `{a=1}` for a map.
pub(crate) fn is_json_text(value: &Value) -> bool {
    match value {
        Value::Json(_) | Value::Array(_) => true,
        Value::String(text) => serde_json::from_str::<serde_json::Value>(text).is_ok(),
        _ => false,
    }
}

/// Whether the declared type is a `VARIANT`, which has no comparison of its own by value type.
pub(crate) fn is_variant(declared_type: &str) -> bool {
    declared_type.trim().eq_ignore_ascii_case("VARIANT")
}

/// `value` as a literal of `declared_type`.
pub(crate) fn typed_literal(value: &Value, declared_type: &str) -> String {
    if value.is_null() {
        return "NULL".into();
    }
    let literal = crate::names::literal(&plain_text(value));
    let declared = declared_type.trim();
    if is_nested_type(declared) && !declared.to_ascii_uppercase().starts_with("UNION") {
        format!("({literal}::JSON)::{declared}")
    } else {
        format!("{literal}::{declared}")
    }
}
