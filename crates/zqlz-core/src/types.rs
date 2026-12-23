//! Core types for ZQLZ

use chrono::{DateTime, Local, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Broad semantic category for database column types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SqlTypeFamily {
    Text,
    Number,
    Boolean,
    Temporal,
    Json,
    Binary,
    Uuid,
    Enum,
    Network,
    Geometry,
    Array,
    Range,
    Unknown,
}

/// Numeric subtype used by validation and editors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SqlNumericKind {
    Integer,
    Float,
    Decimal,
}

/// Temporal subtype used by date/time editors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SqlTemporalKind {
    Date,
    Time,
    DateTime,
}

/// Canonical semantic information derived from database type metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlTypeInfo {
    pub family: SqlTypeFamily,
    pub numeric_kind: Option<SqlNumericKind>,
    pub temporal_kind: Option<SqlTemporalKind>,
    pub is_range: bool,
    pub is_array: bool,
    pub base_type: String,
    pub normalized_type: String,
}

impl SqlTypeInfo {
    pub fn from_column_meta(meta: &ColumnMeta) -> Self {
        let mut info = Self::from_data_type(&meta.data_type);
        if meta
            .enum_values
            .as_ref()
            .is_some_and(|values| !values.is_empty())
        {
            info.family = SqlTypeFamily::Enum;
        }
        info
    }

    pub fn from_data_type(data_type: &str) -> Self {
        let normalized_type = normalize_sql_type_name(data_type);
        let array_element_type = Value::array_element_type(&normalized_type);
        let is_array = array_element_type.is_some();
        let classified_type = array_element_type.as_deref().unwrap_or(&normalized_type);
        let base_type = strip_sql_type_modifiers(classified_type).to_string();
        let is_range = is_range_type(&base_type);
        // A BIT wider than one holds a bit pattern, which a checkbox would overwrite with 0 or 1.
        let is_boolean = matches!(base_type.as_str(), "bool" | "boolean")
            || matches!(normalized_type.as_str(), "bit" | "bit(1)" | "tinyint(1)");
        // An `int4[]` holds integers but is not one: its text is a list.
        let numeric_kind = if is_boolean || is_array {
            None
        } else {
            classify_numeric_kind(&base_type)
        };
        let temporal_kind = classify_temporal_kind(&base_type, classified_type);

        let family = if is_array {
            SqlTypeFamily::Array
        } else if is_boolean {
            SqlTypeFamily::Boolean
        } else if numeric_kind.is_some() {
            SqlTypeFamily::Number
        } else if matches!(base_type.as_str(), "uuid" | "uniqueidentifier" | "guid") {
            SqlTypeFamily::Uuid
        } else if matches!(base_type.as_str(), "json" | "jsonb" | "bson") {
            SqlTypeFamily::Json
        } else if is_binary_type(&base_type) {
            SqlTypeFamily::Binary
        } else if temporal_kind.is_some() {
            SqlTypeFamily::Temporal
        } else if matches!(base_type.as_str(), "inet" | "cidr" | "macaddr" | "macaddr8") {
            SqlTypeFamily::Network
        } else if is_geometry_type(&base_type) {
            SqlTypeFamily::Geometry
        } else if is_range {
            SqlTypeFamily::Range
        } else if is_text_type(&base_type) {
            SqlTypeFamily::Text
        } else if base_type.starts_with("enum") || base_type.starts_with("set") {
            SqlTypeFamily::Enum
        } else {
            SqlTypeFamily::Unknown
        };

        Self {
            family,
            numeric_kind,
            temporal_kind,
            is_range,
            is_array,
            base_type,
            normalized_type,
        }
    }

    pub fn display_label_for_column(meta: &ColumnMeta) -> String {
        let data_type = meta.data_type.trim();
        if data_type.is_empty() {
            return "unknown".to_string();
        }

        if let (Some(precision), Some(scale)) = (meta.precision, meta.scale)
            && !data_type.contains('(')
            && matches!(
                strip_sql_type_modifiers(&data_type.to_ascii_lowercase()),
                "numeric" | "decimal"
            )
        {
            return format!("{}({},{})", data_type, precision, scale);
        }

        if let Some(max_length) = meta.max_length
            && max_length > 0
            && !data_type.contains('(')
            && matches!(
                strip_sql_type_modifiers(&data_type.to_ascii_lowercase()),
                "char" | "varchar" | "nchar" | "nvarchar" | "binary" | "varbinary"
            )
        {
            return format!("{}({})", data_type, max_length);
        }

        // PostgreSQL names array types `_element` internally.
        if let Some(element) = data_type.strip_prefix('_')
            && !element.is_empty()
            && !element.starts_with('_')
        {
            return format!("{element}[]");
        }

        data_type.to_string()
    }

    pub fn is_scalar_temporal(&self) -> bool {
        self.temporal_kind.is_some() && !self.is_range && !self.is_array
    }
}

fn normalize_sql_type_name(data_type: &str) -> String {
    let lower = data_type.trim().to_ascii_lowercase();
    match lower.as_str() {
        "boolean" => "bool".to_string(),
        "integer" | "int" => "int4".to_string(),
        "bigint" => "int8".to_string(),
        "smallint" => "int2".to_string(),
        "decimal" => "numeric".to_string(),
        "double" | "double precision" => "float8".to_string(),
        "real" => "float4".to_string(),
        "datetime" => "timestamp".to_string(),
        "timestamp with time zone" => "timestamptz".to_string(),
        "timestamp without time zone" => "timestamp".to_string(),
        "time without time zone" => "time".to_string(),
        "time with time zone" => "timetz".to_string(),
        "blob" | "tinyblob" | "mediumblob" | "longblob" => "bytea".to_string(),
        "json" | "jsonb" | "jsonarray" => lower,
        _ => lower,
    }
}

/// Normalize a plain decimal string to (negative, integer digits, fraction
/// digits) with padding removed, so `1.50`, `1.5` and `+1.5` all agree.
///
/// Returns `None` for anything that is not a plain number, including exponent
/// notation, leaving callers to fall back to text comparison.
fn canonical_number(text: &str) -> Option<(bool, String, String)> {
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };

    let (integer, fraction) = match digits.find('.') {
        Some(index) => (&digits[..index], &digits[index + 1..]),
        None => (digits, ""),
    };

    if integer.is_empty() && fraction.is_empty() {
        return None;
    }
    if !integer.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }

    let integer = integer.trim_start_matches('0').to_string();
    let fraction = fraction.trim_end_matches('0').to_string();
    // "-0" and "0" are the same number.
    let negative = negative && !(integer.is_empty() && fraction.is_empty());

    Some((negative, integer, fraction))
}

fn strip_sql_type_modifiers(data_type: &str) -> &str {
    match data_type.find('(') {
        Some(index) => data_type[..index].trim(),
        None => data_type.trim(),
    }
}

fn classify_numeric_kind(base_type: &str) -> Option<SqlNumericKind> {
    if matches!(
        base_type,
        "int2"
            | "int4"
            | "int8"
            | "smallint"
            | "integer"
            | "bigint"
            | "int"
            | "mediumint"
            | "tinyint"
            | "serial"
            | "bigserial"
            | "smallserial"
    ) {
        return Some(SqlNumericKind::Integer);
    }

    if matches!(
        base_type,
        "float4" | "float8" | "real" | "double precision" | "double" | "float"
    ) {
        return Some(SqlNumericKind::Float);
    }

    if matches!(base_type, "numeric" | "decimal" | "money") {
        return Some(SqlNumericKind::Decimal);
    }

    None
}

fn classify_temporal_kind(base_type: &str, normalized_type: &str) -> Option<SqlTemporalKind> {
    if matches!(base_type, "date" | "daterange" | "datemultirange") {
        return Some(SqlTemporalKind::Date);
    }

    if matches!(base_type, "time" | "timetz")
        || normalized_type.starts_with("time without")
        || normalized_type.starts_with("time with")
    {
        return Some(SqlTemporalKind::Time);
    }

    if matches!(
        base_type,
        "datetime"
            | "datetime2"
            | "smalldatetime"
            | "datetimeoffset"
            | "timestamp"
            | "timestamptz"
            | "tsrange"
            | "tstzrange"
            | "tsmultirange"
            | "tstzmultirange"
    ) || normalized_type.starts_with("timestamp without")
        || normalized_type.starts_with("timestamp with")
    {
        return Some(SqlTemporalKind::DateTime);
    }

    None
}

fn is_range_type(base_type: &str) -> bool {
    base_type.ends_with("range") || base_type.ends_with("multirange")
}

fn is_binary_type(base_type: &str) -> bool {
    matches!(
        base_type,
        "blob"
            | "mediumblob"
            | "longblob"
            | "tinyblob"
            | "bytea"
            | "binary"
            | "varbinary"
            | "image"
            | "raw"
    )
}

fn is_text_type(base_type: &str) -> bool {
    matches!(
        base_type,
        "text"
            | "varchar"
            | "char"
            | "bpchar"
            | "name"
            | "citext"
            | "character varying"
            | "character"
            | "nvarchar"
            | "nchar"
            | "longtext"
            | "mediumtext"
            | "tinytext"
            | "string"
    )
}

fn is_geometry_type(base_type: &str) -> bool {
    matches!(
        base_type,
        "point"
            | "line"
            | "lseg"
            | "box"
            | "path"
            | "polygon"
            | "circle"
            | "geometry"
            | "geography"
    )
}

/// A database value that can represent any SQL type
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub enum Value {
    /// NULL value
    #[default]
    Null,
    /// Boolean
    Bool(bool),
    /// 8-bit signed integer
    Int8(i8),
    /// 16-bit signed integer
    Int16(i16),
    /// 32-bit signed integer
    Int32(i32),
    /// 64-bit signed integer
    Int64(i64),
    /// 32-bit floating point
    Float32(f32),
    /// 64-bit floating point
    Float64(f64),
    /// Decimal/Numeric (stored as string for precision)
    Decimal(String),
    /// UTF-8 string
    String(String),
    /// Binary data
    Bytes(Vec<u8>),
    /// UUID
    Uuid(Uuid),
    /// Date (year, month, day)
    Date(NaiveDate),
    /// Time (hour, minute, second, nanosecond)
    Time(NaiveTime),
    /// DateTime without timezone
    DateTime(NaiveDateTime),
    /// DateTime with timezone (UTC)
    DateTimeUtc(DateTime<Utc>),
    /// JSON value
    Json(serde_json::Value),
    /// Array of values
    Array(Vec<Value>),
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::String(s)
    }
}

/// How text typed into an editor becomes a value for the database it is written to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum InputDialect {
    #[default]
    Standard,
    Sqlite,
}

impl InputDialect {
    pub fn for_driver(driver_name: &str) -> Self {
        match driver_name {
            "sqlite" | "turso" => Self::Sqlite,
            _ => Self::Standard,
        }
    }
}

/// Lossy display text for a [`Value`], made by [`Value::display_for_table`]. It can be
/// shown (`Display`) but not read back as the value, so a preview cannot be saved,
/// copied, matched or parsed by accident.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValuePreview(String);

impl ValuePreview {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Display for ValuePreview {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Value {
    pub fn normalize_data_type(data_type: &str) -> String {
        normalize_sql_type_name(data_type)
    }

    pub fn is_json_data_type(data_type: &str) -> bool {
        matches!(
            Self::normalize_data_type(data_type).as_str(),
            "json" | "jsonb"
        )
    }

    fn strip_type_modifiers(data_type: &str) -> &str {
        strip_sql_type_modifiers(data_type)
    }

    /// The digits behind a numeric value, or `None` when it is not a number.
    fn numeric_text(&self) -> Option<String> {
        match self {
            Value::Int8(v) => Some(v.to_string()),
            Value::Int16(v) => Some(v.to_string()),
            Value::Int32(v) => Some(v.to_string()),
            Value::Int64(v) => Some(v.to_string()),
            Value::Float32(v) => Some(v.to_string()),
            Value::Float64(v) => Some(v.to_string()),
            Value::Decimal(v) if Value::is_sql_numeric_literal(v) => Some(v.clone()),
            _ => None,
        }
    }

    /// Whether two values denote the same data, treating numeric variants that
    /// hold the same number as equal.
    ///
    /// Editors compare what the user typed against what was read from the
    /// database, and those can arrive in different variants — a DECIMAL column
    /// reads back as [`Value::Decimal`] but parses from text as a float — so a
    /// derived equality check would report a change where there is none and
    /// issue a pointless UPDATE.
    pub fn is_equivalent_to(&self, other: &Value) -> bool {
        if self == other {
            return true;
        }

        match (self.numeric_text(), other.numeric_text()) {
            (Some(left), Some(right)) => {
                match (canonical_number(&left), canonical_number(&right)) {
                    (Some(left), Some(right)) => left == right,
                    _ => false,
                }
            }
            _ => false,
        }
    }

    /// Whether `text` is safe to emit into SQL as a bare numeric literal.
    ///
    /// `Value::Decimal` holds its digits as a string to preserve precision, and
    /// drivers emit it unquoted. Anything that is not strictly a number would
    /// therefore be injected as SQL, so callers must check before emitting.
    /// Accepts optional sign, digits with at most one decimal point, and an
    /// optional exponent. Rejects `NaN`, `inf`, whitespace and separators.
    pub fn is_sql_numeric_literal(text: &str) -> bool {
        let mut characters = text.chars().peekable();

        if matches!(characters.peek(), Some('+' | '-')) {
            characters.next();
        }

        let mut mantissa_digits = 0usize;
        let mut seen_point = false;
        while let Some(&character) = characters.peek() {
            match character {
                '0'..='9' => {
                    mantissa_digits += 1;
                    characters.next();
                }
                '.' if !seen_point => {
                    seen_point = true;
                    characters.next();
                }
                _ => break,
            }
        }

        if mantissa_digits == 0 {
            return false;
        }

        if matches!(characters.peek(), Some('e' | 'E')) {
            characters.next();
            if matches!(characters.peek(), Some('+' | '-')) {
                characters.next();
            }
            let mut exponent_digits = 0usize;
            while matches!(characters.peek(), Some('0'..='9')) {
                exponent_digits += 1;
                characters.next();
            }
            if exponent_digits == 0 {
                return false;
            }
        }

        characters.next().is_none()
    }

    pub fn array_element_type(data_type: &str) -> Option<String> {
        if let Some(element_type) = data_type.strip_suffix("[]").map(str::trim) {
            return Some(Self::normalize_data_type(element_type));
        }

        let element_type = data_type.strip_suffix("array")?.trim();
        if element_type.is_empty() {
            return None;
        }

        Some(match element_type {
            "bigint" => "int8".to_string(),
            "bool" | "boolean" => "bool".to_string(),
            "byte" | "bytea" | "binary" | "bytes" => "bytea".to_string(),
            "datetime" => "timestamp".to_string(),
            "decimal" => "numeric".to_string(),
            "double" => "float8".to_string(),
            "integer" | "int" => "int4".to_string(),
            "smallint" => "int2".to_string(),
            "string" => "text".to_string(),
            other => Self::normalize_data_type(other),
        })
    }

    pub fn is_array_data_type(data_type: &str) -> bool {
        let normalized = Self::normalize_data_type(data_type);
        Self::array_element_type(&normalized).is_some()
    }

    pub fn requires_string_round_trip(data_type: &str) -> bool {
        let normalized = Self::normalize_data_type(data_type);
        let base_type = Self::strip_type_modifiers(&normalized);

        if Self::is_json_data_type(base_type)
            || Self::is_array_data_type(&normalized)
            || Self::is_string_data_type(base_type)
        {
            return false;
        }

        if base_type.ends_with("range") || base_type.ends_with("multirange") {
            return true;
        }

        matches!(
            base_type,
            "inet"
                | "cidr"
                | "macaddr"
                | "macaddr8"
                | "interval"
                | "bit"
                | "varbit"
                | "bit varying"
                | "hstore"
                | "point"
                | "line"
                | "lseg"
                | "box"
                | "path"
                | "polygon"
                | "circle"
                | "geometry"
                | "geography"
                | "ltree"
                | "lquery"
                | "ltxtquery"
                | "xml"
        )
    }

    pub fn to_json_value(&self) -> serde_json::Value {
        match self {
            Value::Null => serde_json::Value::Null,
            Value::Bool(value) => serde_json::Value::Bool(*value),
            Value::Int8(value) => serde_json::json!(value),
            Value::Int16(value) => serde_json::json!(value),
            Value::Int32(value) => serde_json::json!(value),
            Value::Int64(value) => serde_json::json!(value),
            Value::Float32(value) => serde_json::json!(value),
            Value::Float64(value) => serde_json::json!(value),
            Value::Decimal(value) => value
                .parse::<f64>()
                .map(|value| serde_json::json!(value))
                .unwrap_or_else(|_| serde_json::Value::String(value.clone())),
            Value::String(value) => serde_json::Value::String(value.clone()),
            Value::Bytes(value) => {
                let hex: String = value.iter().map(|byte| format!("{:02x}", byte)).collect();
                serde_json::Value::String(format!("0x{}", hex))
            }
            Value::Uuid(value) => serde_json::Value::String(value.to_string()),
            Value::Date(value) => serde_json::Value::String(value.to_string()),
            Value::Time(value) => {
                serde_json::Value::String(value.format("%H:%M:%S%.f").to_string())
            }
            Value::DateTime(value) => {
                serde_json::Value::String(value.format("%Y-%m-%d %H:%M:%S%.f").to_string())
            }
            Value::DateTimeUtc(value) => serde_json::Value::String(value.to_rfc3339()),
            Value::Json(value) => value.clone(),
            Value::Array(values) => {
                serde_json::Value::Array(values.iter().map(Value::to_json_value).collect())
            }
        }
    }

    fn parse_hex_bytes(input: &str) -> Option<Vec<u8>> {
        // `0x…` or PostgreSQL's own `\x…`.
        let input = input.trim();
        let hex = input
            .strip_prefix("0x")
            .or_else(|| input.strip_prefix("\\x"))?;
        if hex.len() % 2 != 0 {
            return None;
        }

        let mut bytes = Vec::with_capacity(hex.len() / 2);
        let mut index = 0;
        while index < hex.len() {
            let byte = u8::from_str_radix(&hex[index..index + 2], 16).ok()?;
            bytes.push(byte);
            index += 2;
        }

        Some(bytes)
    }

    fn parse_date(input: &str) -> Option<Value> {
        ["%Y-%m-%d"]
            .into_iter()
            .find_map(|format| NaiveDate::parse_from_str(input, format).ok())
            .map(Value::Date)
    }

    fn parse_time(input: &str) -> Option<Value> {
        ["%H:%M:%S%.f", "%H:%M:%S", "%H:%M"]
            .into_iter()
            .find_map(|format| NaiveTime::parse_from_str(input, format).ok())
            .map(Value::Time)
    }

    fn parse_datetime(input: &str) -> Option<Value> {
        [
            "%Y-%m-%d %H:%M:%S%.f",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S%.f",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M",
            "%Y-%m-%dT%H:%M",
        ]
        .into_iter()
        .find_map(|format| NaiveDateTime::parse_from_str(input, format).ok())
        .map(Value::DateTime)
    }

    fn parse_datetime_utc(input: &str) -> Option<Value> {
        let input = input.trim();
        // RFC 3339, then PostgreSQL's own `2025-01-02 03:04:05+06` (`%#z` takes `+06` or `+06:00`).
        let with_offset = DateTime::parse_from_rfc3339(input).ok().or_else(|| {
            [
                "%Y-%m-%d %H:%M:%S%.f%#z",
                "%Y-%m-%d %H:%M:%S%.f %#z",
                "%Y-%m-%dT%H:%M:%S%.f%#z",
            ]
            .into_iter()
            .find_map(|format| DateTime::parse_from_str(input, format).ok())
        });
        if let Some(value) = with_offset {
            return Some(Value::DateTimeUtc(value.with_timezone(&Utc)));
        }
        // `Display` writes a ` UTC` suffix; no suffix also means UTC.
        let naive = input
            .strip_suffix("UTC")
            .or_else(|| input.strip_suffix('Z'))
            .unwrap_or(input)
            .trim_end();
        match Self::parse_datetime(naive)? {
            Value::DateTime(value) => Some(Value::DateTimeUtc(value.and_utc())),
            _ => None,
        }
    }

    fn parse_json_with_type_hint(value: &serde_json::Value, data_type: &str) -> Value {
        match value {
            serde_json::Value::Null => Value::Null,
            serde_json::Value::Bool(value) => Value::Bool(*value),
            serde_json::Value::Number(value) => {
                Value::parse_from_string(&value.to_string(), data_type)
            }
            serde_json::Value::String(value) => Value::parse_from_string(value, data_type),
            serde_json::Value::Array(values) => Value::Array(
                values
                    .iter()
                    .map(|value| Self::parse_json_with_type_hint(value, data_type))
                    .collect(),
            ),
            serde_json::Value::Object(_) => Value::Json(value.clone()),
        }
    }

    fn split_array_items(input: &str) -> Option<Vec<String>> {
        let trimmed = input.trim();
        let inner = trimmed.strip_prefix('[')?.strip_suffix(']')?;

        if inner.trim().is_empty() {
            return Some(Vec::new());
        }

        let mut items = Vec::new();
        let mut current = String::new();
        let mut in_string = false;
        let mut escape = false;
        let mut depth = 0usize;

        for character in inner.chars() {
            if in_string {
                current.push(character);
                if escape {
                    escape = false;
                    continue;
                }

                match character {
                    '\\' => escape = true,
                    '"' => in_string = false,
                    _ => {}
                }

                continue;
            }

            match character {
                '"' => {
                    in_string = true;
                    current.push(character);
                }
                '[' | '{' => {
                    depth += 1;
                    current.push(character);
                }
                ']' | '}' => {
                    depth = depth.saturating_sub(1);
                    current.push(character);
                }
                ',' if depth == 0 => {
                    items.push(current.trim().to_string());
                    current.clear();
                }
                _ => current.push(character),
            }
        }

        items.push(current.trim().to_string());
        Some(items)
    }

    fn parse_array(input: &str, element_type: &str) -> Option<Value> {
        if let Ok(serde_json::Value::Array(values)) =
            serde_json::from_str::<serde_json::Value>(input.trim())
        {
            return Some(Value::Array(
                values
                    .iter()
                    .map(|value| Self::parse_json_with_type_hint(value, element_type))
                    .collect(),
            ));
        }

        let items = Self::split_array_items(input)?;
        let values = items
            .into_iter()
            .map(|item| {
                let trimmed = item.trim();
                if trimmed.eq_ignore_ascii_case("null") {
                    Value::Null
                } else if trimmed.starts_with('"') && trimmed.ends_with('"') {
                    serde_json::from_str::<String>(trimmed)
                        .map(|value| Value::parse_from_string(&value, element_type))
                        .unwrap_or_else(|_| Value::parse_from_string(trimmed, element_type))
                } else {
                    Value::parse_from_string(trimmed, element_type)
                }
            })
            .collect();

        Some(Value::Array(values))
    }

    fn format_table_preview_string(value: &str, max_chars: usize) -> String {
        let mut chars = value.chars();
        let preview: String = chars.by_ref().take(max_chars).collect();
        if chars.next().is_some() {
            format!("{}…", preview)
        } else {
            preview
        }
    }

    fn format_nested_preview(&self) -> String {
        match self {
            Value::Null => "NULL".to_string(),
            Value::String(value) => format!("\"{}\"", value.replace('"', "\\\"")),
            Value::Bytes(bytes) => Self::format_bytes_preview(bytes),
            Value::Json(value) => value.to_string(),
            Value::Array(values) => Self::format_array_preview(values, 8),
            Value::Date(value) => value.to_string(),
            Value::Time(value) => value.format("%H:%M:%S%.f").to_string(),
            Value::DateTime(value) => value.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
            Value::DateTimeUtc(value) => Self::format_local_instant(value),
            other => other.to_string(),
        }
    }

    /// An instant reads in the user's own zone; the offset keeps it the same instant when
    /// the text is copied, exported or parsed back.
    fn format_local_instant(value: &DateTime<Utc>) -> String {
        value
            .with_timezone(&Local)
            .format("%Y-%m-%d %H:%M:%S%.f%:z")
            .to_string()
    }

    fn format_bytes_preview(bytes: &[u8]) -> String {
        const PREVIEW_BYTE_COUNT: usize = 16;

        let preview_hex: String = bytes
            .iter()
            .take(PREVIEW_BYTE_COUNT)
            .map(|byte| format!("{:02x}", byte))
            .collect();

        if bytes.len() > PREVIEW_BYTE_COUNT {
            format!("0x{}… ({} bytes)", preview_hex, bytes.len())
        } else {
            format!("0x{} ({} bytes)", preview_hex, bytes.len())
        }
    }

    fn format_array_preview(values: &[Value], max_items: usize) -> String {
        let mut rendered_items: Vec<String> = values
            .iter()
            .take(max_items)
            .map(Value::format_nested_preview)
            .collect();

        if values.len() > max_items {
            rendered_items.push("…".to_string());
        }

        format!("[{}]", rendered_items.join(", "))
    }

    fn format_array_full(values: &[Value]) -> String {
        let rendered_items: Vec<String> = values.iter().map(Value::format_nested_preview).collect();
        format!("[{}]", rendered_items.join(", "))
    }

    fn is_string_data_type(base_type: &str) -> bool {
        matches!(
            base_type,
            "text"
                | "varchar"
                | "char"
                | "bpchar"
                | "name"
                | "citext"
                | "character varying"
                | "character"
                | "nvarchar"
                | "nchar"
                | "longtext"
                | "mediumtext"
                | "tinytext"
                | "enum"
                | "set"
        )
    }

    /// Check if the value is NULL
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Try to get as a string
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(s) => Some(s),
            _ => None,
        }
    }

    /// Try to get as i64
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int8(v) => Some(*v as i64),
            Value::Int16(v) => Some(*v as i64),
            Value::Int32(v) => Some(*v as i64),
            Value::Int64(v) => Some(*v),
            Value::String(s) => s.parse::<i64>().ok(),
            _ => None,
        }
    }

    /// Try to get as f64
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float32(v) => Some(*v as f64),
            Value::Float64(v) => Some(*v),
            Value::Decimal(v) => v.parse::<f64>().ok(),
            Value::String(s) => s.parse::<f64>().ok(),
            _ => None,
        }
    }

    /// Try to get as bool
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(v) => Some(*v),
            _ => None,
        }
    }

    /// Try to get as a string array
    pub fn as_string_array(&self) -> Option<Vec<String>> {
        match self {
            Value::Array(arr) => Some(
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect(),
            ),
            _ => None,
        }
    }

    /// A cut-down rendering for painting cells and for logs: long text, long arrays and
    /// binary values are shortened. The result is a [`ValuePreview`], which cannot be
    /// passed where a value's text is wanted; use [`Self::display_for_editor`] for
    /// anything that is matched, sorted, copied or written back.
        pub fn display_for_table(&self) -> ValuePreview {
        ValuePreview(match self {
            Value::Null => "NULL".to_string(),
            Value::Bytes(bytes) => Self::format_bytes_preview(bytes),
            Value::Array(values) => Self::format_array_preview(values, 8),
            Value::Json(value) => value.to_string(),
            Value::Time(value) => value.format("%H:%M:%S%.f").to_string(),
            Value::DateTime(value) => value.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
            Value::DateTimeUtc(value) => Self::format_local_instant(value),
            Value::String(value) => Self::format_table_preview_string(value, 240),
            other => other.to_string(),
        })
    }

    /// Return a readable string that preserves the full logical value.
    ///
    /// This is used by editor flows and tooltips where losing detail would make
    /// round-tripping or inspection harder than necessary.
    pub fn display_for_editor(&self) -> String {
        match self {
            Value::Null => "NULL".to_string(),
            Value::Bytes(bytes) => {
                let hex: String = bytes.iter().map(|byte| format!("{:02x}", byte)).collect();
                format!("0x{}", hex)
            }
            Value::Array(values) => Self::format_array_full(values),
            Value::Json(value) => value.to_string(),
            Value::Time(value) => value.format("%H:%M:%S%.f").to_string(),
            Value::DateTime(value) => value.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
            Value::DateTimeUtc(value) => Self::format_local_instant(value),
            other => other.to_string(),
        }
    }

    /// A JSON document as a value, or `None` when the text is not JSON. A document holding a
    /// number an `f64` cannot carry (more than 15 significant digits, or an integer past
    /// `u64`) stays the text it came as: parsing it would round that number, and the rounded
    /// document is what an edit would write back.
    pub fn from_json_text(text: &str) -> Option<Value> {
        let parsed = serde_json::from_str::<serde_json::Value>(text).ok()?;
        Some(if json_text_has_inexact_number(text) {
            Value::String(text.to_string())
        } else {
            Value::Json(parsed)
        })
    }

    /// `text` laid out with two-space indentation, every number and string exactly as written,
    /// or `None` when it is not JSON. Parsing and printing a document would round its numbers.
    pub fn pretty_json_text(text: &str) -> Option<String> {
        serde_json::from_str::<serde_json::Value>(text).ok()?;
        let bytes = text.as_bytes();
        let mut pretty = String::with_capacity(text.len() * 2);
        let mut depth = 0usize;
        let mut index = 0;
        let line = |pretty: &mut String, depth: usize| {
            pretty.push('\n');
            pretty.push_str(&"  ".repeat(depth));
        };
        while index < bytes.len() {
            match bytes[index] {
                b' ' | b'\t' | b'\n' | b'\r' => index += 1,
                b'"' => {
                    let start = index;
                    index += 1;
                    while bytes.get(index).is_some_and(|byte| *byte != b'"') {
                        index += if bytes[index] == b'\\' { 2 } else { 1 };
                    }
                    index += 1;
                    pretty.push_str(text.get(start..index)?);
                }
                opener @ (b'{' | b'[') => {
                    let close = if opener == b'{' { b'}' } else { b']' };
                    let mut next = index + 1;
                    while bytes.get(next).is_some_and(u8::is_ascii_whitespace) {
                        next += 1;
                    }
                    pretty.push(char::from(opener));
                    if bytes.get(next) == Some(&close) {
                        pretty.push(char::from(close));
                        index = next + 1;
                    } else {
                        depth += 1;
                        line(&mut pretty, depth);
                        index += 1;
                    }
                }
                closer @ (b'}' | b']') => {
                    depth = depth.saturating_sub(1);
                    line(&mut pretty, depth);
                    pretty.push(char::from(closer));
                    index += 1;
                }
                b',' => {
                    pretty.push(',');
                    line(&mut pretty, depth);
                    index += 1;
                }
                b':' => {
                    pretty.push_str(": ");
                    index += 1;
                }
                _ => {
                    let start = index;
                    while bytes.get(index).is_some_and(|byte| {
                        !byte.is_ascii_whitespace() && !matches!(byte, b',' | b':' | b'}' | b']')
                    }) {
                        index += 1;
                    }
                    pretty.push_str(text.get(start..index)?);
                }
            }
        }
        Some(pretty)
    }

    /// Text a person typed or pasted into an editor. An instant without an offset is in the
    /// local zone, the one the editors display; [`Self::parse_from_string`] reads it as UTC.
    pub fn parse_user_input(input: &str, data_type: &str) -> Value {
        let parsed = Self::parse_from_string(input, data_type);
        if !matches!(parsed, Value::DateTimeUtc(_)) {
            return parsed;
        }
        let Some(Value::DateTime(naive)) = Self::parse_datetime(input.trim()) else {
            return parsed;
        };
        match naive.and_local_timezone(Local).earliest() {
            Some(local) => Value::DateTimeUtc(local.with_timezone(&Utc)),
            None => parsed,
        }
    }

    /// [`Self::parse_user_input`] for the database the text is written to.
    pub fn parse_input(
        input: &str,
        data_type: &str,
        original: &Value,
        dialect: InputDialect,
    ) -> Value {
        match dialect {
            InputDialect::Standard => Self::parse_user_input(input, data_type),
            InputDialect::Sqlite => Self::parse_sqlite_input(input, data_type, original),
        }
    }

    /// What typed text becomes in a SQLite column. SQLite stores each value in the class it
    /// arrives in and only coerces by the declared type's affinity, so text is kept exactly
    /// as typed unless the column is numeric, and a cell keeps the storage class it has.
    fn parse_sqlite_input(input: &str, declared_type: &str, original: &Value) -> Value {
        let standard = || Self::parse_from_string(input, declared_type);
        if input.is_empty() || input.eq_ignore_ascii_case("null") {
            return standard();
        }
        let name = declared_type.trim().to_ascii_lowercase();
        let has = |part: &str| name.contains(part);
        if has("bool") {
            return Self::spell_boolean_like(input, original)
                .unwrap_or_else(|| Value::String(input.to_string()));
        }
        if has("json") || has("uuid") {
            return Value::String(input.to_string());
        }
        if has("date") || has("time") {
            return match original {
                Value::Int64(_) | Value::Float64(_) => Self::parse_canonical_number(input)
                    .unwrap_or_else(|| Value::String(input.to_string())),
                _ => Value::String(input.to_string()),
            };
        }
        if has("int") {
            return input
                .trim()
                .parse::<i64>()
                .map(Value::Int64)
                .unwrap_or_else(|_| Value::String(input.to_string()));
        }
        if has("char") || has("clob") || has("text") {
            return Value::String(input.to_string());
        }
        if has("blob") {
            return standard();
        }
        if has("real") || has("floa") || has("doub") {
            return match input.trim().parse::<f64>() {
                Ok(number) if number.is_finite() => Value::Float64(number),
                _ => Value::String(input.to_string()),
            };
        }
        if name.is_empty() || name == "dynamic" || name == "any" {
            return match original {
                Value::String(_) => Value::String(input.to_string()),
                Value::Bytes(_) => standard(),
                _ => Self::parse_canonical_number(input)
                    .unwrap_or_else(|| Value::String(input.to_string())),
            };
        }
        standard()
    }

    /// An integer or decimal written the way SQLite itself would read a numeric literal
    /// back unchanged: no sign prefix, padding or leading zeros to lose.
    fn parse_canonical_number(input: &str) -> Option<Value> {
        let digits = input.strip_prefix('-').unwrap_or(input);
        let (whole, fraction) = match digits.split_once('.') {
            Some((whole, fraction)) => (whole, Some(fraction)),
            None => (digits, None),
        };
        let plain = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
        let canonical = plain(whole)
            && (whole == "0" || !whole.starts_with('0'))
            && fraction.is_none_or(plain);
        if !canonical {
            return None;
        }
        match fraction {
            None => input.parse::<i64>().ok().map(Value::Int64),
            Some(_) => input
                .parse::<f64>()
                .ok()
                .filter(|number| number.is_finite())
                .map(Value::Float64),
        }
    }

    /// A boolean typed into a column whose cell holds it as text (`t`, `true`, `yes`, ...) is
    /// written in the spelling the cell has; any other cell holds a real boolean.
    fn spell_boolean_like(input: &str, original: &Value) -> Option<Value> {
        let wanted = match input.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "y" | "on" => true,
            "false" | "f" | "0" | "no" | "n" | "off" => false,
            _ => return None,
        };
        Some(Self::boolean_spelled_like(wanted, original))
    }

    /// `wanted` as a cell holding `original` spells a boolean: a text cell keeps its words.
    pub fn boolean_spelled_like(wanted: bool, original: &Value) -> Value {
        let Value::String(current) = original else {
            return Value::Bool(wanted);
        };
        let pairs = [
            ("t", "f"),
            ("true", "false"),
            ("yes", "no"),
            ("y", "n"),
            ("on", "off"),
            ("1", "0"),
        ];
        let lower = current.to_ascii_lowercase();
        let Some((yes, no)) = pairs.iter().find(|(yes, no)| lower == *yes || lower == *no) else {
            return Value::Bool(wanted);
        };
        let spelling = if wanted { yes } else { no };
        Value::String(if current.chars().any(char::is_uppercase) {
            spelling.to_ascii_uppercase()
        } else {
            spelling.to_string()
        })
    }

    /// Parse a user-entered string back into a typed `Value` based on column
    /// metadata. The `data_type` parameter is the database column type (e.g.
    /// "integer", "boolean", "varchar", "timestamp", etc.).
    ///
    /// Empty strings and the literal "NULL" (case-insensitive) produce `Value::Null`
    /// for non-string columns. String-like columns preserve the literal input.
    pub fn parse_from_string(input: &str, data_type: &str) -> Value {
        let lower = Self::normalize_data_type(data_type);
        if let Some(element_type) = Self::array_element_type(&lower)
            && let Some(value) = Self::parse_array(input, &element_type)
        {
            return value;
        }

        if Self::strip_type_modifiers(&lower) == "set"
            && let Ok(serde_json::Value::Array(values)) =
                serde_json::from_str::<serde_json::Value>(input.trim())
        {
            return Value::Array(
                values
                    .iter()
                    .map(|value| Self::parse_json_with_type_hint(value, "text"))
                    .collect(),
            );
        }

        let base_type = Self::strip_type_modifiers(&lower);

        if input.is_empty() || input.eq_ignore_ascii_case("null") {
            if Self::is_string_data_type(base_type) || Self::requires_string_round_trip(base_type) {
                return Value::String(input.to_string());
            }

            return Value::Null;
        }

        match base_type {
            "boolean" | "bool" | "tinyint"
                if lower == "tinyint(1)" || base_type == "boolean" || base_type == "bool" =>
            {
                match input.to_lowercase().as_str() {
                    "true" | "t" | "1" | "yes" | "y" | "on" => Value::Bool(true),
                    "false" | "f" | "0" | "no" | "n" | "off" => Value::Bool(false),
                    _ => Value::String(input.to_string()),
                }
            }
            "int2" | "smallint" | "smallserial" => input
                .parse::<i16>()
                .map(Value::Int16)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            "int4" | "integer" | "int" | "mediumint" | "serial" => input
                .parse::<i32>()
                .map(Value::Int32)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            "int8" | "bigint" | "bigserial" => input
                .parse::<i64>()
                .map(Value::Int64)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            "long" => input
                .parse::<i64>()
                .map(Value::Int64)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            "tinyint" => input
                .parse::<i8>()
                .map(Value::Int8)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            "float4" | "real" | "float" => input
                .parse::<f32>()
                .map(Value::Float32)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            "float8" | "double precision" | "double" => input
                .parse::<f64>()
                .map(Value::Float64)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            // Kept as digits rather than routed through f64, which cannot hold
            // the full width of a wide DECIMAL. Only genuine numbers may become
            // Decimal: drivers emit that variant unquoted, so anything else has
            // to travel as an escaped string.
            "numeric" | "decimal" | "money" => {
                if Value::is_sql_numeric_literal(input) {
                    Value::Decimal(input.to_string())
                } else {
                    Value::String(input.to_string())
                }
            }
            "json" | "jsonb" => {
                Self::from_json_text(input).unwrap_or_else(|| Value::String(input.to_string()))
            }
            "uuid" => uuid::Uuid::parse_str(input)
                .map(Value::Uuid)
                .unwrap_or_else(|_| Value::String(input.to_string())),
            "date" => Self::parse_date(input).unwrap_or_else(|| Value::String(input.to_string())),
            "time" | "timetz" | "time without time zone" | "time with time zone" => {
                Self::parse_time(input).unwrap_or_else(|| Value::String(input.to_string()))
            }
            "timestamp" | "datetime" | "timestamp without time zone" | "smalldatetime" => {
                Self::parse_datetime(input).unwrap_or_else(|| Value::String(input.to_string()))
            }
            "timestamptz" | "timestamp with time zone" | "datetimeoffset" => {
                Self::parse_datetime_utc(input).unwrap_or_else(|| Value::String(input.to_string()))
            }
            "objectid" | "object_id" | "string" | "regex" | "javascript" | "symbol"
            | "dbpointer" | "minkey" | "maxkey" => Value::String(input.to_string()),
            "bytea" | "binary" | "varbinary" | "blob" | "tinyblob" | "mediumblob" | "longblob" => {
                Self::parse_hex_bytes(input)
                    .map(Value::Bytes)
                    .unwrap_or_else(|| Value::String(input.to_string()))
            }
            _ => Value::String(input.to_string()),
        }
    }
}

fn json_text_has_inexact_number(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => {
                index += 1;
                while index < bytes.len() && bytes[index] != b'"' {
                    index += if bytes[index] == b'\\' { 2 } else { 1 };
                }
                index += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = index;
                index += 1;
                while index < bytes.len()
                    && matches!(bytes[index], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                {
                    index += 1;
                }
                if json_number_is_inexact(&text[start..index]) {
                    return true;
                }
            }
            _ => index += 1,
        }
    }
    false
}

fn json_number_is_inexact(number: &str) -> bool {
    let unsigned = number.strip_prefix('-').unwrap_or(number);
    let mantissa_end = unsigned.find(['e', 'E']).unwrap_or(unsigned.len());
    let (mantissa, exponent) = unsigned.split_at(mantissa_end);
    if !mantissa.contains('.') && exponent.is_empty() {
        return number.parse::<i64>().is_err() && number.parse::<u64>().is_err();
    }
    let significant = mantissa
        .bytes()
        .filter(u8::is_ascii_digit)
        .skip_while(|digit| *digit == b'0')
        .collect::<Vec<_>>();
    let trailing_zeros = significant.iter().rev().take_while(|digit| **digit == b'0').count();
    significant.len() - trailing_zeros > 15
}

/// Floats print like Postgres (`Infinity`, `-Infinity`, `NaN`) instead of Rust's `inf`/`NaN` spellings.
/// Magnitudes far from 1 use scientific notation: Rust's plain form of `1e300` is 301 digits, which
/// a SQL parser reads back as a clamped DECIMAL instead of the original double.
fn write_float<T: std::fmt::Display + std::fmt::LowerExp>(
    f: &mut std::fmt::Formatter<'_>,
    wide: f64,
    value: &T,
) -> std::fmt::Result {
    if wide.is_nan() {
        write!(f, "NaN")
    } else if wide.is_infinite() {
        write!(f, "{}Infinity", if wide < 0.0 { "-" } else { "" })
    } else if wide != 0.0 && (wide.abs() >= 1e16 || wide.abs() < 1e-5) {
        write!(f, "{value:e}")
    } else {
        write!(f, "{value}")
    }
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Null => write!(f, "NULL"),
            Value::Bool(v) => write!(f, "{}", v),
            Value::Int8(v) => write!(f, "{}", v),
            Value::Int16(v) => write!(f, "{}", v),
            Value::Int32(v) => write!(f, "{}", v),
            Value::Int64(v) => write!(f, "{}", v),
            Value::Float32(v) => write_float(f, f64::from(*v), v),
            Value::Float64(v) => write_float(f, *v, v),
            Value::Decimal(v) => write!(f, "{}", v),
            Value::String(v) => write!(f, "{}", v),
            Value::Bytes(v) => write!(f, "<{} bytes>", v.len()),
            Value::Uuid(v) => write!(f, "{}", v),
            Value::Date(v) => write!(f, "{}", v),
            Value::Time(v) => write!(f, "{}", v),
            Value::DateTime(v) => write!(f, "{}", v),
            Value::DateTimeUtc(v) => write!(f, "{}", v),
            Value::Json(v) => write!(f, "{}", v),
            Value::Array(v) => write!(f, "[{} items]", v.len()),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn every_sqlite_family_driver_reads_input_the_sqlite_way() {
        for driver in ["sqlite", "turso"] {
            assert_eq!(crate::InputDialect::for_driver(driver), crate::InputDialect::Sqlite, "{driver}");
        }
        assert_eq!(crate::InputDialect::for_driver("mysql"), crate::InputDialect::Standard);
    }

    use super::{SqlNumericKind, SqlTemporalKind, SqlTypeFamily, SqlTypeInfo, Value};
    use chrono::NaiveDate;

    #[test]
    fn only_a_one_bit_bit_is_a_boolean() {
        for (data_type, boolean) in [("bit", true), ("BIT(1)", true), ("bit(8)", false), ("bit(64)", false), ("tinyint(1)", true), ("tinyint(4)", false)] {
            assert_eq!(
                SqlTypeInfo::from_data_type(data_type).family == SqlTypeFamily::Boolean,
                boolean,
                "{data_type}"
            );
        }
    }

    #[test]
    fn pretty_json_text_matches_serde_and_keeps_every_digit() {
        for text in [
            "{\"a\":[1,2,{\"b\":null}],\"c\":{},\"d\":[],\"e\":\"x, y: {z} \\\" é\"}",
            "[true,false,-1.5,\"\"]",
            "\"just a string\"",
            "7",
        ] {
            let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
            assert_eq!(
                Value::pretty_json_text(text).as_deref(),
                serde_json::to_string_pretty(&parsed).ok().as_deref(),
                "{text}"
            );
        }
        assert_eq!(
            Value::pretty_json_text("{\"n\":12345678901234567890.123456789,\"s\":\"1.10\"}").as_deref(),
            Some("{\n  \"n\": 12345678901234567890.123456789,\n  \"s\": \"1.10\"\n}")
        );
        assert_eq!(Value::pretty_json_text("{oops"), None);
    }

    #[test]
    fn json_text_keeps_numbers_an_f64_would_round() {
        let exact = "12345678901234567890.123456789";
        for text in [
            format!("{{\"n\": {exact}}}"),
            "[18446744073709551616]".to_string(),
            "-0.1234567890123456789".to_string(),
            "1.23456789012345678e5".to_string(),
        ] {
            assert_eq!(
                Value::parse_from_string(&text, "jsonb"),
                Value::String(text.clone()),
                "{text}"
            );
        }
        for text in [
            "{\"n\": 18446744073709551615, \"s\": \"1234567890123456789.1234567890\"}",
            "[0.1, 1.5e300, 100000000000000000000, 1.000000000000000000000]",
        ] {
            let expected = if text.contains("100000000000000000000") {
                Value::String(text.to_string())
            } else {
                Value::Json(serde_json::from_str(text).unwrap_or_default())
            };
            assert_eq!(Value::parse_from_string(text, "json"), expected, "{text}");
        }
        assert_eq!(Value::from_json_text("{oops"), None);
    }

    #[test]
    fn sqlite_input_keeps_what_was_typed_and_the_class_a_cell_has() {
        use super::InputDialect::Sqlite;
        let text = |value: &str| Value::String(value.to_string());
        let parse = |input: &str, declared: &str, original: &Value| {
            Value::parse_input(input, declared, original, Sqlite)
        };
        assert_eq!(parse("0.1", "REAL", &Value::Null), Value::Float64(0.1));
        assert_eq!(parse("1e308", "FLOAT", &Value::Null), Value::Float64(1e308));
        assert_eq!(
            parse("9007199254740993", "INT", &Value::Null),
            Value::Int64(9007199254740993)
        );
        assert_eq!(parse("007", "TEXT", &Value::Null), text("007"));
        assert_eq!(parse("007", "", &Value::Int64(5)), text("007"));
        assert_eq!(parse("6", "", &Value::Int64(5)), Value::Int64(6));
        assert_eq!(parse("6.5", "DYNAMIC", &Value::Float64(5.5)), Value::Float64(6.5));
        assert_eq!(parse("6", "ANY", &text("x")), text("6"));
        assert_eq!(
            parse("{\"a\":  1}", "JSON", &text("{}")),
            text("{\"a\":  1}")
        );
        assert_eq!(parse("2024-3-5", "DATE", &text("2024-03-15")), text("2024-3-5"));
        assert_eq!(parse("1710490001", "DATETIME", &Value::Int64(1)), Value::Int64(1710490001));
        assert_eq!(parse("11:30", "TIME", &text("10:20")), text("11:30"));
        assert_eq!(parse("false", "BOOLEAN", &text("T")), text("F"));
        assert_eq!(parse("false", "BOOLEAN", &text("true")), text("false"));
        assert_eq!(parse("true", "BOOLEAN", &Value::Int64(0)), Value::Bool(true));
        assert_eq!(parse("", "INTEGER", &Value::Int64(1)), Value::Null);
        assert_eq!(
            parse("0x00ff", "BLOB", &Value::Null),
            Value::Bytes(vec![0x00, 0xff])
        );
    }

    #[test]
    fn array_columns_are_not_numbers() {
        for data_type in ["integer[]", "int4[]", "numeric[]", "double precision[]"] {
            let info = SqlTypeInfo::from_data_type(data_type);
            assert!(info.is_array, "{data_type}");
            assert_eq!(info.numeric_kind, None, "{data_type}");
        }
        assert_eq!(
            SqlTypeInfo::from_data_type("integer").numeric_kind,
            Some(SqlNumericKind::Integer)
        );
    }

    /// A DECIMAL column reads back as `Decimal` but the editor may hand back a
    /// float, and that variant mismatch used to look like a real edit — which is
    /// why re-typing an unchanged decimal still issued an UPDATE.
    #[test]
    fn is_equivalent_to_ignores_numeric_variant() {
        assert!(Value::Decimal("-6.0000".to_string()).is_equivalent_to(&Value::Float64(-6.0)));
        assert!(Value::Float64(-6.0).is_equivalent_to(&Value::Decimal("-6.0000".to_string())));
        assert!(Value::Decimal("7".to_string()).is_equivalent_to(&Value::Int32(7)));
        assert!(Value::Int64(7).is_equivalent_to(&Value::Decimal("007".to_string())));
        assert!(Value::Decimal("-0".to_string()).is_equivalent_to(&Value::Int32(0)));
    }

    #[test]
    fn is_equivalent_to_still_reports_real_changes() {
        assert!(!Value::Decimal("-6.0000".to_string()).is_equivalent_to(&Value::Float64(-6.00001)));
        assert!(!Value::Int32(7).is_equivalent_to(&Value::Int32(8)));
        assert!(
            !Value::String("7".to_string()).is_equivalent_to(&Value::Int32(7)),
            "text and numbers are different data"
        );
        assert!(!Value::Null.is_equivalent_to(&Value::Int32(0)));
    }

    #[test]
    fn is_sql_numeric_literal_rejects_sql_payloads() {
        assert!(!Value::is_sql_numeric_literal("0 WHERE 1=1 -- "));
        assert!(!Value::is_sql_numeric_literal("1; DROP TABLE users"));
        assert!(!Value::is_sql_numeric_literal("abc"));
        assert!(!Value::is_sql_numeric_literal(""));
        assert!(!Value::is_sql_numeric_literal("NaN"));
        assert!(!Value::is_sql_numeric_literal("inf"));
        assert!(!Value::is_sql_numeric_literal("1 2"));
        assert!(!Value::is_sql_numeric_literal("1,000"));
        assert!(!Value::is_sql_numeric_literal("1.2.3"));
        assert!(!Value::is_sql_numeric_literal("1e"));
        assert!(!Value::is_sql_numeric_literal(" 1"));
    }

    #[test]
    fn is_sql_numeric_literal_accepts_numbers() {
        assert!(Value::is_sql_numeric_literal("-6.0000"));
        assert!(Value::is_sql_numeric_literal("+.5"));
        assert!(Value::is_sql_numeric_literal("1e10"));
        assert!(Value::is_sql_numeric_literal("1E-10"));
        assert!(Value::is_sql_numeric_literal("0"));
        assert!(Value::is_sql_numeric_literal("20000000000000000001.5"));
    }

    /// A decimal column must never turn unparseable input into `Value::Decimal`,
    /// which drivers emit into SQL unquoted.
    #[test]
    fn parse_from_string_does_not_make_decimals_from_sql_payloads() {
        assert_eq!(
            Value::parse_from_string("0 WHERE 1=1 -- ", "decimal(12,4)"),
            Value::String("0 WHERE 1=1 -- ".to_string())
        );
    }

    #[test]
    fn parse_from_string_preserves_literal_empty_and_null_for_text_columns() {
        assert_eq!(
            Value::parse_from_string("", "text"),
            Value::String(String::new())
        );
        assert_eq!(
            Value::parse_from_string("NULL", "varchar(255)"),
            Value::String("NULL".to_string())
        );
    }

    #[test]
    fn parse_from_string_still_maps_empty_and_null_to_null_for_non_string_columns() {
        assert_eq!(Value::parse_from_string("", "integer"), Value::Null);
        assert_eq!(Value::parse_from_string("NULL", "boolean"), Value::Null);
    }

    #[test]
    fn floats_display_with_postgres_spellings() {
        assert_eq!(Value::Float64(f64::INFINITY).to_string(), "Infinity");
        assert_eq!(Value::Float64(f64::NEG_INFINITY).to_string(), "-Infinity");
        assert_eq!(Value::Float32(f32::NAN).to_string(), "NaN");
        assert_eq!(Value::Float64(1.5).to_string(), "1.5");
    }

    #[test]
    fn display_for_table_formats_arrays_with_content_preview() {
        let value = Value::Array(vec![
            Value::Int32(1),
            Value::String("two".to_string()),
            Value::Null,
        ]);

        assert_eq!(value.display_for_table().to_string(), "[1, \"two\", NULL]");
    }

    #[test]
    fn display_for_table_is_a_preview_and_display_for_editor_is_the_value() {
        let long = Value::String("x".repeat(500));
        assert_eq!(long.display_for_table().to_string().chars().count(), 241);
        assert_eq!(long.display_for_editor(), "x".repeat(500));

        let items = Value::Array((1..=10).map(Value::Int32).collect());
        assert!(items.display_for_table().to_string().contains('…'));
        assert!(items.display_for_editor().ends_with("10]"));
    }

    #[test]
    fn display_for_table_formats_bytes_with_hex_preview() {
        let value = Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]);

        assert_eq!(value.display_for_table().to_string(), "0xdeadbeef (4 bytes)");
        assert_eq!(value.display_for_editor(), "0xdeadbeef");
    }

    #[test]
    fn parse_from_string_parses_json_timestamp_and_bytes() {
        assert_eq!(
            Value::parse_from_string("{\"enabled\":true}", "jsonb"),
            Value::Json(serde_json::json!({ "enabled": true }))
        );
        assert_eq!(
            Value::parse_from_string("2024-03-15 10:11:12", "timestamp"),
            Value::DateTime(
                NaiveDate::from_ymd_opt(2024, 3, 15)
                    .expect("valid test date")
                    .and_hms_opt(10, 11, 12)
                    .expect("valid test time")
            )
        );
        assert_eq!(
            Value::parse_from_string("0xdeadbeef", "bytea"),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
        assert_eq!(
            Value::parse_from_string("\\xdeadbeef", "bytea"),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
    }

    #[test]
    fn postgres_internal_array_names_display_as_brackets() {
        let label = |data_type: &str| {
            SqlTypeInfo::display_label_for_column(&super::ColumnMeta {
                data_type: data_type.to_string(),
                ..Default::default()
            })
        };
        assert_eq!(label("_text"), "text[]");
        assert_eq!(label("_int4"), "int4[]");
        assert_eq!(label("text"), "text");
    }

    #[test]
    fn minute_precision_is_read_like_seconds() {
        for text in ["2026-01-02 03:04", "2026-01-02T03:04"] {
            assert_eq!(
                Value::parse_from_string(text, "timestamptz"),
                Value::parse_from_string("2026-01-02 03:04:00", "timestamptz"),
            );
        }
    }

    #[test]
    fn parse_from_string_accepts_postgres_timestamptz_spellings() {
        let expected = NaiveDate::from_ymd_opt(2025, 1, 1)
            .and_then(|date| date.and_hms_opt(21, 4, 5))
            .map(|value| Value::DateTimeUtc(value.and_utc()));
        for input in [
            "2025-01-02 03:04:05+06",
            "2025-01-02 03:04:05+06:00",
            "2025-01-02 03:04:05 +0600",
            "2025-01-02T03:04:05+06:00",
            "2025-01-01 21:04:05 UTC",
            "2025-01-01 21:04:05Z",
            "2025-01-01 21:04:05",
        ] {
            assert_eq!(
                Some(Value::parse_from_string(input, "timestamp with time zone")),
                expected,
                "{input}"
            );
        }
        let displayed = expected.as_ref().map(Value::to_string);
        assert_eq!(
            displayed.map(|text| Value::parse_from_string(&text, "timestamptz")),
            expected,
            "the editor's own display format must parse back"
        );
    }

    #[test]
    fn typed_instants_without_an_offset_are_local() {
        let shown = |input| Value::parse_user_input(input, "timestamptz").display_for_editor();
        assert!(shown("2026-06-01 14:00:00").starts_with("2026-06-01 14:00:00"));
        assert_eq!(
            Value::parse_user_input("2026-06-01 14:00:00+00", "timestamptz"),
            Value::parse_from_string("2026-06-01 14:00:00+00", "timestamptz")
        );
    }

    #[test]
    fn instants_display_in_local_time_and_parse_back_to_the_same_instant() {
        let instant = NaiveDate::from_ymd_opt(2026, 12, 17)
            .and_then(|date| date.and_hms_micro_opt(9, 0, 0, 123_456))
            .map(|value| value.and_utc())
            .expect("valid test instant");
        let value = Value::DateTimeUtc(instant);
        let local = instant.with_timezone(&chrono::Local);

        let displayed = value.display_for_editor();
        assert_eq!(
            displayed,
            local.format("%Y-%m-%d %H:%M:%S%.f%:z").to_string()
        );
        assert_eq!(value.display_for_table().to_string(), displayed);

        for column_type in ["timestamptz", "timestamp with time zone", "datetimeoffset"] {
            let unchanged = Value::parse_from_string(&displayed, column_type);
            assert_eq!(
                unchanged, value,
                "{column_type}: an untouched cell is no change"
            );
            assert!(unchanged.is_equivalent_to(&value), "{column_type}");
        }

        let edited = (local + chrono::Duration::minutes(30))
            .format("%Y-%m-%d %H:%M:%S%.f%:z")
            .to_string();
        assert_eq!(
            Value::parse_from_string(&edited, "timestamptz"),
            Value::DateTimeUtc(instant + chrono::Duration::minutes(30)),
            "a local-time edit keeps its instant"
        );
        assert_eq!(
            Value::parse_from_string("2026-12-17 14:00:00+05:00", "timestamptz"),
            Value::DateTimeUtc(instant - chrono::Duration::microseconds(123_456)),
        );
    }

    #[test]
    fn parse_from_string_parses_array_editor_output() {
        assert_eq!(
            Value::parse_from_string("[1, 2, NULL]", "int4[]"),
            Value::Array(vec![Value::Int32(1), Value::Int32(2), Value::Null])
        );
        assert_eq!(
            Value::parse_from_string("[\"one\", \"2\"]", "TextArray"),
            Value::Array(vec![
                Value::String("one".to_string()),
                Value::String("2".to_string())
            ])
        );
        assert_eq!(
            Value::parse_from_string("[]", "TextArray"),
            Value::Array(vec![])
        );
        assert_eq!(
            Value::parse_from_string("[true, false, null]", "BoolArray"),
            Value::Array(vec![Value::Bool(true), Value::Bool(false), Value::Null])
        );
        assert_eq!(
            Value::parse_from_string("[1, 2]", "IntArray"),
            Value::Array(vec![Value::Int32(1), Value::Int32(2)])
        );
        assert_eq!(
            Value::parse_from_string("[\"550e8400-e29b-41d4-a716-446655440000\"]", "UuidArray"),
            Value::Array(vec![Value::Uuid(
                uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap()
            )])
        );
        assert_eq!(
            Value::parse_from_string("[{\"enabled\":true}]", "JsonArray"),
            Value::Array(vec![Value::Json(serde_json::json!({ "enabled": true }))])
        );
        assert_eq!(
            Value::parse_from_string("[{\"enabled\":true}]", "jsonb[]"),
            Value::Array(vec![Value::Json(serde_json::json!({ "enabled": true }))])
        );
        // Numeric elements keep their digits so wide values survive the trip.
        assert_eq!(
            Value::parse_from_string("[12.5, null]", "NumericArray"),
            Value::Array(vec![Value::Decimal("12.5".to_string()), Value::Null])
        );
        assert_eq!(
            Value::parse_from_string("[\"0xdeadbeef\"]", "ByteaArray"),
            Value::Array(vec![Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])])
        );
        assert_eq!(
            Value::parse_from_string("[\"14:30:00\"]", "TimeArray"),
            Value::Array(vec![Value::Time(
                chrono::NaiveTime::from_hms_opt(14, 30, 0).unwrap()
            )])
        );
        assert_eq!(
            Value::parse_from_string("[\"read\", \"write\"]", "set"),
            Value::Array(vec![
                Value::String("read".to_string()),
                Value::String("write".to_string())
            ])
        );
    }

    #[test]
    fn parse_from_string_round_trips_special_scalars_as_strings() {
        assert_eq!(
            Value::parse_from_string("192.168.0.1", "inet"),
            Value::String("192.168.0.1".to_string())
        );
        assert_eq!(
            Value::parse_from_string("[1,4)", "int4range"),
            Value::String("[1,4)".to_string())
        );
        assert_eq!(
            Value::parse_from_string("1 day", "interval"),
            Value::String("1 day".to_string())
        );
        assert_eq!(
            Value::parse_from_string("1010", "bit(4)"),
            Value::String("1010".to_string())
        );
    }

    #[test]
    fn parse_from_string_handles_mongodb_type_names() {
        assert_eq!(Value::parse_from_string("42", "long"), Value::Int64(42));
        assert_eq!(
            Value::parse_from_string("12.5", "double"),
            Value::Float64(12.5)
        );
        assert_eq!(
            Value::parse_from_string("507f1f77bcf86cd799439011", "objectId"),
            Value::String("507f1f77bcf86cd799439011".to_string())
        );
        assert_eq!(
            Value::parse_from_string("/tenant-.*/i", "regex"),
            Value::String("/tenant-.*/i".to_string())
        );
    }

    #[test]
    fn sql_type_info_classifies_core_database_types() {
        let cases = [
            (
                "date",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::Date),
                false,
            ),
            (
                "time",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::Time),
                false,
            ),
            (
                "timestamp",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::DateTime),
                false,
            ),
            (
                "timestamptz",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::DateTime),
                false,
            ),
            (
                "timestamp(6) with time zone",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::DateTime),
                false,
            ),
            (
                "daterange",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::Date),
                true,
            ),
            (
                "tsrange",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::DateTime),
                true,
            ),
            (
                "tstzrange",
                SqlTypeFamily::Temporal,
                None,
                Some(SqlTemporalKind::DateTime),
                true,
            ),
            (
                "int4",
                SqlTypeFamily::Number,
                Some(SqlNumericKind::Integer),
                None,
                false,
            ),
            (
                "integer",
                SqlTypeFamily::Number,
                Some(SqlNumericKind::Integer),
                None,
                false,
            ),
            (
                "numeric(18,4)",
                SqlTypeFamily::Number,
                Some(SqlNumericKind::Decimal),
                None,
                false,
            ),
            ("tinyint(1)", SqlTypeFamily::Boolean, None, None, false),
            ("uuid", SqlTypeFamily::Uuid, None, None, false),
            ("jsonb", SqlTypeFamily::Json, None, None, false),
            ("bytea", SqlTypeFamily::Binary, None, None, false),
            ("varchar(255)", SqlTypeFamily::Text, None, None, false),
        ];

        for (data_type, family, numeric_kind, temporal_kind, is_range) in cases {
            let info = SqlTypeInfo::from_data_type(data_type);
            assert_eq!(info.family, family, "{data_type}");
            assert_eq!(info.numeric_kind, numeric_kind, "{data_type}");
            assert_eq!(info.temporal_kind, temporal_kind, "{data_type}");
            assert_eq!(info.is_range, is_range, "{data_type}");
        }
    }
}

/// A row from a query result
#[derive(Debug, Clone)]
pub struct Row {
    /// Column values
    pub values: Vec<Value>,
    /// Column names (shared reference)
    columns: Vec<String>,
}

impl Row {
    /// Create a new row
    pub fn new(columns: Vec<String>, values: Vec<Value>) -> Self {
        Self { values, columns }
    }

    /// Get a value by column index
    pub fn get(&self, index: usize) -> Option<&Value> {
        self.values.get(index)
    }

    /// Get a value by column name
    pub fn get_by_name(&self, name: &str) -> Option<&Value> {
        self.columns
            .iter()
            .position(|c| c == name)
            .and_then(|idx| self.values.get(idx))
    }

    /// Get column names
    pub fn columns(&self) -> &[String] {
        &self.columns
    }
}

/// Column metadata
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ColumnMeta {
    /// Column name
    #[serde(default)]
    pub name: String,
    /// Data type (database-specific string)
    #[serde(default)]
    pub data_type: String,
    /// Whether the column can be NULL
    #[serde(default)]
    pub nullable: bool,
    /// Column ordinal position (0-based)
    #[serde(default)]
    pub ordinal: usize,
    /// Maximum character length (for string types)
    #[serde(default)]
    pub max_length: Option<i64>,
    /// Numeric precision
    #[serde(default)]
    pub precision: Option<i32>,
    /// Numeric scale
    #[serde(default)]
    pub scale: Option<i32>,
    /// Whether the column is auto-increment
    #[serde(default)]
    pub auto_increment: bool,
    /// Default value expression
    #[serde(default)]
    pub default_value: Option<String>,
    /// Column comment/description
    #[serde(default)]
    pub comment: Option<String>,
    /// Enum values (for enum/set types)
    /// PostgreSQL: fetched from pg_enum
    /// MySQL: parsed from ENUM('a','b','c') type definition
    #[serde(default)]
    pub enum_values: Option<Vec<String>>,
}

/// Query result
#[derive(Debug, Clone)]
pub struct QueryResult {
    /// Unique query ID
    pub id: Uuid,
    /// Column metadata
    pub columns: Vec<ColumnMeta>,
    /// Result rows
    pub rows: Vec<Row>,
    /// Total row count (if known)
    pub total_rows: Option<u64>,
    /// Whether `total_rows` is an estimate from database metadata
    /// (e.g. `information_schema.TABLES` for MySQL, `pg_class.reltuples`
    /// for PostgreSQL) rather than an exact COUNT(*).
    pub is_estimated_total: bool,
    /// Rows affected (for DML statements)
    pub affected_rows: u64,
    /// Execution time in milliseconds
    pub execution_time_ms: u64,
    /// Warnings from the database
    pub warnings: Vec<String>,
}

impl QueryResult {
    /// Create a new empty query result
    pub fn empty() -> Self {
        Self {
            id: Uuid::new_v4(),
            columns: Vec::new(),
            rows: Vec::new(),
            total_rows: None,
            is_estimated_total: false,
            affected_rows: 0,
            execution_time_ms: 0,
            warnings: Vec::new(),
        }
    }

    /// Get the number of columns
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Get the number of rows
    pub fn row_count(&self) -> usize {
        self.rows.len()
    }
}

/// Result of a single statement in a batch
#[derive(Debug, Clone)]
pub struct StatementResult {
    /// Whether this was a query (SELECT) or a command (INSERT/UPDATE/DELETE)
    pub is_query: bool,
    /// Query result (if is_query is true)
    pub result: Option<QueryResult>,
    /// Rows affected (if is_query is false)
    pub affected_rows: u64,
    /// Error message (if execution failed)
    pub error: Option<String>,
}
