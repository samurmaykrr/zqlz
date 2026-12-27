//! ClickHouse type names, and values to and from the text the server uses for them.

use std::fmt;

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use serde_json::value::RawValue;
use zqlz_core::{ColumnMeta, Value};

use crate::sql;

/// Stands for byte `b` of text that is not UTF-8 as `ESCAPED_BYTES + b`, in a private-use range
/// that real text has no reason to use.
const ESCAPED_BYTES: u32 = 0x10_FF00;

/// `Name(arguments)`; the arguments are empty for a type without any.
pub(crate) fn split_type(data_type: &str) -> (&str, &str) {
    let data_type = data_type.trim();
    match data_type.find('(') {
        Some(open) => (
            data_type[..open].trim_end(),
            data_type[open + 1..].strip_suffix(')').unwrap_or(""),
        ),
        None => (data_type, ""),
    }
}

/// Splits at the commas that are outside of parentheses and quotes.
pub(crate) fn split_arguments(arguments: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0_usize;
    let mut quote = None;
    let mut start = 0;
    let mut characters = arguments.char_indices();
    while let Some((index, character)) = characters.next() {
        match (quote, character) {
            (Some(_), '\\') => {
                characters.next();
            }
            (Some(open), _) if open == character => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '`' | '"') => quote = Some(character),
            (None, '(' | '[' | '{') => depth += 1,
            (None, ')' | ']' | '}') => depth = depth.saturating_sub(1),
            (None, ',') if depth == 0 => {
                parts.push(arguments[start..index].trim());
                start = index + 1;
            }
            _ => {}
        }
    }
    let last = arguments[start..].trim();
    if !last.is_empty() {
        parts.push(last);
    }
    parts
}

/// The type that holds the values, without `Nullable`, `LowCardinality` and
/// `SimpleAggregateFunction` around it, and whether NULL is one of them.
pub(crate) fn unwrap_type(data_type: &str) -> (&str, bool) {
    let mut inner = data_type.trim();
    let mut nullable = false;
    loop {
        let (name, arguments) = split_type(inner);
        match name {
            "Nullable" => {
                nullable = true;
                inner = arguments.trim();
            }
            "LowCardinality" => inner = arguments.trim(),
            "SimpleAggregateFunction" => {
                let Some(value_type) = split_arguments(arguments).last().copied() else {
                    return (inner, nullable);
                };
                inner = value_type;
            }
            // These hold NULL without being wrapped.
            "Variant" | "Dynamic" | "Nothing" => return (inner, true),
            _ => return (inner, nullable),
        }
    }
}

/// `Tuple` and `Nested` elements may be named, as in `Tuple(id UInt8, `a b` String)`.
fn element_type(element: &str) -> &str {
    let after_name = if let Some(quoted) = element.strip_prefix('`') {
        quoted.find('`').map(|end| &quoted[end + 1..])
    } else {
        let end = element
            .find(|character: char| character.is_whitespace() || character == '(')
            .unwrap_or(element.len());
        element[end..]
            .starts_with(char::is_whitespace)
            .then(|| &element[end..])
    };
    after_name.map_or(element, str::trim)
}

fn geometry_as_plain_type(name: &str) -> Option<&'static str> {
    Some(match name {
        "Point" => "Tuple(Float64, Float64)",
        "Ring" | "LineString" | "MultiPoint" => "Array(Tuple(Float64, Float64))",
        "Polygon" | "MultiLineString" => "Array(Array(Tuple(Float64, Float64)))",
        "MultiPolygon" => "Array(Array(Array(Tuple(Float64, Float64))))",
        _ => return None,
    })
}

/// Whether values of the type are lists or records rather than single values.
pub(crate) fn is_composite(data_type: &str) -> bool {
    let (inner, _) = unwrap_type(data_type);
    let name = split_type(inner).0;
    matches!(name, "Array" | "Map" | "Tuple" | "Nested") || geometry_as_plain_type(name).is_some()
}

/// Whether the text of a value is the value itself.
pub(crate) fn is_text(data_type: &str) -> bool {
    matches!(
        split_type(unwrap_type(data_type).0).0,
        "String" | "FixedString"
    )
}

pub(crate) fn is_float(data_type: &str) -> bool {
    matches!(
        split_type(unwrap_type(data_type).0).0,
        "Float32" | "Float64" | "BFloat16"
    )
}

pub(crate) fn enum_values(data_type: &str) -> Option<Vec<String>> {
    let (name, arguments) = split_type(unwrap_type(data_type).0);
    if !matches!(name, "Enum" | "Enum8" | "Enum16") {
        return None;
    }
    Some(
        split_arguments(arguments)
            .into_iter()
            .filter_map(|entry| {
                let end = entry.rfind('\'')?;
                Some(unescape(entry.get(1..end)?))
            })
            .collect(),
    )
}

fn unescape(quoted: &str) -> String {
    let mut text = String::with_capacity(quoted.len());
    let mut characters = quoted.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            text.push(character);
            continue;
        }
        match characters.next() {
            Some('n') => text.push('\n'),
            Some('r') => text.push('\r'),
            Some('t') => text.push('\t'),
            Some('0') => text.push('\0'),
            Some(other) => text.push(other),
            None => {}
        }
    }
    text
}

pub(crate) fn precision_and_scale(data_type: &str) -> (Option<i32>, Option<i32>) {
    let (name, arguments) = split_type(unwrap_type(data_type).0);
    let arguments = split_arguments(arguments);
    let number = |index: usize| arguments.get(index).and_then(|text| text.parse().ok());
    match name {
        "Decimal" => (number(0), number(1)),
        "DateTime64" | "Time64" => (number(0), None),
        _ => (None, None),
    }
}

pub(crate) fn max_length(data_type: &str) -> Option<i64> {
    let (name, arguments) = split_type(unwrap_type(data_type).0);
    (name == "FixedString")
        .then(|| arguments.trim().parse().ok())
        .flatten()
}

pub(crate) fn column_meta(ordinal: usize, name: String, data_type: String) -> ColumnMeta {
    let (precision, scale) = precision_and_scale(&data_type);
    ColumnMeta {
        nullable: unwrap_type(&data_type).1,
        ordinal,
        max_length: max_length(&data_type),
        precision,
        scale,
        enum_values: enum_values(&data_type),
        name,
        data_type,
        ..Default::default()
    }
}

/// Reads a line of server output, which holds the bytes of `String` values as they are stored.
/// The flag says that some of them were not UTF-8 and were replaced.
pub(crate) fn line_text(line: &[u8]) -> (std::borrow::Cow<'_, str>, bool) {
    let Err(_) = std::str::from_utf8(line) else {
        return (String::from_utf8_lossy(line), false);
    };
    let mut text = String::with_capacity(line.len() + 16);
    for chunk in line.utf8_chunks() {
        text.push_str(chunk.valid());
        text.extend(
            chunk
                .invalid()
                .iter()
                .filter_map(|byte| char::from_u32(ESCAPED_BYTES + u32::from(*byte))),
        );
    }
    (text.into(), true)
}

fn text_or_bytes(text: String, escaped: bool) -> Value {
    let byte_of = |character: char| {
        u32::from(character)
            .checked_sub(ESCAPED_BYTES)
            .and_then(|byte| u8::try_from(byte).ok())
    };
    if !escaped || !text.chars().any(|character| byte_of(character).is_some()) {
        return Value::String(text);
    }
    let mut bytes = Vec::with_capacity(text.len());
    for character in text.chars() {
        match byte_of(character) {
            Some(byte) => bytes.push(byte),
            None => bytes.extend_from_slice(character.encode_utf8(&mut [0; 4]).as_bytes()),
        }
    }
    Value::Bytes(bytes)
}

/// Reads one JSON value of a result as a value of its column's type.
pub(crate) fn decode(raw: &RawValue, data_type: &str, escaped: bool) -> Value {
    let raw_text = raw.get();
    if raw_text == "null" {
        return Value::Null;
    }
    let (inner, _) = unwrap_type(data_type);
    let (name, arguments) = split_type(inner);
    let string = || serde_json::from_str::<String>(raw_text).ok();
    // Users that may not change settings get 64-bit integers and decimals in quotes.
    let number = || raw_text.trim_matches('"');
    let decoded = match name {
        "Bool" => raw_text.parse().ok().map(Value::Bool),
        "Int8" => number().parse().ok().map(Value::Int8),
        "UInt8" | "Int16" => number().parse().ok().map(Value::Int16),
        "UInt16" | "Int32" => number().parse().ok().map(Value::Int32),
        "UInt32" | "Int64" => number().parse().ok().map(Value::Int64),
        "UInt64" => number()
            .parse()
            .map(Value::Int64)
            .ok()
            .or_else(|| Some(Value::Decimal(number().to_string()))),
        "Int128" | "UInt128" | "Int256" | "UInt256" | "Decimal" => {
            Some(Value::Decimal(number().to_string()))
        }
        "Float32" | "BFloat16" => number().parse().ok().map(Value::Float32),
        "Float64" => number().parse().ok().map(Value::Float64),
        "String" => string().map(|text| text_or_bytes(text, escaped)),
        // Padding of short text; in binary data the zeros are part of the value.
        "FixedString" => string().map(|text| match text_or_bytes(text, escaped) {
            Value::String(text) => Value::String(text.trim_end_matches('\0').to_string()),
            other => other,
        }),
        "AggregateFunction" => string().map(|text| match text_or_bytes(text, escaped) {
            Value::String(text) => Value::Bytes(text.into_bytes()),
            other => other,
        }),
        "UUID" => string().and_then(|text| text.parse().ok().map(Value::Uuid)),
        "Date" | "Date32" => string().and_then(|text| {
            NaiveDate::parse_from_str(&text, "%Y-%m-%d")
                .ok()
                .map(Value::Date)
        }),
        "DateTime" | "DateTime32" | "DateTime64" => string().and_then(|text| {
            NaiveDateTime::parse_from_str(&text, "%Y-%m-%d %H:%M:%S%.f")
                .ok()
                .map(Value::DateTime)
        }),
        // A `Time` may be negative or longer than a day, which stays text.
        "Time" | "Time64" => string().and_then(|text| {
            NaiveTime::parse_from_str(&text, "%H:%M:%S%.f")
                .ok()
                .map(Value::Time)
        }),
        "Array" if !is_composite(arguments) || split_type(arguments).0 == "Array" => {
            serde_json::from_str::<Vec<&RawValue>>(raw_text)
                .ok()
                .map(|items| {
                    items
                        .into_iter()
                        .map(|item| decode(item, arguments, escaped))
                        .collect::<Vec<_>>()
                })
                .filter(|items| !items.iter().any(has_composite_text))
                .map(Value::Array)
                .or_else(|| Some(Value::String(server_text(raw, inner))))
        }
        _ if is_composite(inner) => Some(Value::String(server_text(raw, inner))),
        _ => None,
    };
    decoded.unwrap_or_else(|| untyped(raw, escaped))
}

/// Whether an array element is itself text for a list of records.
fn has_composite_text(item: &Value) -> bool {
    matches!(item, Value::String(text) if text.starts_with("[("))
}

/// Values of `JSON`, `Dynamic`, `Variant`, intervals, addresses, enums and types this version
/// does not know.
fn untyped(raw: &RawValue, escaped: bool) -> Value {
    let text = raw.get();
    if let Ok(string) = serde_json::from_str::<String>(text) {
        return text_or_bytes(string, escaped);
    }
    if let Ok(boolean) = text.parse::<bool>() {
        return Value::Bool(boolean);
    }
    if let Ok(integer) = text.parse::<i64>() {
        return Value::Int64(integer);
    }
    if text.starts_with(['{', '[']) {
        return match serde_json::from_str(text) {
            Ok(value) if !has_rounded_number(text) => Value::Json(value),
            _ => Value::String(text.to_string()),
        };
    }
    if text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Value::Decimal(text.to_string());
    }
    match text.parse() {
        Ok(float) => Value::Float64(float),
        Err(_) => Value::String(text.to_string()),
    }
}

/// Whether the JSON holds an integer too long for `serde_json` to keep all of its digits.
fn has_rounded_number(json: &str) -> bool {
    let mut digits = 0;
    let mut in_string = false;
    let mut characters = json.chars();
    while let Some(character) = characters.next() {
        match character {
            '\\' if in_string => {
                characters.next();
            }
            '"' => in_string = !in_string,
            '0'..='9' if !in_string => {
                digits += 1;
                if digits > 19 {
                    return true;
                }
                continue;
            }
            _ => {}
        }
        digits = 0;
    }
    false
}

/// The keys and values of a JSON object in the order they were written.
struct Entries<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> serde::Deserialize<'de> for Entries<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Entries<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    entries.push(entry);
                }
                Ok(Entries(entries))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// Writes a JSON value the way the server writes the type as text, such as `{'a':1}` for a map
/// and `(1,'x')` for a tuple, because the server reads that text back as the same value.
fn server_text(raw: &RawValue, data_type: &str) -> String {
    let json = raw.get();
    if json == "null" {
        return "NULL".to_string();
    }
    let (inner, _) = unwrap_type(data_type);
    let (name, arguments) = split_type(inner);
    if let Some(plain) = geometry_as_plain_type(name) {
        return server_text(raw, plain);
    }
    let items = || serde_json::from_str::<Vec<&RawValue>>(json).ok();
    let text = match name {
        "Array" => items().map(|items| {
            let items: Vec<_> = items
                .into_iter()
                .map(|item| server_text(item, arguments))
                .collect();
            format!("[{}]", items.join(","))
        }),
        "Nested" => items().map(|items| {
            let element = format!("Tuple({arguments})");
            let items: Vec<_> = items
                .into_iter()
                .map(|item| server_text(item, &element))
                .collect();
            format!("[{}]", items.join(","))
        }),
        "Tuple" => items()
            .or_else(|| {
                let entries = serde_json::from_str::<Entries<'_>>(json).ok()?;
                Some(entries.0.into_iter().map(|(_, value)| value).collect())
            })
            .map(|items| {
                let types = split_arguments(arguments);
                let items: Vec<_> = items
                    .into_iter()
                    .enumerate()
                    .map(|(index, item)| {
                        let element = types.get(index).copied().unwrap_or("String");
                        server_text(item, element_type(element))
                    })
                    .collect();
                // One value in parentheses is that value, not a tuple.
                let comma = if items.len() == 1 { "," } else { "" };
                format!("({}{comma})", items.join(","))
            }),
        "Map" => map_text(json, arguments),
        _ => None,
    };
    text.unwrap_or_else(|| match serde_json::from_str::<String>(json) {
        Ok(text) if is_number(name) => text,
        Ok(text) => sql::quote_string(&text),
        Err(_) if json.starts_with(['{', '[']) => sql::quote_string(json),
        Err(_) => json.to_string(),
    })
}

fn map_text(json: &str, arguments: &str) -> Option<String> {
    let types = split_arguments(arguments);
    let (key_type, value_type) = (types.first().copied()?, types.get(1).copied()?);
    let entry = |key: String, value: &RawValue| format!("{key}:{}", server_text(value, value_type));
    let entries: Vec<String> = if let Ok(pairs) = serde_json::from_str::<Vec<[&RawValue; 2]>>(json)
    {
        pairs
            .into_iter()
            .map(|[key, value]| entry(server_text(key, key_type), value))
            .collect()
    } else {
        let entries = serde_json::from_str::<Entries<'_>>(json).ok()?;
        let bare_key = is_number(split_type(unwrap_type(key_type).0).0) || is_composite(key_type);
        entries
            .0
            .into_iter()
            .map(|(key, value)| {
                let key = if bare_key {
                    key
                } else {
                    sql::quote_string(&key)
                };
                entry(key, value)
            })
            .collect()
    };
    Some(format!("{{{}}}", entries.join(",")))
}

fn is_number(name: &str) -> bool {
    ["Int", "UInt", "Float", "BFloat", "Decimal"]
        .iter()
        .any(|prefix| {
            name.strip_prefix(prefix)
                .is_some_and(|size| size.bytes().all(|byte| byte.is_ascii_digit()))
        })
        || name == "Bool"
}

/// A value as the text the server reads for its type.
pub(crate) fn value_text(value: &Value) -> String {
    match value {
        Value::Array(items) => {
            let items: Vec<_> = items.iter().map(element_text).collect();
            format!("[{}]", items.join(","))
        }
        Value::Json(json) => json.to_string(),
        Value::DateTime(value) => value.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        Value::DateTimeUtc(value) => value.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        Value::Time(value) => value.format("%H:%M:%S%.f").to_string(),
        other => other.to_string(),
    }
}

fn element_text(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(_)
        | Value::Int8(_)
        | Value::Int16(_)
        | Value::Int32(_)
        | Value::Int64(_)
        | Value::Decimal(_)
        | Value::Array(_) => value_text(value),
        Value::Float32(float) if float.is_finite() => format!("{float:?}"),
        Value::Float64(float) if float.is_finite() => format!("{float:?}"),
        Value::Float32(float) => float.to_string().to_ascii_lowercase(),
        Value::Float64(float) => float.to_string().to_ascii_lowercase(),
        Value::Bytes(bytes) => {
            let escaped: String = bytes.iter().map(|byte| format!("\\x{byte:02x}")).collect();
            format!("'{escaped}'")
        }
        other => sql::quote_string(&value_text(other)),
    }
}

/// An expression for `value` with exactly the type of the column it is written to, which fails
/// when the column cannot hold it. A plain literal wraps around instead, so that 300 written to
/// an `Int8` column is stored as 44.
pub(crate) fn typed_literal(value: &Value, data_type: &str) -> zqlz_core::Result<String> {
    let quoted_type = sql::quote_string(data_type);
    match value {
        Value::Null | Value::Bytes(_) => sql::literal(value),
        Value::String(text) if is_text(data_type) => Ok(sql::quote_string(text)),
        Value::Float32(_) | Value::Float64(_) if is_float(data_type) => sql::literal(value),
        Value::String(text) if is_json_for_composite(text, data_type) => Ok(format!(
            "JSONExtract({}, {quoted_type})",
            sql::quote_string(text)
        )),
        Value::Json(json) if json.is_object() && is_composite(data_type) => Ok(format!(
            "JSONExtract({}, {quoted_type})",
            sql::quote_string(&json.to_string())
        )),
        // The server reads text as a map only where it is part of something else.
        other if is_map(data_type) => Ok(format!(
            "accurateCast({}, {})[1]",
            sql::quote_string(&format!("[{}]", value_text(other))),
            sql::quote_string(&format!("Array({data_type})"))
        )),
        other => Ok(format!(
            "accurateCast({}, {quoted_type})",
            sql::quote_string(&value_text(other))
        )),
    }
}

fn is_map(data_type: &str) -> bool {
    split_type(unwrap_type(data_type).0).0 == "Map"
}

/// The server's own map text puts names in single quotes, so an object it cannot read as one
/// was typed as JSON.
fn is_json_for_composite(text: &str, data_type: &str) -> bool {
    is_composite(data_type)
        && text.trim_start().starts_with('{')
        && serde_json::from_str::<Entries<'_>>(text).is_ok_and(|entries| !entries.0.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(json: &str, data_type: &str) -> Value {
        let raw: &RawValue = serde_json::from_str(json).unwrap();
        decode(raw, data_type, false)
    }

    #[test]
    fn numbers_keep_every_digit() {
        assert_eq!(read("5", "UInt8"), Value::Int16(5));
        assert_eq!(
            read("9007199254740993", "UInt64"),
            Value::Int64(9_007_199_254_740_993)
        );
        let huge = "18446744073709551615";
        assert_eq!(read(huge, "UInt64"), Value::Decimal(huge.into()));
        assert_eq!(
            read(&format!("\"{huge}\""), "Nullable(UInt256)"),
            Value::Decimal(huge.into())
        );
        assert_eq!(
            read("0.12345678901234567890", "Decimal(38, 20)"),
            Value::Decimal("0.12345678901234567890".into())
        );
        assert!(matches!(read("\"nan\"", "Float64"), Value::Float64(value) if value.is_nan()));
        assert_eq!(
            read("\"-inf\"", "Float32"),
            Value::Float32(f32::NEG_INFINITY)
        );
    }

    #[test]
    fn records_read_as_the_servers_own_text() {
        let map = "LowCardinality(Map(String, Array(UInt8)))";
        assert_eq!(
            read(r#"[["it's",[1,2]]]"#, map),
            Value::String(r"{'it\'s':[1,2]}".into())
        );
        assert_eq!(read(r#"{"a":[1]}"#, map), Value::String("{'a':[1]}".into()));
        assert_eq!(
            read(r#"{"7":"x"}"#, "Map(UInt8, String)"),
            Value::String("{7:'x'}".into())
        );
        let tuple = "Tuple(id UInt8, `a b` Nullable(String), e Enum8('x y' = 1))";
        assert_eq!(
            read(r#"[1,null,"x y"]"#, tuple),
            Value::String("(1,NULL,'x y')".into())
        );
        assert_eq!(
            read(r#"{"id":1,"a b":"q","e":"x y"}"#, tuple),
            Value::String("(1,'q','x y')".into())
        );
        assert_eq!(read("[7]", "Tuple(UInt8)"), Value::String("(7,)".into()));
        assert_eq!(
            read("[[1,2.5],[0,0]]", "Ring"),
            Value::String("[(1,2.5),(0,0)]".into())
        );
        assert_eq!(
            read(r#"[["a",1]]"#, "Nested(k String, v UInt8)"),
            Value::String("[('a',1)]".into())
        );
    }

    #[test]
    fn arrays_of_plain_values_stay_arrays() {
        assert_eq!(
            read(r#"[["a",null]]"#, "Array(Array(Nullable(String)))"),
            Value::Array(vec![Value::Array(vec![
                Value::String("a".into()),
                Value::Null
            ])])
        );
        assert_eq!(
            read("[[[1,2]]]", "Array(Array(Tuple(UInt8, UInt8)))"),
            Value::String("[[(1,2)]]".into())
        );
    }

    #[test]
    fn bytes_that_are_not_text_survive() {
        let (line, escaped) = line_text(b"[\"a\xff\"]");
        assert!(escaped);
        let values: Vec<&RawValue> = serde_json::from_str(&line).unwrap();
        assert_eq!(
            decode(values[0], "String", escaped),
            Value::Bytes(vec![b'a', 0xff])
        );
    }

    #[test]
    fn dynamic_values_take_the_type_they_look_like() {
        assert_eq!(read("5", "Dynamic"), Value::Int64(5));
        assert_eq!(read("\"5\"", "Dynamic"), Value::String("5".into()));
        assert_eq!(
            read(r#"{"a":1}"#, "JSON(a UInt8)"),
            Value::Json(serde_json::json!({"a": 1}))
        );
        let long = r#"{"a":123456789012345678901234}"#;
        assert_eq!(read(long, "Variant(JSON)"), Value::String(long.into()));
    }

    #[test]
    fn times_longer_than_a_day_stay_text() {
        assert!(matches!(
            read("\"12:30:00.5\"", "Time64(3)"),
            Value::Time(_)
        ));
        assert_eq!(
            read("\"999:59:59\"", "Time"),
            Value::String("999:59:59".into())
        );
    }

    #[test]
    fn column_details_come_from_the_type() {
        let column = column_meta(
            0,
            "e".into(),
            "Nullable(Enum8('a' = 1, 'b\\'c, d' = 2))".into(),
        );
        assert!(column.nullable);
        assert_eq!(column.enum_values, Some(vec!["a".into(), "b'c, d".into()]));
        let column = column_meta(0, "d".into(), "Decimal(18, 4)".into());
        assert_eq!((column.precision, column.scale), (Some(18), Some(4)));
        assert!(!column.nullable);
        assert!(unwrap_type("LowCardinality(Nullable(String))").1);
        assert_eq!(
            unwrap_type("SimpleAggregateFunction(sum, UInt64)").0,
            "UInt64"
        );
    }

    #[test]
    fn typed_literals_name_the_column_type() {
        let text = |value: Value, data_type: &str| typed_literal(&value, data_type).unwrap();
        assert_eq!(text(Value::String("a".into()), "String"), "'a'");
        assert_eq!(
            text(Value::String("5".into()), "UInt8"),
            "accurateCast('5', 'UInt8')"
        );
        assert_eq!(
            text(Value::String("{\"a\":1}".into()), "Map(String, UInt8)"),
            "JSONExtract('{\"a\":1}', 'Map(String, UInt8)')"
        );
        assert_eq!(
            text(Value::String("{'a':1}".into()), "Map(String, UInt8)"),
            "accurateCast('[{\\'a\\':1}]', 'Array(Map(String, UInt8))')[1]"
        );
        assert_eq!(
            text(
                Value::Array(vec![Value::String("x'y".into()), Value::Null]),
                "Array(Nullable(String))"
            ),
            "accurateCast('[\\'x\\\\\\'y\\',NULL]', 'Array(Nullable(String))')"
        );
    }
}
