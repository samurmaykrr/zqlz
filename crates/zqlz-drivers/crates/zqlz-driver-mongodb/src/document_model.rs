//! Lossless editing model for one BSON document: Extended JSON in and out, typed values, and
//! path based edits that keep field order.

use std::fmt;

use bson::{Binary, Bson, DateTime, Document, oid::ObjectId, spec::BinarySubtype};
use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};

const ID_FIELD: &str = "_id";

/// Keys that make a JSON object an Extended JSON value instead of an embedded document.
pub(crate) const WRAPPER_KEYS: &[&str] = &[
    "$oid",
    "$date",
    "$numberInt",
    "$numberLong",
    "$numberDouble",
    "$numberDecimal",
    "$binary",
    "$uuid",
    "$timestamp",
    "$regularExpression",
    "$symbol",
    "$code",
    "$minKey",
    "$maxKey",
    "$undefined",
    "$dbPointer",
];

pub type ModelResult<T> = Result<T, String>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PathSegment {
    Field(String),
    Index(usize),
}

pub type Path = Vec<PathSegment>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BsonKind {
    String,
    Int32,
    Int64,
    Double,
    Decimal128,
    Boolean,
    Null,
    ObjectId,
    Date,
    Binary,
    Object,
    Array,
    /// Regex, timestamp, code and the other types edited as their Extended JSON form.
    ExtendedJson,
}

impl BsonKind {
    pub const ALL: [Self; 13] = [
        Self::String,
        Self::Int32,
        Self::Int64,
        Self::Double,
        Self::Decimal128,
        Self::Boolean,
        Self::Null,
        Self::ObjectId,
        Self::Date,
        Self::Binary,
        Self::Object,
        Self::Array,
        Self::ExtendedJson,
    ];

    pub fn of(value: &Bson) -> Self {
        match value {
            Bson::String(_) => Self::String,
            Bson::Int32(_) => Self::Int32,
            Bson::Int64(_) => Self::Int64,
            Bson::Double(_) => Self::Double,
            Bson::Decimal128(_) => Self::Decimal128,
            Bson::Boolean(_) => Self::Boolean,
            Bson::Null => Self::Null,
            Bson::ObjectId(_) => Self::ObjectId,
            Bson::DateTime(_) => Self::Date,
            Bson::Binary(_) => Self::Binary,
            Bson::Document(_) => Self::Object,
            Bson::Array(_) => Self::Array,
            _ => Self::ExtendedJson,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::String => "String",
            Self::Int32 => "Int32",
            Self::Int64 => "Int64",
            Self::Double => "Double",
            Self::Decimal128 => "Decimal128",
            Self::Boolean => "Boolean",
            Self::Null => "Null",
            Self::ObjectId => "ObjectId",
            Self::Date => "Date",
            Self::Binary => "Binary",
            Self::Object => "Object",
            Self::Array => "Array",
            Self::ExtendedJson => "Extended JSON",
        }
    }

    pub fn is_container(self) -> bool {
        matches!(self, Self::Object | Self::Array)
    }

    /// Parses the text typed for a value of this kind. Binary takes `subtype:base64`, or bare
    /// base64 for the generic subtype.
    pub fn parse(self, text: &str) -> ModelResult<Bson> {
        let trimmed = text.trim();
        let invalid = |detail: &dyn fmt::Display| format!("Invalid {}: {detail}", self.label());
        Ok(match self {
            Self::String => Bson::String(text.to_string()),
            Self::Int32 => Bson::Int32(trimmed.parse().map_err(|error| invalid(&error))?),
            Self::Int64 => Bson::Int64(trimmed.parse().map_err(|error| invalid(&error))?),
            Self::Double => Bson::Double(trimmed.parse().map_err(|error| invalid(&error))?),
            Self::Decimal128 => Bson::Decimal128(trimmed.parse().map_err(|error| invalid(&error))?),
            Self::Boolean => Bson::Boolean(trimmed.parse().map_err(|error| invalid(&error))?),
            Self::Null => Bson::Null,
            Self::ObjectId if trimmed.is_empty() => Bson::ObjectId(ObjectId::new()),
            Self::ObjectId => {
                Bson::ObjectId(ObjectId::parse_str(trimmed).map_err(|error| invalid(&error))?)
            }
            Self::Date if trimmed.is_empty() => Bson::DateTime(DateTime::now()),
            Self::Date => match trimmed.parse::<i64>() {
                Ok(milliseconds) => Bson::DateTime(DateTime::from_millis(milliseconds)),
                Err(_) => Bson::DateTime(
                    DateTime::parse_rfc3339_str(trimmed)
                        .map_err(|_| invalid(&"use RFC 3339, e.g. 2024-01-31T12:00:00Z"))?,
                ),
            },
            Self::Binary => {
                let (subtype, base64) = match trimmed.split_once(':') {
                    Some((subtype, base64)) => (
                        subtype
                            .trim()
                            .parse::<u8>()
                            .map_err(|_| invalid(&"the subtype must be 0 to 255"))?,
                        base64.trim(),
                    ),
                    None => (0, trimmed),
                };
                Bson::Binary(
                    Binary::from_base64(base64, Some(BinarySubtype::from(subtype)))
                        .map_err(|error| invalid(&error))?,
                )
            }
            Self::Object => match parse_value(if trimmed.is_empty() { "{}" } else { trimmed })? {
                value @ Bson::Document(_) => value,
                _ => return Err(invalid(&"expected a JSON object")),
            },
            Self::Array => match parse_value(if trimmed.is_empty() { "[]" } else { trimmed })? {
                value @ Bson::Array(_) => value,
                _ => return Err(invalid(&"expected a JSON array")),
            },
            Self::ExtendedJson => parse_value(trimmed)?,
        })
    }
}

/// The text the value editor shows for `value`; [`BsonKind::parse`] reads it back unchanged.
pub fn value_text(value: &Bson) -> String {
    match value {
        Bson::String(text) => text.clone(),
        Bson::Int32(number) => number.to_string(),
        Bson::Int64(number) => number.to_string(),
        Bson::Double(number) => number.to_string(),
        Bson::Decimal128(number) => number.to_string(),
        Bson::Boolean(flag) => flag.to_string(),
        Bson::Null => String::new(),
        Bson::ObjectId(id) => id.to_hex(),
        Bson::DateTime(date) => date
            .try_to_rfc3339_string()
            .unwrap_or_else(|_| date.timestamp_millis().to_string()),
        Bson::Binary(binary) => {
            let extended = value.clone().into_canonical_extjson();
            let base64 = extended["$binary"]["base64"].as_str().unwrap_or_default();
            format!("{}:{base64}", u8::from(binary.subtype))
        }
        _ => format!("{:#}", value.clone().into_canonical_extjson()),
    }
}

/// Canonical Extended JSON, which names every type so that parsing it back is lossless.
pub fn to_extended_json(document: &Document) -> String {
    format!(
        "{:#}",
        Bson::Document(document.clone()).into_canonical_extjson()
    )
}

pub fn parse_document(text: &str) -> ModelResult<Document> {
    match parse_value(text)? {
        Bson::Document(document) => Ok(document),
        _ => Err("A MongoDB document must be a JSON object".to_string()),
    }
}

/// Parses canonical or relaxed Extended JSON. Repeated field names are an error because keeping
/// only one of them would silently drop data when a whole document is saved.
pub fn parse_value(text: &str) -> ModelResult<Bson> {
    let mut check = serde_json::Deserializer::from_str(text);
    UniqueKeys
        .deserialize(&mut check)
        .map_err(|error| format!("Invalid JSON: {error}"))?;
    let value = serde_json::from_str::<serde_json::Value>(text)
        .map_err(|error| format!("Invalid JSON: {error}"))?;
    json_to_bson(value)
}

/// Extended JSON wrappers become their BSON type; plain numbers follow relaxed Extended JSON
/// (Int32 when it fits, then Int64, then Double).
fn json_to_bson(value: serde_json::Value) -> ModelResult<Bson> {
    match value {
        serde_json::Value::Array(values) => values
            .into_iter()
            .map(json_to_bson)
            .collect::<ModelResult<Vec<_>>>()
            .map(Bson::Array),
        serde_json::Value::Object(object)
            if !object
                .keys()
                .any(|key| WRAPPER_KEYS.contains(&key.as_str())) =>
        {
            let mut document = Document::new();
            for (key, value) in object {
                document.insert(key, json_to_bson(value)?);
            }
            Ok(Bson::Document(document))
        }
        other => Bson::try_from(other).map_err(|error| format!("Invalid Extended JSON: {error}")),
    }
}

struct UniqueKeys;

impl<'de> DeserializeSeed<'de> for UniqueKeys {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for UniqueKeys {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<(), A::Error> {
        while sequence.next_element_seed(UniqueKeys)?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut keys = std::collections::HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key.clone()) {
                return Err(serde::de::Error::custom(format!(
                    "field \"{key}\" appears more than once"
                )));
            }
            map.next_value_seed(UniqueKeys)?;
        }
        Ok(())
    }
}

/// An existing document keeps its `_id`: same value and same BSON type.
pub fn check_id_unchanged(original: &Document, edited: &Document) -> ModelResult<()> {
    let canonical = |document: &Document| {
        document
            .get(ID_FIELD)
            .map(|id| id.clone().into_canonical_extjson().to_string())
    };
    if canonical(original) == canonical(edited) {
        Ok(())
    } else {
        Err("_id cannot be changed on an existing document".to_string())
    }
}

/// Whether two `_id` values name the same document. Field order is part of an embedded `_id`,
/// but numbers match across types, as in MongoDB's `_id` index; the grid loses their width.
pub fn same_id(left: &Bson, right: &Bson) -> bool {
    fn key(value: &Bson) -> String {
        fn widen(value: &Bson) -> Bson {
            match value {
                Bson::Int32(number) => Bson::Int64((*number).into()),
                Bson::Double(number) if number.fract() == 0.0 && number.abs() < i64::MAX as f64 => {
                    Bson::Int64(*number as i64)
                }
                Bson::Document(document) => Bson::Document(
                    document
                        .iter()
                        .map(|(name, value)| (name.clone(), widen(value)))
                        .collect(),
                ),
                Bson::Array(values) => Bson::Array(values.iter().map(widen).collect()),
                other => other.clone(),
            }
        }
        widen(value).into_canonical_extjson().to_string()
    }
    key(left) == key(right)
}

pub fn is_id_path(path: &[PathSegment]) -> bool {
    matches!(path.first(), Some(PathSegment::Field(name)) if name == ID_FIELD)
}

pub fn value_at<'a>(document: &'a Document, path: &[PathSegment]) -> Option<&'a Bson> {
    let (first, rest) = path.split_first()?;
    let PathSegment::Field(name) = first else {
        return None;
    };
    rest.iter().try_fold(document.get(name)?, |value, segment| {
        match (value, segment) {
            (Bson::Document(document), PathSegment::Field(name)) => document.get(name),
            (Bson::Array(values), PathSegment::Index(index)) => values.get(*index),
            _ => None,
        }
    })
}

fn value_at_mut<'a>(document: &'a mut Document, path: &[PathSegment]) -> Option<&'a mut Bson> {
    let (first, rest) = path.split_first()?;
    let PathSegment::Field(name) = first else {
        return None;
    };
    rest.iter()
        .try_fold(document.get_mut(name)?, |value, segment| {
            match (value, segment) {
                (Bson::Document(document), PathSegment::Field(name)) => document.get_mut(name),
                (Bson::Array(values), PathSegment::Index(index)) => values.get_mut(*index),
                _ => None,
            }
        })
}

fn missing_path() -> String {
    "That field is no longer in the document".to_string()
}

pub fn set_value(document: &mut Document, path: &[PathSegment], value: Bson) -> ModelResult<()> {
    *value_at_mut(document, path).ok_or_else(missing_path)? = value;
    Ok(())
}

fn check_field_name(name: &str) -> ModelResult<()> {
    if name.is_empty() {
        return Err("Enter a field name".to_string());
    }
    // An object with such a key would be saved as the value the wrapper names.
    if WRAPPER_KEYS.contains(&name) {
        return Err(format!("\"{name}\" is reserved by Extended JSON"));
    }
    Ok(())
}

/// Canonical Extended JSON for `document`, refusing one that would not read back unchanged, such
/// as a stored embedded object whose keys spell an Extended JSON wrapper.
pub fn to_editable_json(document: &Document) -> ModelResult<String> {
    let json = to_extended_json(document);
    let bytes = |document: &Document| {
        bson::to_vec(document).map_err(|error| format!("Invalid BSON: {error}"))
    };
    if parse_document(&json).and_then(|parsed| bytes(&parsed)) == bytes(document) {
        Ok(json)
    } else {
        Err(
            "This document cannot be edited as Extended JSON without changing its types"
                .to_string(),
        )
    }
}

/// Adds `value` to the object or array at `parent` (the root when empty) and returns its path.
/// `name` is ignored for arrays, which always append.
pub fn add_value(
    document: &mut Document,
    parent: &[PathSegment],
    name: &str,
    value: Bson,
) -> ModelResult<Path> {
    let mut path = parent.to_vec();
    let target = if parent.is_empty() {
        None
    } else {
        Some(value_at_mut(document, parent).ok_or_else(missing_path)?)
    };
    let object = match target {
        None => document,
        Some(Bson::Document(object)) => object,
        Some(Bson::Array(values)) => {
            path.push(PathSegment::Index(values.len()));
            values.push(value);
            return Ok(path);
        }
        Some(_) => return Err("Only objects and arrays can hold new values".to_string()),
    };
    check_field_name(name)?;
    if object.contains_key(name) {
        return Err(format!("Field \"{name}\" already exists"));
    }
    object.insert(name, value);
    path.push(PathSegment::Field(name.to_string()));
    Ok(path)
}

/// Removes a field or array element, leaving it missing rather than `null`.
pub fn remove_value(document: &mut Document, path: &[PathSegment]) -> ModelResult<()> {
    let (last, parent) = path.split_last().ok_or_else(missing_path)?;
    let target = if parent.is_empty() {
        None
    } else {
        Some(value_at_mut(document, parent).ok_or_else(missing_path)?)
    };
    let removed = match (target, last) {
        (None, PathSegment::Field(name)) => document.remove(name).is_some(),
        (Some(Bson::Document(object)), PathSegment::Field(name)) => object.remove(name).is_some(),
        (Some(Bson::Array(values)), PathSegment::Index(index)) if *index < values.len() => {
            values.remove(*index);
            true
        }
        _ => false,
    };
    removed.then_some(()).ok_or_else(missing_path)
}

/// Renames an object field in place, keeping the field order.
pub fn rename_field(
    document: &mut Document,
    path: &[PathSegment],
    new_name: &str,
) -> ModelResult<Path> {
    let Some((PathSegment::Field(old_name), parent)) = path.split_last() else {
        return Err("Only object fields have names".to_string());
    };
    let mut renamed = parent.to_vec();
    renamed.push(PathSegment::Field(new_name.to_string()));
    if old_name == new_name {
        return Ok(renamed);
    }
    check_field_name(new_name)?;
    let object = if parent.is_empty() {
        document
    } else {
        match value_at_mut(document, parent) {
            Some(Bson::Document(object)) => object,
            _ => return Err(missing_path()),
        }
    };
    if object.contains_key(new_name) {
        return Err(format!("Field \"{new_name}\" already exists"));
    }
    if !object.contains_key(old_name) {
        return Err(missing_path());
    }
    *object = std::mem::take(object)
        .into_iter()
        .map(|(name, value)| {
            if &name == old_name {
                (new_name.to_string(), value)
            } else {
                (name, value)
            }
        })
        .collect();
    Ok(renamed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn typed_document() -> Document {
        doc! {
            "_id": ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").expect("object id"),
            "int": 7_i32,
            "long": 7_i64,
            "double": 7.0,
            "negative_zero": -0.0,
            "decimal": "12345678901234567890.123456789".parse::<bson::Decimal128>().expect("decimal"),
            "date": DateTime::from_millis(1_700_000_000_123),
            "ancient": DateTime::from_millis(-62_000_000_000_000),
            "binary": Binary { subtype: BinarySubtype::Uuid, bytes: vec![1; 16] },
            "null": Bson::Null,
            "nested": { "list": [1_i32, "two", { "three": 3_i64 }] },
            "regex": bson::Regex { pattern: "^a".into(), options: "i".into() },
            "stamp": bson::Timestamp { time: 5, increment: 6 },
            "min": Bson::MinKey,
        }
    }

    #[test]
    fn canonical_extended_json_round_trips_every_type() {
        let document = typed_document();
        let parsed = parse_document(&to_extended_json(&document)).expect("parse");
        assert_eq!(parsed, document);
        assert_eq!(
            parsed.keys().collect::<Vec<_>>(),
            document.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn value_editor_text_round_trips_every_type() {
        for (name, value) in typed_document() {
            let parsed = BsonKind::of(&value)
                .parse(&value_text(&value))
                .expect(&name);
            assert_eq!(parsed, value, "{name}");
        }
    }

    #[test]
    fn relaxed_numbers_and_dates_are_typed() {
        let parsed = parse_document(
            r#"{"small": 1, "big": 3000000000, "fraction": 1.5, "when": {"$date": "2024-01-02T03:04:05Z"}}"#,
        )
        .expect("parse");
        assert_eq!(parsed.get("small"), Some(&Bson::Int32(1)));
        assert_eq!(parsed.get("big"), Some(&Bson::Int64(3_000_000_000)));
        assert_eq!(parsed.get("fraction"), Some(&Bson::Double(1.5)));
        assert_eq!(BsonKind::of(&parsed["when"]), BsonKind::Date);
    }

    #[test]
    fn operator_like_objects_stay_documents() {
        let parsed = parse_document(r#"{"ref": {"$ref": "users", "$id": 1}}"#).expect("parse");
        assert_eq!(BsonKind::of(&parsed["ref"]), BsonKind::Object);
    }

    #[test]
    fn invalid_input_is_rejected() {
        for text in [
            "[]",
            "{",
            r#"{"a": 1, "a": 2}"#,
            r#"{"nested": [{"a": 1, "a": 2}]}"#,
            r#"{"id": {"$oid": "nope"}}"#,
            r#"{"id": {"$oid": "65a1b2c3d4e5f60718293a4b", "extra": 1}}"#,
            r#"{"n": {"$numberInt": "3000000000"}}"#,
        ] {
            assert!(parse_document(text).is_err(), "{text}");
        }
        assert!(BsonKind::Int32.parse("3000000000").is_err());
        assert!(BsonKind::Boolean.parse("yes").is_err());
        assert!(BsonKind::Binary.parse("300:AA==").is_err());
        assert!(BsonKind::Object.parse("[1]").is_err());
    }

    #[test]
    fn embedded_ids_differ_by_field_order() {
        let first = parse_value(r#"{"a": 1, "b": 2}"#).expect("id");
        let reordered = parse_value(r#"{"b": 2, "a": 1}"#).expect("id");
        assert!(same_id(&first, &first.clone()));
        assert!(!same_id(&first, &reordered));
    }

    #[test]
    fn numeric_ids_match_across_widths() {
        assert!(same_id(&Bson::Int64(5), &Bson::Int32(5)));
        assert!(same_id(&Bson::Double(5.0), &Bson::Int64(5)));
        assert!(!same_id(&Bson::Double(5.5), &Bson::Int64(5)));
        assert!(!same_id(&Bson::String("5".into()), &Bson::Int32(5)));
    }

    #[test]
    fn objects_that_would_turn_into_scalars_are_refused() {
        let mut document = bson::doc! { "object": {}, "plain": "1" };
        let object = vec![PathSegment::Field("object".to_string())];
        let added = add_value(
            &mut document,
            &object,
            "$numberInt",
            Bson::String("1".into()),
        );
        assert!(added.is_err());
        let plain = vec![PathSegment::Field("plain".to_string())];
        assert!(rename_field(&mut document, &plain, "$oid").is_err());
        assert!(to_editable_json(&document).is_ok());

        let stored = bson::doc! { "object": { "$numberInt": "1" } };
        assert!(to_editable_json(&stored).is_err());
    }

    #[test]
    fn id_must_keep_its_value_and_type() {
        let original = doc! { "_id": 1_i32, "a": 1 };
        assert!(check_id_unchanged(&original, &doc! { "a": 2, "_id": 1_i32 }).is_ok());
        for edited in [
            doc! { "_id": 2_i32 },
            doc! { "_id": 1_i64 },
            doc! { "_id": "1" },
            doc! { "a": 1 },
        ] {
            assert!(check_id_unchanged(&original, &edited).is_err(), "{edited}");
        }
    }

    #[test]
    fn path_edits_distinguish_missing_from_null_and_keep_order() {
        let mut document = doc! { "a": 1, "b": { "list": [1, 2] }, "c": 3 };
        let field = |name: &str| PathSegment::Field(name.to_string());

        set_value(&mut document, &[field("a")], Bson::Null).expect("set null");
        assert_eq!(document.get("a"), Some(&Bson::Null));
        remove_value(&mut document, &[field("a")]).expect("remove");
        assert_eq!(document.get("a"), None);

        let list = [field("b"), field("list")];
        let added = add_value(&mut document, &list, "", Bson::Int32(3)).expect("append");
        assert_eq!(added.last(), Some(&PathSegment::Index(2)));
        remove_value(
            &mut document,
            &[field("b"), field("list"), PathSegment::Index(0)],
        )
        .expect("remove element");
        assert_eq!(value_at(&document, &list), Some(&Bson::from(vec![2, 3])));

        assert!(add_value(&mut document, &[], "c", Bson::Null).is_err());
        rename_field(&mut document, &[field("b")], "renamed").expect("rename");
        assert_eq!(document.keys().collect::<Vec<_>>(), vec!["renamed", "c"]);
        assert!(rename_field(&mut document, &[field("renamed")], "c").is_err());
        assert!(remove_value(&mut document, &[field("absent")]).is_err());
    }
}
