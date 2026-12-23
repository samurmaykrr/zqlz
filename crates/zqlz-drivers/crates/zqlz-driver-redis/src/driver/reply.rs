//! Replies kept in their nested shape, for callers that read `FT.INFO`-style records.

use zqlz_core::{Connection, Result, ZqlzError};

use super::connection::RedisConnection;
use super::parsing::bytes_to_display_string;

#[derive(Clone, Debug, PartialEq)]
pub enum RedisReply {
    Nil,
    Integer(i64),
    Double(f64),
    Boolean(bool),
    Text(String),
    Array(Vec<RedisReply>),
    Map(Vec<(RedisReply, RedisReply)>),
    Error(String),
}

impl RedisReply {
    /// Scalars as text; `None` for nil, arrays and maps.
    pub fn text(&self) -> Option<String> {
        match self {
            Self::Integer(value) => Some(value.to_string()),
            Self::Double(value) => Some(value.to_string()),
            Self::Boolean(value) => Some(value.to_string()),
            Self::Text(value) | Self::Error(value) => Some(value.clone()),
            Self::Nil | Self::Array(_) | Self::Map(_) => None,
        }
    }

    pub fn items(&self) -> &[RedisReply] {
        match self {
            Self::Array(items) => items,
            _ => &[],
        }
    }

    /// A record's `name, value` pairs, from a RESP3 map or a RESP2 flat array.
    pub fn pairs(&self) -> Vec<(String, &RedisReply)> {
        match self {
            Self::Map(entries) => entries
                .iter()
                .filter_map(|(name, value)| Some((name.text()?, value)))
                .collect(),
            Self::Array(items) => items
                .as_chunks::<2>()
                .0
                .iter()
                .filter_map(|pair| Some((pair[0].text()?, &pair[1])))
                .collect(),
            _ => Vec::new(),
        }
    }

    pub fn field(&self, name: &str) -> Option<&RedisReply> {
        self.pairs()
            .into_iter()
            .find(|(field, _)| field.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    }

    pub(super) fn from_value(value: &redis::Value) -> Self {
        match value {
            redis::Value::Nil => Self::Nil,
            redis::Value::Int(value) => Self::Integer(*value),
            redis::Value::Double(value) => Self::Double(*value),
            redis::Value::Boolean(value) => Self::Boolean(*value),
            redis::Value::BulkString(bytes) => Self::Text(bytes_to_display_string(bytes)),
            redis::Value::SimpleString(text) => Self::Text(text.clone()),
            redis::Value::VerbatimString { text, .. } => Self::Text(text.clone()),
            redis::Value::Okay => Self::Text("OK".to_string()),
            redis::Value::BigNumber(number) => Self::Text(number.to_string()),
            redis::Value::Array(items)
            | redis::Value::Set(items)
            | redis::Value::Push { data: items, .. } => {
                Self::Array(items.iter().map(Self::from_value).collect())
            }
            redis::Value::Map(entries) => Self::Map(
                entries
                    .iter()
                    .map(|(name, value)| (Self::from_value(name), Self::from_value(value)))
                    .collect(),
            ),
            redis::Value::Attribute { data, .. } => Self::from_value(data),
            redis::Value::ServerError(error) => Self::Error(match error.details() {
                Some(detail) => format!("{} {detail}", error.code()),
                None => error.code().to_string(),
            }),
        }
    }
}

impl RedisConnection {
    /// The Redis connection behind a trait object, for what only Redis can do.
    pub fn of(connection: &dyn Connection) -> Result<&Self> {
        connection
            .as_any()
            .and_then(|connection| connection.downcast_ref())
            .ok_or_else(|| ZqlzError::NotSupported("This is not a Redis connection".into()))
    }

    /// Runs `command` (which may name a subcommand, like `FUNCTION LIST`) with `arguments`
    /// passed unparsed.
    pub async fn reply(&self, command: &str, arguments: &[String]) -> Result<RedisReply> {
        let mut words = command.split_whitespace();
        let name = words
            .next()
            .ok_or_else(|| ZqlzError::Driver("Empty command".to_string()))?;
        let mut command_builder = redis::cmd(name);
        command_builder.arg(words.collect::<Vec<_>>());
        command_builder.arg(arguments);
        let value = self.send(&command_builder).await?;
        Ok(RedisReply::from_value(&value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_records_read_as_pairs() {
        let reply = RedisReply::from_value(&redis::Value::Array(vec![
            redis::Value::BulkString(b"index_name".to_vec()),
            redis::Value::BulkString(b"products".to_vec()),
            redis::Value::BulkString(b"num_docs".to_vec()),
            redis::Value::Int(3),
        ]));
        assert_eq!(
            reply.field("NUM_DOCS").and_then(RedisReply::text),
            Some("3".to_string())
        );
        assert_eq!(reply.pairs().len(), 2);
    }
}
