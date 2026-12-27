//! ClickHouse SQL text: quoting, literals and `?` placeholders.

use std::iter::Peekable;
use std::str::CharIndices;

use zqlz_core::{Result, Value, ZqlzError};

pub(crate) fn quote_identifier(identifier: &str) -> String {
    format!("`{}`", identifier.replace('\\', "\\\\").replace('`', "``"))
}

pub(crate) fn qualified_name(database: &str, name: &str) -> String {
    format!("{}.{}", quote_identifier(database), quote_identifier(name))
}

pub(crate) fn quote_string(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('\'');
    for character in text.chars() {
        match character {
            '\\' => quoted.push_str("\\\\"),
            '\'' => quoted.push_str("\\'"),
            '\0' => quoted.push_str("\\0"),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            other => quoted.push(other),
        }
    }
    quoted.push('\'');
    quoted
}

/// A value as a literal the server reads back as the same value.
pub(crate) fn literal(value: &Value) -> Result<String> {
    Ok(match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Int8(value) => value.to_string(),
        Value::Int16(value) => value.to_string(),
        Value::Int32(value) => value.to_string(),
        Value::Int64(value) => value.to_string(),
        // `0.1` alone is a Float64, which never equals the Float32 nearest to 0.1.
        Value::Float32(value) => format!("toFloat32('{}')", float_text(f64::from(*value), value)),
        Value::Float64(value) if value.is_finite() => format!("{value:?}"),
        Value::Float64(value) => format!("toFloat64('{}')", float_text(*value, value)),
        // Quoted, because a bare number with many digits is read as a Float64.
        Value::Decimal(text) => {
            if !Value::is_sql_numeric_literal(text) {
                return Err(ZqlzError::Query(format!("Invalid decimal literal: {text}")));
            }
            format!("'{text}'")
        }
        Value::String(text) => quote_string(text),
        Value::Bytes(bytes) => format!("unhex('{}')", hex(bytes)),
        Value::Uuid(value) => format!("'{value}'"),
        Value::Date(value) => format!("'{value}'"),
        Value::Time(value) => format!("'{}'", value.format("%H:%M:%S%.f")),
        Value::DateTime(value) => format!("'{}'", value.format("%Y-%m-%d %H:%M:%S%.f")),
        Value::DateTimeUtc(value) => format!(
            "toDateTime64('{}', 6, 'UTC')",
            value.format("%Y-%m-%d %H:%M:%S%.6f")
        ),
        Value::Json(value) => quote_string(&value.to_string()),
        Value::Array(values) => {
            let items = values.iter().map(literal).collect::<Result<Vec<_>>>()?;
            format!("[{}]", items.join(", "))
        }
    })
}

fn float_text(value: f64, shown: &impl std::fmt::Debug) -> String {
    if value.is_nan() {
        "nan".to_string()
    } else if value.is_infinite() {
        if value > 0.0 { "inf" } else { "-inf" }.to_string()
    } else {
        format!("{shown:?}")
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Puts `params` in place of the `?` placeholders of `sql`. Question marks inside strings,
/// quoted names, comments and heredocs are left alone, and so is every one of them when there
/// are no parameters, because `condition ? a : b` is ClickHouse syntax.
pub(crate) fn bind(sql: &str, params: &[Value]) -> Result<String> {
    if params.is_empty() {
        return Ok(sql.to_string());
    }
    let mut bound = String::with_capacity(sql.len() + params.len() * 8);
    let mut remaining = params.iter();
    let mut copied = 0;
    for index in placeholders(sql) {
        let (value, start, end) = match repeated(sql, index) {
            Some((position, end)) => (params.get(position), index - 1, end),
            None => (remaining.next(), index, index + 1),
        };
        let value = value.ok_or_else(|| {
            ZqlzError::Query(format!(
                "The statement has more placeholders than the {} values given",
                params.len()
            ))
        })?;
        bound.push_str(&sql[copied..start]);
        bound.push_str(&literal(value)?);
        copied = end;
    }
    if remaining.next().is_some() {
        return Err(ZqlzError::Query(format!(
            "The statement has fewer placeholders than the {} values given",
            params.len()
        )));
    }
    bound.push_str(&sql[copied..]);
    Ok(bound)
}

/// `condition` for a second place in the same statement. Its placeholders become `{?0}`,
/// `{?1}` and so on, which [`bind`] fills in with the same values again.
pub(crate) fn again(condition: &str) -> String {
    let mut repeated = String::with_capacity(condition.len() + 8);
    let mut copied = 0;
    for (position, index) in placeholders(condition).into_iter().enumerate() {
        repeated.push_str(&condition[copied..index]);
        repeated.push_str(&format!("{{?{position}}}"));
        copied = index + 1;
    }
    repeated.push_str(&condition[copied..]);
    repeated
}

/// The position in a `{?position}` around the question mark at `index`, and where it ends.
fn repeated(sql: &str, index: usize) -> Option<(usize, usize)> {
    if !sql[..index].ends_with('{') {
        return None;
    }
    let (position, _) = sql[index + 1..].split_once('}')?;
    Some((position.parse().ok()?, index + position.len() + 2))
}

/// Where the question marks outside strings, quoted names, comments and heredocs are.
fn placeholders(sql: &str) -> Vec<usize> {
    let mut found = Vec::new();
    let mut characters = sql.char_indices().peekable();
    while let Some((index, character)) = characters.next() {
        match character {
            '\'' | '"' | '`' => skip_quoted(&mut characters, character),
            '-' if next_is(&mut characters, '-') => skip_line(&mut characters),
            '#' if matches!(characters.peek(), Some((_, ' ' | '!'))) => skip_line(&mut characters),
            '/' if next_is(&mut characters, '*') => {
                characters.next();
                // Comments can be inside of comments.
                let mut depth = 1;
                while depth > 0
                    && let Some((_, character)) = characters.next()
                {
                    if character == '*' && next_is(&mut characters, '/') {
                        characters.next();
                        depth -= 1;
                    } else if character == '/' && next_is(&mut characters, '*') {
                        characters.next();
                        depth += 1;
                    }
                }
            }
            '$' => skip_heredoc(sql, index, &mut characters),
            '?' => found.push(index),
            _ => {}
        }
    }
    found
}

fn next_is(characters: &mut Peekable<CharIndices<'_>>, expected: char) -> bool {
    characters
        .peek()
        .is_some_and(|(_, character)| *character == expected)
}

/// A doubled quote reads as the end of one string and the start of the next, which skips the
/// same text.
fn skip_quoted(characters: &mut Peekable<CharIndices<'_>>, quote: char) {
    while let Some((_, character)) = characters.next() {
        if character == '\\' {
            characters.next();
        } else if character == quote {
            break;
        }
    }
}

fn skip_line(characters: &mut Peekable<CharIndices<'_>>) {
    for (_, character) in characters.by_ref() {
        if character == '\n' {
            break;
        }
    }
}

fn skip_heredoc(sql: &str, start: usize, characters: &mut Peekable<CharIndices<'_>>) {
    let rest = &sql[start + 1..];
    let Some(tag_end) = rest.find('$') else {
        return;
    };
    if !rest[..tag_end]
        .chars()
        .all(|character| character.is_alphanumeric() || character == '_')
    {
        return;
    }
    let tag = &sql[start..start + tag_end + 2];
    let body_start = start + tag.len();
    let Some(body_end) = sql[body_start..].find(tag) else {
        return;
    };
    let end = body_start + body_end + tag.len();
    while characters.next_if(|(index, _)| *index < end).is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholders_outside_quotes_and_comments_are_bound() {
        let sql =
            "SELECT '?', `a?`, 'it\\'s ?', 'it''s ?' /* ? */, $x$ ? $x$ -- ?\n, ? WHERE b = ?";
        let bound = bind(sql, &[Value::Int64(1), Value::String("o'k".into())]).unwrap();
        assert_eq!(
            bound,
            "SELECT '?', `a?`, 'it\\'s ?', 'it''s ?' /* ? */, $x$ ? $x$ -- ?\n, 1 WHERE b = 'o\\'k'"
        );
    }

    #[test]
    fn a_condition_can_be_used_twice() {
        let condition = "a = ? AND b = '?' AND c = ?";
        let statement = format!("{condition} OR {}", again(condition));
        let params = [Value::Int64(1), Value::Int64(2)];
        assert_eq!(
            bind(&statement, &params).unwrap(),
            "a = 1 AND b = '?' AND c = 2 OR a = 1 AND b = '?' AND c = 2"
        );
    }

    #[test]
    fn a_ternary_without_parameters_is_kept() {
        assert_eq!(bind("SELECT a ? 1 : 2", &[]).unwrap(), "SELECT a ? 1 : 2");
    }

    #[test]
    fn placeholder_and_value_counts_must_match() {
        assert!(bind("SELECT ?, ?", &[Value::Int64(1)]).is_err());
        assert!(bind("SELECT ?", &[Value::Int64(1), Value::Int64(2)]).is_err());
    }

    #[test]
    fn literals_keep_their_value() {
        let text = |value: Value| literal(&value).unwrap();
        assert_eq!(text(Value::Float32(0.1)), "toFloat32('0.1')");
        assert_eq!(text(Value::Float64(f64::NAN)), "toFloat64('nan')");
        assert_eq!(text(Value::Float64(1e300)), "1e300");
        assert_eq!(text(Value::Bytes(vec![0xff, 0x00])), "unhex('ff00')");
        assert_eq!(text(Value::String("a\\b\n".into())), "'a\\\\b\\n'");
        assert_eq!(
            text(Value::Array(vec![Value::Null, Value::Int8(1)])),
            "[NULL, 1]"
        );
        assert!(literal(&Value::Decimal("1; DROP TABLE t".into())).is_err());
    }

    #[test]
    fn identifiers_escape_backticks_and_backslashes() {
        assert_eq!(quote_identifier("a`b\\c"), "`a``b\\\\c`");
    }
}
