//! `PgValue`: the `zqlz_core::Value` <-> `tokio-postgres` `ToSql`/`FromSql`
//! bridge, plus the NUMERIC binary-wire encoder/decoder and the newtype
//! wrappers used to decode PostgreSQL types `tokio-postgres` has no native
//! mapping for.

use bytes::BytesMut;
use tokio_postgres::types::{FromSql, ToSql};
use zqlz_core::Value;

use super::value_format::{
    composite_array_element_type, format_postgres_binary_display_value,
    format_postgres_network_value, format_postgres_tstzrange_value, format_postgres_tsvector_value,
    format_postgres_value_text, is_postgres_composite_array_type, is_postgres_composite_type,
    parse_postgres_array_elements,
};

/// Wrapper enum for converting zqlz_core::Value to types implementing ToSql.
/// This is needed because tokio-postgres requires owned values that implement ToSql.
#[derive(Debug)]
pub(crate) enum PgValue {
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    String(String),
    /// Sent in the text format, for the server to parse. Only for a whole parameter: array members
    /// and binary COPY have no text format.
    ServerText(String),
    Bytes(Vec<u8>),
    Uuid(uuid::Uuid),
    Json(serde_json::Value),
    DateTimeUtc(chrono::DateTime<chrono::Utc>),
    Date(chrono::NaiveDate),
    Time(chrono::NaiveTime),
    DateTime(chrono::NaiveDateTime),
    Array(Vec<PgValue>),
    /// Digits held as text so precision wider than f64 survives.
    Decimal(String),
    /// Days since 2000-01-01, including the `infinity` sentinels chrono lacks.
    DateRaw(i32),
    /// Microseconds since 2000-01-01, including the `infinity` sentinels.
    TimestampRaw(i64),
}

#[derive(Debug)]
pub(crate) struct PgNumericString(pub(crate) String);
#[derive(Debug)]
pub(crate) struct PgFallbackString(pub(crate) String);
#[derive(Debug)]
pub(crate) struct PgFallbackBytes(pub(crate) Vec<u8>);
#[derive(Debug)]
pub(crate) struct PgInetString(pub(crate) String);
#[derive(Debug)]
pub(crate) struct PgTsvectorString(pub(crate) String);
#[derive(Debug)]
pub(crate) struct PgTstzRangeString(pub(crate) String);
#[derive(Debug)]
pub(crate) struct PgBinaryDisplayString(pub(crate) String);
/// A composite / `record` value as psql's `(a,b)` text, or an array of them as
/// one such string per element (NULL elements stay NULL).
#[derive(Debug)]
pub(crate) struct PgCompositeValue(pub(crate) Value);
/// date / time / timestamp / timestamptz decoded by hand: chrono cannot hold
/// `infinity` or `24:00:00`, and PostgreSQL writes years <= 0 as `YYYY BC`, so
/// those become strings in psql's spelling and everything else stays a typed value.
#[derive(Debug)]
pub(crate) struct PgTemporal(pub(crate) Value);
/// json / jsonb read as text, so a number an `f64` cannot hold reaches the grid, and is written
/// back, with every digit it has in the database.
#[derive(Debug)]
pub(crate) struct PgJsonValue(pub(crate) Value);

impl<'a> FromSql<'a> for PgJsonValue {
    fn from_sql(
        ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let text = match (ty.name(), raw.split_first()) {
            ("jsonb", Some((1, rest))) => rest,
            ("jsonb", _) => return Err("unsupported jsonb version".into()),
            _ => raw,
        };
        Value::from_json_text(std::str::from_utf8(text)?)
            .map(Self)
            .ok_or_else(|| "invalid JSON".into())
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        matches!(ty.name(), "json" | "jsonb")
    }
}

/// Any array type: NULL elements become `Value::Null` and multi-dimensional
/// arrays become nested `Value::Array`s.
#[derive(Debug)]
pub(crate) struct PgArrayValue(pub(crate) Value);

/// Encode a decimal string into PostgreSQL's binary NUMERIC wire format.
///
/// This is the inverse of [`PgNumericString::parse`]. It exists because
/// `Value::Decimal` carries its digits as text to preserve precision, and no
/// `ToSql` impl accepts a string for a `numeric` column — without this, decimal
/// parameters fail on the bound query path.
///
/// The format is: `ndigits`, `weight`, `sign`, `dscale`, then `ndigits`
/// base-10000 groups, all big-endian i16.
pub(crate) fn encode_pg_numeric(
    text: &str,
    out: &mut BytesMut,
) -> std::result::Result<(), Box<dyn std::error::Error + Sync + Send>> {
    let trimmed = text.trim();
    let special_sign = match trimmed.to_ascii_lowercase().as_str() {
        "nan" => Some(0xC000u16),
        "infinity" | "+infinity" | "inf" | "+inf" => Some(0xD000),
        "-infinity" | "-inf" => Some(0xF000),
        _ => None,
    };
    if let Some(sign) = special_sign {
        out.extend_from_slice(&0i16.to_be_bytes());
        out.extend_from_slice(&0i16.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&0i16.to_be_bytes());
        return Ok(());
    }

    let (negative, unsigned) = match trimmed.as_bytes().first() {
        Some(b'-') => (true, &trimmed[1..]),
        Some(b'+') => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };

    let invalid = || format!("invalid NUMERIC literal: {}", text);
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(index) => {
            let exponent = unsigned[index + 1..]
                .parse::<i64>()
                .map_err(|_| invalid())?;
            (&unsigned[..index], exponent)
        }
        None => (unsigned, 0),
    };

    let (integer_text, fraction_text) = match mantissa.find('.') {
        Some(index) => (&mantissa[..index], &mantissa[index + 1..]),
        None => (mantissa, ""),
    };

    if (integer_text.is_empty() && fraction_text.is_empty())
        || !integer_text.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction_text.bytes().all(|byte| byte.is_ascii_digit())
        || exponent.abs() > 200_000
    {
        return Err(invalid().into());
    }

    // Apply the exponent by moving the decimal point; like numeric_in, the
    // scale becomes max(0, fraction digits - exponent).
    let digits = format!("{integer_text}{fraction_text}");
    let point = integer_text.len() as i64 + exponent;
    let (integer_text, fraction_text) = if point <= 0 {
        (
            String::new(),
            format!("{}{digits}", "0".repeat(point.unsigned_abs() as usize)),
        )
    } else if point as usize >= digits.len() {
        (
            format!("{digits}{}", "0".repeat(point as usize - digits.len())),
            String::new(),
        )
    } else {
        let (integer, fraction) = digits.split_at(point as usize);
        (integer.to_string(), fraction.to_string())
    };

    let dscale = fraction_text.len();

    // Group into base-10000 digits: the integer part aligns from the right, the
    // fraction from the left, so both pad to a multiple of four.
    let mut integer_padded = "0".repeat((4 - integer_text.len() % 4) % 4);
    integer_padded.push_str(&integer_text);

    let mut fraction_padded = fraction_text.clone();
    fraction_padded.push_str(&"0".repeat((4 - fraction_text.len() % 4) % 4));

    let mut groups: Vec<u16> = Vec::new();
    for chunk in integer_padded.as_bytes().chunks(4) {
        groups.push(std::str::from_utf8(chunk)?.parse::<u16>()?);
    }
    let mut weight = groups.len() as i32 - 1;
    for chunk in fraction_padded.as_bytes().chunks(4) {
        groups.push(std::str::from_utf8(chunk)?.parse::<u16>()?);
    }

    // Leading zero groups shift the weight; trailing ones are simply dropped.
    let leading_zeros = groups.iter().take_while(|group| **group == 0).count();
    if leading_zeros == groups.len() {
        groups.clear();
        weight = 0;
    } else {
        groups.drain(..leading_zeros);
        weight -= leading_zeros as i32;
        while groups.last() == Some(&0) {
            groups.pop();
        }
    }

    let ndigits = i16::try_from(groups.len())
        .map_err(|_| format!("NUMERIC value has too many digits: {}", text))?;
    let weight =
        i16::try_from(weight).map_err(|_| format!("NUMERIC value is out of range: {}", text))?;
    let dscale = i16::try_from(dscale)
        .map_err(|_| format!("NUMERIC value has too many decimal places: {}", text))?;

    out.extend_from_slice(&ndigits.to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    // The server normalises zero to positive, so never send a negative zero.
    let negative = negative && !groups.is_empty();
    out.extend_from_slice(&(if negative { 0x4000u16 } else { 0x0000u16 }).to_be_bytes());
    out.extend_from_slice(&dscale.to_be_bytes());
    for group in groups {
        out.extend_from_slice(&group.to_be_bytes());
    }

    Ok(())
}

impl PgNumericString {
    /// Render the binary NUMERIC the way the server's text output does: exactly
    /// `dscale` fraction digits, a leading `0` for |x| < 1, and `NaN` /
    /// `Infinity` / `-Infinity` for the special sign words.
    pub(crate) fn parse(
        raw: &[u8],
    ) -> std::result::Result<String, Box<dyn std::error::Error + Sync + Send>> {
        if raw.len() < 8 {
            return Err("invalid NUMERIC payload: too short".into());
        }

        let ndigits = i16::from_be_bytes([raw[0], raw[1]]).max(0) as usize;
        let weight = i16::from_be_bytes([raw[2], raw[3]]) as i64;
        let sign = u16::from_be_bytes([raw[4], raw[5]]);
        let dscale = i16::from_be_bytes([raw[6], raw[7]]).max(0) as usize;
        let expected_len = 8 + ndigits * 2;

        if raw.len() < expected_len {
            return Err("invalid NUMERIC payload: truncated digits".into());
        }

        match sign {
            0xC000 => return Ok("NaN".to_string()),
            0xD000 => return Ok("Infinity".to_string()),
            0xF000 => return Ok("-Infinity".to_string()),
            0x0000 | 0x4000 => {}
            _ => return Err("invalid NUMERIC payload: unknown sign".into()),
        }

        let mut digits = Vec::with_capacity(ndigits);
        for index in 0..ndigits {
            let offset = 8 + index * 2;
            let group = u16::from_be_bytes([raw[offset], raw[offset + 1]]);
            if group > 9999 {
                return Err("invalid NUMERIC payload: group out of range".into());
            }
            digits.push(group);
        }

        // Groups outside the stored range are implicit zeros.
        let group_at = |index: i64| -> u16 {
            usize::try_from(index)
                .ok()
                .and_then(|index| digits.get(index))
                .copied()
                .unwrap_or(0)
        };

        let mut output = String::new();
        if sign == 0x4000 {
            output.push('-');
        }

        if weight < 0 {
            output.push('0');
        } else {
            for group_index in 0..=weight {
                let group = group_at(group_index);
                if group_index == 0 {
                    output.push_str(&group.to_string());
                } else {
                    output.push_str(&format!("{group:04}"));
                }
            }
        }

        if dscale > 0 {
            output.push('.');
            let mut fraction = String::with_capacity(dscale + 4);
            for group_number in 0..dscale.div_ceil(4) as i64 {
                fraction.push_str(&format!("{:04}", group_at(group_number + weight + 1)));
            }
            fraction.truncate(dscale);
            output.push_str(&fraction);
        }

        Ok(output)
    }
}

impl<'a> FromSql<'a> for PgNumericString {
    fn from_sql(
        _: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(Self::parse(raw)?))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        *ty == tokio_postgres::types::Type::NUMERIC
    }
}

impl<'a> FromSql<'a> for PgFallbackString {
    fn from_sql(
        _: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let text = String::from_utf8(raw.to_vec())?;
        Ok(Self(text))
    }

    fn accepts(_: &tokio_postgres::types::Type) -> bool {
        true
    }
}

impl<'a> FromSql<'a> for PgFallbackBytes {
    fn from_sql(
        _: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(_: &tokio_postgres::types::Type) -> bool {
        true
    }
}

impl<'a> FromSql<'a> for PgInetString {
    fn from_sql(
        ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(format_postgres_network_value(ty.name(), raw)?))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        matches!(ty.name(), "inet" | "cidr")
    }
}

impl<'a> FromSql<'a> for PgTsvectorString {
    fn from_sql(
        _: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(format_postgres_tsvector_value(raw)?))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        ty.name() == "tsvector"
    }
}

impl<'a> FromSql<'a> for PgTstzRangeString {
    fn from_sql(
        _: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(format_postgres_tstzrange_value(raw)?))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        ty.name() == "tstzrange"
    }
}

impl<'a> FromSql<'a> for PgBinaryDisplayString {
    fn from_sql(
        ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(format_postgres_binary_display_value(ty.name(), raw)?))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        matches!(
            ty.name(),
            "hstore"
                | "macaddr"
                | "macaddr8"
                | "point"
                | "line"
                | "lseg"
                | "box"
                | "path"
                | "polygon"
                | "circle"
                | "money"
                | "interval"
                | "timetz"
                | "bit"
                | "varbit"
                | "oid"
                | "xid"
                | "cid"
                | "regclass"
                | "regtype"
                | "regproc"
                | "regprocedure"
                | "regoper"
                | "regoperator"
                | "regnamespace"
                | "regrole"
                | "regconfig"
                | "regdictionary"
                | "regcollation"
                | "xid8"
                | "jsonpath"
                | "ltree"
                | "lquery"
                | "ltxtquery"
                | "pg_lsn"
                | "int4range"
                | "int8range"
                | "numrange"
                | "tsrange"
                | "tstzrange"
                | "daterange"
                | "int4multirange"
                | "int8multirange"
                | "nummultirange"
                | "tsmultirange"
                | "tstzmultirange"
                | "datemultirange"
                | "tsquery"
                | "txid_snapshot"
                | "pg_snapshot"
                | "vector"
                | "halfvec"
                | "sparsevec"
        )
    }
}

const MICROS_PER_DAY: i64 = 86_400_000_000;

fn pg_epoch() -> chrono::NaiveDateTime {
    chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .expect("2000-01-01 is a valid date")
}

impl<'a> FromSql<'a> for PgTemporal {
    fn from_sql(
        ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        use chrono::Datelike;
        use tokio_postgres::types::Type;

        let infinity = |positive: bool| {
            Value::String(if positive { "infinity" } else { "-infinity" }.to_string())
        };

        if *ty == Type::DATE {
            let days = i32::from_be_bytes(raw.try_into()?);
            let value = match days {
                i32::MAX => infinity(true),
                i32::MIN => infinity(false),
                _ => {
                    let date = pg_epoch()
                        .date()
                        .checked_add_signed(chrono::Duration::days(days as i64))
                        .ok_or("date out of range")?;
                    if date.year() <= 0 {
                        Value::String(format!(
                            "{:04}{} BC",
                            1 - date.year(),
                            date.format("-%m-%d")
                        ))
                    } else {
                        Value::Date(date)
                    }
                }
            };
            return Ok(Self(value));
        }

        let micros = i64::from_be_bytes(raw.try_into()?);
        if *ty == Type::TIME {
            // `time` allows 24:00:00, which chrono's NaiveTime would wrap to 00:00:00.
            if micros == MICROS_PER_DAY {
                return Ok(Self(Value::String("24:00:00".to_string())));
            }
            let seconds = u32::try_from(micros / 1_000_000).map_err(|_| "time out of range")?;
            let nanos =
                u32::try_from(micros % 1_000_000 * 1_000).map_err(|_| "time out of range")?;
            let time = chrono::NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos)
                .ok_or("time out of range")?;
            return Ok(Self(Value::Time(time)));
        }
        let value = match micros {
            i64::MAX => infinity(true),
            i64::MIN => infinity(false),
            _ => {
                let timestamp = pg_epoch()
                    .checked_add_signed(chrono::Duration::microseconds(micros))
                    .ok_or("timestamp out of range")?;
                let timezone = *ty == Type::TIMESTAMPTZ;
                if timestamp.year() <= 0 {
                    Value::String(format!(
                        "{:04}{}{} BC",
                        1 - timestamp.year(),
                        timestamp.format("-%m-%d %H:%M:%S%.f"),
                        if timezone { "+00" } else { "" }
                    ))
                } else if timezone {
                    Value::DateTimeUtc(chrono::DateTime::from_naive_utc_and_offset(
                        timestamp,
                        chrono::Utc,
                    ))
                } else {
                    Value::DateTime(timestamp)
                }
            }
        };
        Ok(Self(value))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        use tokio_postgres::types::Type;
        matches!(
            *ty,
            Type::DATE | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ
        )
    }
}

/// Inverse of the strings [`PgTemporal`] produces for values chrono cannot
/// hold, so a cell showing `infinity` or `0044-03-15 BC` can be written back.
fn parse_special_temporal(
    text: &str,
    target_type: &tokio_postgres::types::Type,
) -> Option<PgValue> {
    use chrono::Datelike;

    let is_date = *target_type == tokio_postgres::types::Type::DATE;
    let text = text.trim();
    let infinity = |positive: bool| {
        if is_date {
            PgValue::DateRaw(if positive { i32::MAX } else { i32::MIN })
        } else {
            PgValue::TimestampRaw(if positive { i64::MAX } else { i64::MIN })
        }
    };
    match text.to_ascii_lowercase().as_str() {
        "infinity" | "+infinity" => return Some(infinity(true)),
        "-infinity" => return Some(infinity(false)),
        _ => {}
    }

    let text = text
        .strip_suffix(" BC")
        .or_else(|| text.strip_suffix(" bc"))?;
    let text = text.strip_suffix("+00").unwrap_or(text);
    let parsed = if is_date {
        chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
            .ok()?
            .and_hms_opt(0, 0, 0)?
    } else {
        chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").ok()?
    };
    // BC year N is astronomical year 1 - N.
    let shifted = parsed.with_year(1 - parsed.year())?;
    let since_epoch = shifted - pg_epoch();
    if is_date {
        i32::try_from(since_epoch.num_days())
            .ok()
            .map(PgValue::DateRaw)
    } else {
        since_epoch.num_microseconds().map(PgValue::TimestampRaw)
    }
}

/// Reads the spellings `Value::parse_from_string` knows, plus a bare date for a timestamp.
/// Empty text and the word `null` are not values here: that parser would turn them into NULL.
fn parse_temporal(text: &str, target_type: &tokio_postgres::types::Type) -> Option<PgValue> {
    use tokio_postgres::types::Type;

    let text = text.trim();
    if text.is_empty() || text.eq_ignore_ascii_case("null") {
        return None;
    }
    let (type_name, midnight_from_date) = match *target_type {
        Type::DATE => ("date", false),
        Type::TIME => ("time", false),
        Type::TIMESTAMP => ("timestamp", true),
        _ => ("timestamptz", true),
    };
    let mut parsed = Value::parse_from_string(text, type_name);
    if midnight_from_date && matches!(parsed, Value::String(_)) {
        parsed = Value::parse_from_string(text, "date");
    }
    match (target_type, parsed) {
        (&Type::DATE, Value::Date(date)) => Some(PgValue::Date(date)),
        (&Type::TIME, Value::Time(time)) => Some(PgValue::Time(time)),
        (&Type::TIMESTAMP, Value::DateTime(timestamp)) => Some(PgValue::DateTime(timestamp)),
        (&Type::TIMESTAMP, Value::Date(date)) => {
            Some(PgValue::DateTime(date.and_time(chrono::NaiveTime::MIN)))
        }
        (&Type::TIMESTAMPTZ, Value::DateTimeUtc(timestamp)) => Some(PgValue::DateTimeUtc(timestamp)),
        (&Type::TIMESTAMPTZ, Value::Date(date)) => Some(PgValue::DateTimeUtc(
            date.and_time(chrono::NaiveTime::MIN).and_utc(),
        )),
        _ => None,
    }
}

fn take_bytes<'a>(
    cursor: &mut &'a [u8],
    len: usize,
) -> std::result::Result<&'a [u8], Box<dyn std::error::Error + Sync + Send>> {
    if cursor.len() < len {
        return Err("invalid array payload: truncated".into());
    }
    let (head, tail) = cursor.split_at(len);
    *cursor = tail;
    Ok(head)
}

fn take_i32(
    cursor: &mut &[u8],
) -> std::result::Result<i32, Box<dyn std::error::Error + Sync + Send>> {
    Ok(i32::from_be_bytes(take_bytes(cursor, 4)?.try_into()?))
}

fn decode_array_element(
    ty: &tokio_postgres::types::Type,
    raw: &[u8],
) -> std::result::Result<Value, Box<dyn std::error::Error + Sync + Send>> {
    // Array elements carry the domain's OID, but their bytes are the base type's.
    if let postgres_types::Kind::Domain(base) = ty.kind() {
        return decode_array_element(base, raw);
    }
    Ok(match ty.name() {
        "bool" => Value::Bool(bool::from_sql(ty, raw)?),
        "int2" => Value::Int16(i16::from_sql(ty, raw)?),
        "int4" => Value::Int32(i32::from_sql(ty, raw)?),
        "int8" => Value::Int64(i64::from_sql(ty, raw)?),
        "float4" => Value::Float32(f32::from_sql(ty, raw)?),
        "float8" => Value::Float64(f64::from_sql(ty, raw)?),
        "char" => Value::String(char::from(i8::from_sql(ty, raw)? as u8).to_string()),
        "text" | "varchar" | "bpchar" | "name" => Value::String(String::from_sql(ty, raw)?),
        "numeric" => Value::Decimal(PgNumericString::parse(raw)?),
        "uuid" => Value::Uuid(uuid::Uuid::from_sql(ty, raw)?),
        "bytea" => Value::Bytes(Vec::<u8>::from_sql(ty, raw)?),
        "json" | "jsonb" => PgJsonValue::from_sql(ty, raw)?.0,
        "date" | "time" | "timestamp" | "timestamptz" => PgTemporal::from_sql(ty, raw)?.0,
        "inet" | "cidr" => Value::String(format_postgres_network_value(ty.name(), raw)?),
        "tsvector" => Value::String(format_postgres_tsvector_value(raw)?),
        // Everything else is either a type with a binary display form (money,
        // ranges, ...), or text-shaped (enums, domains); raw bytes as a last resort.
        name => match format_postgres_binary_display_value(name, raw) {
            Ok(text) => Value::String(text),
            Err(_) => match std::str::from_utf8(raw) {
                Ok(text) => Value::String(text.to_string()),
                Err(_) => Value::Bytes(raw.to_vec()),
            },
        },
    })
}

fn nest_array(elements: &mut std::vec::IntoIter<Value>, dimensions: &[usize]) -> Value {
    match dimensions {
        [length] => Value::Array(elements.take(*length).collect()),
        [length, rest @ ..] => {
            Value::Array((0..*length).map(|_| nest_array(elements, rest)).collect())
        }
        [] => Value::Array(Vec::new()),
    }
}

impl<'a> FromSql<'a> for PgArrayValue {
    fn from_sql(
        ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let postgres_types::Kind::Array(element_type) = ty.kind() else {
            return Err("not an array type".into());
        };

        let mut cursor = raw;
        let dimension_count = take_i32(&mut cursor)?;
        let _has_null = take_i32(&mut cursor)?;
        let _element_oid = take_i32(&mut cursor)?;
        if dimension_count < 0 {
            return Err("invalid array payload: negative dimension count".into());
        }

        // Lower bounds only matter for psql's `[0:1]={...}` prefix; ignored.
        let mut dimensions = Vec::new();
        for _ in 0..dimension_count {
            let length = take_i32(&mut cursor)?;
            let _lower_bound = take_i32(&mut cursor)?;
            let length = usize::try_from(length)
                .map_err(|_| "invalid array payload: negative dimension length")?;
            dimensions.push(length);
        }

        let element_count = dimensions
            .iter()
            .try_fold(1usize, |count, length| count.checked_mul(*length))
            .ok_or("invalid array payload: dimension overflow")?;
        // Every element carries at least a 4-byte length word.
        if !dimensions.is_empty() && element_count > cursor.len() / 4 {
            return Err("invalid array payload: truncated".into());
        }

        let mut elements = Vec::with_capacity(if dimensions.is_empty() {
            0
        } else {
            element_count
        });
        if !dimensions.is_empty() {
            for _ in 0..element_count {
                let length = take_i32(&mut cursor)?;
                elements.push(match usize::try_from(length) {
                    Ok(length) => {
                        decode_array_element(element_type, take_bytes(&mut cursor, length)?)?
                    }
                    Err(_) => Value::Null,
                });
            }
        }

        Ok(Self(nest_array(&mut elements.into_iter(), &dimensions)))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        matches!(ty.kind(), postgres_types::Kind::Array(_))
    }
}

impl<'a> FromSql<'a> for PgCompositeValue {
    fn from_sql(
        ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if let Some(element_type) = composite_array_element_type(ty) {
            // Multi-dimensional arrays of composites are flattened in storage order.
            let (_, elements) = parse_postgres_array_elements(&element_type, raw)?;
            return Ok(Self(Value::Array(
                elements
                    .into_iter()
                    .map(|element| element.map(Value::String).unwrap_or(Value::Null))
                    .collect(),
            )));
        }
        Ok(Self(Value::String(format_postgres_value_text(ty, raw)?)))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        is_postgres_composite_type(ty) || is_postgres_composite_array_type(ty)
    }
}

impl PgValue {
    /// Convert a zqlz_core::Value into a PgValue for a parameter whose type the
    /// prepared statement reports. Numbers are fitted to the target width in
    /// `to_sql`; strings are parsed here into the temporal / JSON types.
    pub(crate) fn from_value_for_type(
        value: &Value,
        target_type: &tokio_postgres::types::Type,
    ) -> Self {
        match value {
            Value::String(v) => Self::coerce_string(v, base_type(target_type)),
            _ => Self::from_value(value),
        }
    }

    /// `from_value_for_type` for a statement parameter, which may also travel as text.
    pub(crate) fn for_parameter(value: &Value, target_type: &tokio_postgres::types::Type) -> Self {
        match Self::from_value_for_type(value, target_type) {
            PgValue::String(text) | PgValue::Decimal(text)
                if only_server_parses(base_type(target_type)) =>
            {
                PgValue::ServerText(text)
            }
            // A named zone ("... Europe/Berlin") is read only by the server. Year first cannot be
            // swapped by DateStyle; for timestamp and date the server would drop the zone or time.
            PgValue::String(text)
                if *base_type(target_type) == tokio_postgres::types::Type::TIMESTAMPTZ
                    && iso_date_first(&text)
                    && ends_in_zone_name(&text) =>
            {
                PgValue::ServerText(text)
            }
            parsed => parsed,
        }
    }

    /// Coerce string literals into strongly typed PostgreSQL parameter values
    /// when the prepared statement provides a concrete target type.
    fn coerce_string(value: &str, target_type: &tokio_postgres::types::Type) -> Self {
        use tokio_postgres::types::Type;

        if matches!(
            *target_type,
            Type::DATE | Type::TIMESTAMP | Type::TIMESTAMPTZ
        ) && let Some(raw) = parse_special_temporal(value, target_type)
        {
            return raw;
        }

        match *target_type {
            Type::JSON | Type::JSONB => serde_json::from_str::<serde_json::Value>(value)
                .map(PgValue::Json)
                .unwrap_or_else(|_| PgValue::String(value.to_string())),
            Type::TIME if value.trim() == "24:00:00" => PgValue::TimestampRaw(MICROS_PER_DAY),
            Type::DATE | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ => {
                parse_temporal(value, target_type)
                    .unwrap_or_else(|| PgValue::String(value.to_string()))
            }
            _ => PgValue::String(value.to_string()),
        }
    }

    /// Fallback used when we don't know the target column type (e.g. raw queries).
    pub(crate) fn from_value(value: &Value) -> Self {
        match value {
            Value::Null => PgValue::Null,
            Value::Bool(v) => PgValue::Bool(*v),
            Value::Int8(v) => PgValue::Int16(*v as i16),
            Value::Int16(v) => PgValue::Int16(*v),
            Value::Int32(v) => PgValue::Int32(*v),
            Value::Int64(v) => PgValue::Int64(*v),
            Value::Float32(v) => PgValue::Float32(*v),
            Value::Float64(v) => PgValue::Float64(*v),
            Value::Decimal(v) => PgValue::Decimal(v.clone()),
            Value::String(v) => PgValue::String(v.clone()),
            Value::Bytes(v) => PgValue::Bytes(v.clone()),
            Value::Uuid(v) => PgValue::Uuid(*v),
            Value::Json(v) => PgValue::Json(v.clone()),
            Value::DateTimeUtc(v) => PgValue::DateTimeUtc(*v),
            Value::Date(v) => PgValue::Date(*v),
            Value::Time(v) => PgValue::Time(*v),
            Value::DateTime(v) => PgValue::DateTime(*v),
            Value::Array(items) => PgValue::Array(items.iter().map(PgValue::from_value).collect()),
        }
    }
}

type ToSqlResult =
    std::result::Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>>;

/// A domain is sent in its base type's binary format.
fn base_type(ty: &tokio_postgres::types::Type) -> &tokio_postgres::types::Type {
    match ty.kind() {
        postgres_types::Kind::Domain(base) => base_type(base),
        _ => ty,
    }
}

/// `boolin`: case-insensitive prefixes of true/false/yes/no, on/off, 1/0.
fn parse_pg_bool(text: &str) -> Option<bool> {
    let lower = text.trim().to_ascii_lowercase();
    let lower = lower.as_str();
    if lower.is_empty() {
        return None;
    }
    if "true".starts_with(lower) || "yes".starts_with(lower) || matches!(lower, "on" | "1") {
        Some(true)
    } else if "false".starts_with(lower)
        || "no".starts_with(lower)
        || matches!(lower, "of" | "off" | "0")
    {
        Some(false)
    } else {
        None
    }
}

fn text_param_type(ty: &tokio_postgres::types::Type) -> bool {
    <&str as ToSql>::accepts(ty) || matches!(ty.kind(), postgres_types::Kind::Enum(_))
}

/// Types whose text form is their binary form too.
fn raw_text_type(ty: &tokio_postgres::types::Type) -> bool {
    use tokio_postgres::types::Type;
    text_param_type(ty) || matches!(*ty, Type::JSON | Type::XML | Type::CHAR)
}

fn iso_date_first(text: &str) -> bool {
    matches!(text.trim_start().as_bytes(), [a, b, c, d, b'-', e, f, b'-', g, h, ..]
        if [a, b, c, d, e, f, g, h].into_iter().all(u8::is_ascii_digit))
}

/// Anything else the client could not read must fail: sent to the server it would be read in the
/// session's time zone, while the client reads the same wall clock as UTC.
fn ends_in_zone_name(text: &str) -> bool {
    let mut parts = text.split_whitespace();
    parts.next();
    parts.next_back().is_some_and(|zone| {
        zone.starts_with(|first: char| first.is_ascii_alphabetic())
            && !zone.eq_ignore_ascii_case("am")
            && !zone.eq_ignore_ascii_case("pm")
    })
}

/// Types such as `interval`, `inet` and ranges, which have no encoder here. Dates are not among
/// them: the server would read `03/04/2026` by its own DateStyle and could swap day and month.
fn only_server_parses(ty: &tokio_postgres::types::Type) -> bool {
    use tokio_postgres::types::Type;
    !raw_text_type(ty)
        && !matches!(
            *ty,
            Type::BOOL
                | Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::FLOAT4
                | Type::FLOAT8
                | Type::NUMERIC
                | Type::UUID
                | Type::BIT
                | Type::VARBIT
                | Type::DATE
                | Type::TIMESTAMP
                | Type::TIMESTAMPTZ
        )
        && !matches!(
            ty.kind(),
            postgres_types::Kind::Composite(_) | postgres_types::Kind::Array(_)
        )
}

/// Parameters go over the wire in binary, so a number must be re-encoded for
/// the target type instead of writing its own bytes. `None` means the type is
/// not one we convert to; the value's native encoding is used then.
fn integer_to_sql(
    value: i64,
    ty: &tokio_postgres::types::Type,
    out: &mut BytesMut,
) -> Option<ToSqlResult> {
    use tokio_postgres::types::Type;
    let out_of_range = || -> Box<dyn std::error::Error + Sync + Send> {
        format!("{} is out of range for type {}", value, ty.name()).into()
    };
    Some(match *ty {
        Type::INT2 => i16::try_from(value)
            .map_err(|_| out_of_range())
            .and_then(|v| v.to_sql(ty, out)),
        Type::INT4 => i32::try_from(value)
            .map_err(|_| out_of_range())
            .and_then(|v| v.to_sql(ty, out)),
        Type::INT8 => value.to_sql(ty, out),
        Type::FLOAT4 => (value as f32).to_sql(ty, out),
        Type::FLOAT8 => (value as f64).to_sql(ty, out),
        Type::NUMERIC => {
            encode_pg_numeric(&value.to_string(), out).map(|()| postgres_types::IsNull::No)
        }
        _ if text_param_type(ty) => value.to_string().as_str().to_sql(ty, out),
        _ => return None,
    })
}

fn float_to_sql(
    value: f64,
    text: String,
    ty: &tokio_postgres::types::Type,
    out: &mut BytesMut,
) -> Option<ToSqlResult> {
    use tokio_postgres::types::Type;
    Some(match *ty {
        Type::FLOAT4 => (value as f32).to_sql(ty, out),
        Type::FLOAT8 => value.to_sql(ty, out),
        Type::NUMERIC => encode_pg_numeric(&text, out).map(|()| postgres_types::IsNull::No),
        _ if text_param_type(ty) => text.as_str().to_sql(ty, out),
        _ => return None,
    })
}

/// Text sent to a number, bool or uuid parameter is parsed first: its raw
/// UTF-8 bytes would be read as that type's binary form and store garbage.
fn text_to_sql(value: &str, ty: &tokio_postgres::types::Type, out: &mut BytesMut) -> ToSqlResult {
    use tokio_postgres::types::Type;
    let invalid = || -> Box<dyn std::error::Error + Sync + Send> {
        format!("invalid input syntax for type {}: \"{}\"", ty.name(), value).into()
    };
    let trimmed = value.trim();
    match *ty {
        Type::BOOL => parse_pg_bool(trimmed).ok_or_else(invalid)?.to_sql(ty, out),
        Type::INT2 => trimmed
            .parse::<i16>()
            .map_err(|_| invalid())?
            .to_sql(ty, out),
        Type::INT4 => trimmed
            .parse::<i32>()
            .map_err(|_| invalid())?
            .to_sql(ty, out),
        Type::INT8 => trimmed
            .parse::<i64>()
            .map_err(|_| invalid())?
            .to_sql(ty, out),
        Type::FLOAT4 => trimmed
            .parse::<f32>()
            .map_err(|_| invalid())?
            .to_sql(ty, out),
        Type::FLOAT8 => trimmed
            .parse::<f64>()
            .map_err(|_| invalid())?
            .to_sql(ty, out),
        Type::NUMERIC => {
            encode_pg_numeric(value, out)?;
            Ok(postgres_types::IsNull::No)
        }
        Type::UUID => uuid::Uuid::parse_str(trimmed)
            .map_err(|_| invalid())?
            .to_sql(ty, out),
        // Binary COPY only; a parameter goes to the server as text. `\x…` is hexadecimal there, and
        // the older escape form is left to it.
        Type::BYTEA => {
            let bytes = match value.strip_prefix("\\x") {
                Some(digits) => hex_bytes(digits).ok_or_else(invalid)?,
                None if value.contains('\\') => return Err(invalid()),
                None => value.as_bytes().to_vec(),
            };
            out.extend_from_slice(&bytes);
            Ok(postgres_types::IsNull::No)
        }
        Type::BIT | Type::VARBIT => {
            let bits = bit_string_bits(trimmed).ok_or_else(invalid)?;
            out.extend_from_slice(&i32::try_from(bits.len())?.to_be_bytes());
            for chunk in bits.chunks(8) {
                let byte = chunk.iter().enumerate().fold(0u8, |byte, (index, bit)| {
                    byte | (u8::from(*bit) << (7 - index))
                });
                out.extend_from_slice(&[byte]);
            }
            Ok(postgres_types::IsNull::No)
        }
        _ => match ty.kind() {
            postgres_types::Kind::Composite(fields) => {
                composite_text_to_sql(value, ty, fields, out)
            }
            postgres_types::Kind::Array(element_type) => {
                let items = parse_array_text(value).ok_or_else(invalid)?;
                let element_type = base_type(element_type);
                PgValue::Array(
                    items
                        .into_iter()
                        .map(|item| match item {
                            Some(text) => PgValue::coerce_string(&text, element_type),
                            None => PgValue::Null,
                        })
                        .collect(),
                )
                .to_sql(ty, out)
            }
            _ if raw_text_type(ty) => value.to_sql(ty, out),
            // The server would read raw text as a binary value: `20260102` is a timestamp in the
            // year 116600.
            _ => Err(format!("\"{value}\" is not a valid {}", ty.name()).into()),
        },
    }
}

fn hex_bytes(digits: &str) -> Option<Vec<u8>> {
    let (pairs, rest) = digits.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    let nibble = |digit: u8| char::from(digit).to_digit(16);
    pairs
        .iter()
        .map(|[high, low]| u8::try_from(nibble(*high)? * 16 + nibble(*low)?).ok())
        .collect()
}

/// The bits of a bit string in PostgreSQL's input forms: `0101`, `B0101` or hex `X1F`.
fn bit_string_bits(text: &str) -> Option<Vec<bool>> {
    let (bits_per_digit, digits) = match text.as_bytes().first() {
        Some(b'x' | b'X') => (4, &text[1..]),
        Some(b'b' | b'B') => (1, &text[1..]),
        _ => (1, text),
    };
    let mut bits = Vec::with_capacity(digits.len() * bits_per_digit);
    for digit in digits.chars() {
        let value = digit.to_digit(1 << bits_per_digit)?;
        bits.extend(
            (0..bits_per_digit)
                .rev()
                .map(|shift| value >> shift & 1 == 1),
        );
    }
    Some(bits)
}

/// Elements of a one-dimensional array given as JSON (`["a","b"]`) or in Postgres' own
/// text form (`{a,"b c",NULL}`); `None` elements are NULL.
fn parse_array_text(text: &str) -> Option<Vec<Option<String>>> {
    let text = text.trim();
    if text.starts_with('[') {
        let items: Vec<serde_json::Value> = serde_json::from_str(text).ok()?;
        return Some(
            items
                .into_iter()
                .map(|item| match item {
                    serde_json::Value::Null => None,
                    serde_json::Value::String(text) => Some(text),
                    other => Some(other.to_string()),
                })
                .collect(),
        );
    }
    let inner = text.strip_prefix('{')?.strip_suffix('}')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut items = Vec::new();
    let mut current = String::new();
    let mut was_quoted = false;
    let mut in_quotes = false;
    let mut characters = inner.chars();
    let finish = |current: &mut String, was_quoted: bool| {
        let item = std::mem::take(current);
        if !was_quoted && item.trim().eq_ignore_ascii_case("null") {
            None
        } else if was_quoted {
            Some(item)
        } else {
            Some(item.trim().to_string())
        }
    };
    while let Some(character) = characters.next() {
        match character {
            '"' => {
                in_quotes = !in_quotes;
                was_quoted = true;
            }
            '\\' => current.push(characters.next()?),
            ',' if !in_quotes => {
                items.push(finish(&mut current, was_quoted));
                was_quoted = false;
            }
            other => current.push(other),
        }
    }
    if in_quotes {
        return None;
    }
    items.push(finish(&mut current, was_quoted));
    Some(items)
}

/// Splits a composite's text form, `("Main St 1",Springfield,)`, into its fields; an
/// unquoted empty field is NULL. `None` when the text is not a parenthesised record.
fn parse_record_text(text: &str) -> Option<Vec<Option<String>>> {
    let inner = text.trim().strip_prefix('(')?.strip_suffix(')')?;
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut was_quoted = false;
    let mut in_quotes = false;
    let mut characters = inner.chars().peekable();
    while let Some(character) = characters.next() {
        match character {
            '"' if in_quotes => {
                if characters.peek() == Some(&'"') {
                    current.push('"');
                    characters.next();
                } else {
                    in_quotes = false;
                }
            }
            '"' => {
                in_quotes = true;
                was_quoted = true;
            }
            '\\' => current.push(characters.next()?),
            ',' if !in_quotes => {
                fields.push(
                    (!current.is_empty() || was_quoted).then(|| std::mem::take(&mut current)),
                );
                current.clear();
                was_quoted = false;
            }
            other => current.push(other),
        }
    }
    if in_quotes {
        return None;
    }
    fields.push((!current.is_empty() || was_quoted).then_some(current));
    Some(fields)
}

/// A composite parameter is sent in binary record form, so its text form is parsed and
/// each field is encoded for its own type; raw text would be read as a column count.
fn composite_text_to_sql(
    value: &str,
    ty: &tokio_postgres::types::Type,
    fields: &[postgres_types::Field],
    out: &mut BytesMut,
) -> ToSqlResult {
    let parts =
        parse_record_text(value).ok_or_else(|| -> Box<dyn std::error::Error + Sync + Send> {
            format!(
                "malformed record literal for type {}: \"{}\"",
                ty.name(),
                value
            )
            .into()
        })?;
    if parts.len() != fields.len() {
        return Err(format!(
            "record literal has {} fields but type {} has {}",
            parts.len(),
            ty.name(),
            fields.len()
        )
        .into());
    }
    out.extend_from_slice(&(fields.len() as i32).to_be_bytes());
    for (field, part) in fields.iter().zip(parts) {
        out.extend_from_slice(&field.type_().oid().to_be_bytes());
        match part {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(text) => {
                let mut encoded = BytesMut::new();
                PgValue::coerce_string(&text, base_type(field.type_()))
                    .to_sql(field.type_(), &mut encoded)?;
                out.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
                out.extend_from_slice(&encoded);
            }
        }
    }
    Ok(postgres_types::IsNull::No)
}

impl ToSql for PgValue {
    fn to_sql(&self, ty: &tokio_postgres::types::Type, out: &mut BytesMut) -> ToSqlResult {
        let ty = base_type(ty);
        match self {
            PgValue::Null => Ok(postgres_types::IsNull::Yes),
            PgValue::Bool(v) => v.to_sql(ty, out),
            PgValue::Int16(v) => {
                integer_to_sql(*v as i64, ty, out).unwrap_or_else(|| v.to_sql(ty, out))
            }
            PgValue::Int32(v) => {
                integer_to_sql(*v as i64, ty, out).unwrap_or_else(|| v.to_sql(ty, out))
            }
            PgValue::Int64(v) => integer_to_sql(*v, ty, out).unwrap_or_else(|| v.to_sql(ty, out)),
            PgValue::Float32(v) => {
                float_to_sql(*v as f64, v.to_string(), ty, out).unwrap_or_else(|| v.to_sql(ty, out))
            }
            PgValue::Float64(v) => {
                float_to_sql(*v, v.to_string(), ty, out).unwrap_or_else(|| v.to_sql(ty, out))
            }
            PgValue::String(v) => text_to_sql(v, ty, out),
            PgValue::ServerText(v) => {
                out.extend_from_slice(v.as_bytes());
                Ok(postgres_types::IsNull::No)
            }
            PgValue::Bytes(v) => v.to_sql(ty, out),
            PgValue::Uuid(v) => v.to_sql(ty, out),
            PgValue::Json(v) => v.to_sql(ty, out),
            PgValue::DateTimeUtc(v) => v.to_sql(ty, out),
            PgValue::Date(v) => v.to_sql(ty, out),
            PgValue::Time(v) => v.to_sql(ty, out),
            PgValue::DateTime(v) => v.to_sql(ty, out),
            PgValue::DateRaw(v) => {
                out.extend_from_slice(&v.to_be_bytes());
                Ok(postgres_types::IsNull::No)
            }
            PgValue::TimestampRaw(v) => {
                out.extend_from_slice(&v.to_be_bytes());
                Ok(postgres_types::IsNull::No)
            }
            // NUMERIC gets the binary encoding, other numbers are parsed, and
            // text-like types receive the digits as a string.
            PgValue::Decimal(v) => text_to_sql(v, ty, out),
            // Encode against the array's element type so each member is written
            // with the right binary format rather than stringified.
            PgValue::Array(values) => match ty.kind() {
                postgres_types::Kind::Array(element_type) => {
                    values.as_slice().to_sql(ty, out).map_err(|error| {
                        format!("failed to encode array of {element_type} for {ty}: {error}").into()
                    })
                }
                _ => Err(format!("cannot send an array value to non-array type {}", ty).into()),
            },
        }
    }

    fn encode_format(&self, _: &tokio_postgres::types::Type) -> postgres_types::Format {
        match self {
            PgValue::ServerText(_) => postgres_types::Format::Text,
            _ => postgres_types::Format::Binary,
        }
    }

    fn accepts(_: &tokio_postgres::types::Type) -> bool {
        true
    }

    postgres_types::to_sql_checked!();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_postgres::types::Type;

    fn numeric_payload(weight: i16, sign: u16, dscale: i16, digits: &[u16]) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(&(digits.len() as i16).to_be_bytes());
        raw.extend_from_slice(&weight.to_be_bytes());
        raw.extend_from_slice(&sign.to_be_bytes());
        raw.extend_from_slice(&dscale.to_be_bytes());
        for digit in digits {
            raw.extend_from_slice(&digit.to_be_bytes());
        }
        raw
    }

    #[test]
    fn numeric_decodes_like_psql_text() {
        let cases: &[(Vec<u8>, &str)] = &[
            (numeric_payload(-1, 0x4000, 1, &[5000]), "-0.5"),
            (numeric_payload(-2, 0x0000, 7, &[10]), "0.0000001"),
            (numeric_payload(-1, 0x4000, 6, &[1]), "-0.000100"),
            (numeric_payload(0, 0x0000, 2, &[1, 5000]), "1.50"),
            (numeric_payload(0, 0x0000, 2, &[]), "0.00"),
            (numeric_payload(0, 0x0000, 0, &[]), "0"),
            (numeric_payload(0, 0x0000, 3, &[1]), "1.000"),
            (numeric_payload(1, 0x0000, 0, &[100]), "1000000"),
            (numeric_payload(0, 0x4000, 0, &[42]), "-42"),
            (numeric_payload(0, 0xC000, 0, &[]), "NaN"),
            (numeric_payload(0, 0xD000, 0, &[]), "Infinity"),
            (numeric_payload(0, 0xF000, 0, &[]), "-Infinity"),
            (
                numeric_payload(
                    4,
                    0x0000,
                    10,
                    &[1234, 5678, 9012, 3456, 7890, 123, 4567, 8900],
                ),
                "12345678901234567890.0123456789",
            ),
        ];
        for (raw, expected) in cases {
            assert_eq!(&PgNumericString::parse(raw).unwrap(), expected);
        }
    }

    #[test]
    fn bit_strings_are_sent_in_binary_form() {
        let encode = |text: &str, ty: &Type| {
            let mut out = BytesMut::new();
            text_to_sql(text, ty, &mut out).map(|_| out.to_vec())
        };
        assert_eq!(
            encode("101", &Type::BIT).ok(),
            Some(vec![0, 0, 0, 3, 0b1010_0000])
        );
        assert_eq!(
            encode("B111100001", &Type::VARBIT).ok(),
            Some(vec![0, 0, 0, 9, 0b1111_0000, 0b1000_0000])
        );
        assert_eq!(
            encode("x1F", &Type::VARBIT).ok(),
            Some(vec![0, 0, 0, 8, 0x1F])
        );
        assert_eq!(encode("", &Type::VARBIT).ok(), Some(vec![0, 0, 0, 0]));
        assert!(encode("102", &Type::BIT).is_err());
        assert!(encode("bx1", &Type::VARBIT).is_err());
    }

    #[test]
    fn numeric_rejects_bad_payloads() {
        assert!(PgNumericString::parse(&[0; 4]).is_err());
        assert!(PgNumericString::parse(&numeric_payload(0, 0x0000, 0, &[10000])).is_err());
        assert!(PgNumericString::parse(&numeric_payload(0, 0x1234, 0, &[])).is_err());
    }

    #[test]
    fn numeric_encode_then_decode_is_exact() {
        for text in [
            "0",
            "0.00",
            "1",
            "-1",
            "1.50",
            "-0.5",
            "0.0000001",
            "-0.000100",
            "1.000",
            "100",
            "1000000",
            "0.1",
            "12345.6789",
            "-6.0000",
            "99999999999999999999.99999999999",
            "123456789012345678901234567890.123456789",
            "NaN",
            "Infinity",
            "-Infinity",
            "0.00000000000000000001",
        ] {
            let mut buffer = BytesMut::new();
            encode_pg_numeric(text, &mut buffer).unwrap();
            assert_eq!(PgNumericString::parse(&buffer).unwrap(), text);
        }
    }

    #[test]
    fn numeric_encode_accepts_exponents_like_numeric_in() {
        for (text, expected) in [
            ("1.5e3", "1500"),
            ("1.50e-1", "0.150"),
            ("15E-1", "1.5"),
            ("-2e0", "-2"),
            ("1.234e2", "123.4"),
        ] {
            let mut buffer = BytesMut::new();
            encode_pg_numeric(text, &mut buffer).unwrap();
            assert_eq!(PgNumericString::parse(&buffer).unwrap(), expected, "{text}");
        }
        assert!(encode_pg_numeric("1e", &mut BytesMut::new()).is_err());
        assert!(encode_pg_numeric("1e999999", &mut BytesMut::new()).is_err());
    }

    fn encode(value: &PgValue, ty: &Type) -> Result<Vec<u8>, String> {
        let mut out = BytesMut::new();
        value
            .to_sql(ty, &mut out)
            .map(|_| out.to_vec())
            .map_err(|e| e.to_string())
    }

    #[test]
    fn text_params_are_parsed_for_binary_typed_targets() {
        let text = |v: &str| PgValue::String(v.to_string());
        assert_eq!(encode(&text("n"), &Type::BOOL).unwrap(), vec![0]);
        assert_eq!(encode(&text("Yes"), &Type::BOOL).unwrap(), vec![1]);
        assert!(encode(&text("maybe"), &Type::BOOL).is_err());
        assert_eq!(
            encode(&text(" 42 "), &Type::INT4).unwrap(),
            42i32.to_be_bytes()
        );
        assert!(encode(&text("12.5"), &Type::INT4).is_err());
        assert_eq!(
            encode(&text("1.5"), &Type::FLOAT8).unwrap(),
            1.5f64.to_be_bytes()
        );
        assert!(encode(&text("1,234.56"), &Type::FLOAT8).is_err());
        let uuid = "67e55044-10b1-426f-9247-bb680e5fe0c8";
        assert_eq!(
            encode(&text(uuid), &Type::UUID).unwrap(),
            uuid::Uuid::parse_str(uuid).unwrap().as_bytes().to_vec()
        );
        assert_eq!(encode(&text("abc"), &Type::TEXT).unwrap(), b"abc".to_vec());
        assert_eq!(
            encode(&PgValue::Decimal("1.50".into()), &Type::FLOAT8).unwrap(),
            1.5f64.to_be_bytes()
        );
    }

    #[test]
    fn array_text_accepts_json_and_postgres_forms() {
        assert_eq!(
            parse_array_text("[\"a\", 2, null]"),
            Some(vec![Some("a".to_string()), Some("2".to_string()), None])
        );
        assert_eq!(
            parse_array_text("{tier1,\"beta tester\",NULL}"),
            Some(vec![
                Some("tier1".to_string()),
                Some("beta tester".to_string()),
                None
            ])
        );
        assert_eq!(parse_array_text("{}"), Some(Vec::new()));
        assert_eq!(parse_array_text("plain"), None);
    }

    #[test]
    fn record_text_splits_into_fields() {
        assert_eq!(
            parse_record_text("(\"Main St 1\",Springfield,01)"),
            Some(vec![
                Some("Main St 1".to_string()),
                Some("Springfield".to_string()),
                Some("01".to_string())
            ])
        );
        assert_eq!(
            parse_record_text("(\"a,\"\"b\"\"\",,\"\")"),
            Some(vec![Some("a,\"b\"".to_string()), None, Some(String::new())])
        );
        assert_eq!(parse_record_text("not a record"), None);
    }

    #[test]
    fn integer_params_fit_the_target_type_or_fail() {
        assert!(encode(&PgValue::Int32(70000), &Type::INT2).is_err());
        assert!(encode(&PgValue::Int64(3_000_000_000), &Type::INT4).is_err());
        assert_eq!(
            encode(&PgValue::Int64(7), &Type::INT2).unwrap(),
            7i16.to_be_bytes()
        );
        assert_eq!(
            encode(&PgValue::Int64(5), &Type::FLOAT8).unwrap(),
            5f64.to_be_bytes()
        );
        let numeric = encode(&PgValue::Int64(5), &Type::NUMERIC).unwrap();
        assert_eq!(PgNumericString::parse(&numeric).unwrap(), "5");
        let numeric = encode(&PgValue::Float32(0.1), &Type::NUMERIC).unwrap();
        assert_eq!(PgNumericString::parse(&numeric).unwrap(), "0.1");
        assert_eq!(
            encode(&PgValue::Int16(9), &Type::TEXT).unwrap(),
            b"9".to_vec()
        );
    }

    #[test]
    fn domain_params_use_the_base_type_encoding() {
        let domain = Type::new(
            "posint".into(),
            90_001,
            postgres_types::Kind::Domain(Type::INT4),
            "public".into(),
        );
        assert_eq!(
            encode(&PgValue::Int64(42), &domain).unwrap(),
            42i32.to_be_bytes()
        );
        assert_eq!(
            encode(&PgValue::String("42".into()), &domain).unwrap(),
            42i32.to_be_bytes()
        );
    }

    #[test]
    fn time_keeps_end_of_day() {
        let end_of_day = MICROS_PER_DAY.to_be_bytes();
        assert_eq!(
            decode_temporal(&Type::TIME, &end_of_day),
            Value::String("24:00:00".into())
        );
        assert_eq!(
            decode_temporal(&Type::TIME, &3_723_000_000i64.to_be_bytes()),
            Value::Time(chrono::NaiveTime::from_hms_opt(1, 2, 3).unwrap())
        );
        let value = PgValue::from_value_for_type(&Value::String("24:00:00".into()), &Type::TIME);
        assert_eq!(encode(&value, &Type::TIME).unwrap(), end_of_day);
    }

    #[test]
    fn domain_array_elements_decode_as_the_base_type() {
        let domain = Type::new(
            "posint".into(),
            90_002,
            postgres_types::Kind::Domain(Type::INT4),
            "public".into(),
        );
        let array = Type::new(
            "_posint".into(),
            90_003,
            postgres_types::Kind::Array(domain),
            "public".into(),
        );
        let raw = array_payload(
            90_002,
            &[2],
            &[Some(&42i32.to_be_bytes()), Some(&7i32.to_be_bytes())],
        );
        assert_eq!(
            PgArrayValue::from_sql(&array, &raw).unwrap().0,
            Value::Array(vec![Value::Int32(42), Value::Int32(7)])
        );
    }

    fn array_payload(element_oid: u32, dimensions: &[i32], elements: &[Option<&[u8]>]) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(&(dimensions.len() as i32).to_be_bytes());
        raw.extend_from_slice(&(elements.iter().any(Option::is_none) as i32).to_be_bytes());
        raw.extend_from_slice(&element_oid.to_be_bytes());
        for length in dimensions {
            raw.extend_from_slice(&length.to_be_bytes());
            raw.extend_from_slice(&1i32.to_be_bytes());
        }
        for element in elements {
            match element {
                Some(bytes) => {
                    raw.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    raw.extend_from_slice(bytes);
                }
                None => raw.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        raw
    }

    fn int_array(dimensions: &[i32], values: &[Option<i32>]) -> Value {
        let encoded: Vec<[u8; 4]> = values
            .iter()
            .map(|v| v.unwrap_or(0).to_be_bytes())
            .collect();
        let elements: Vec<Option<&[u8]>> = values
            .iter()
            .zip(&encoded)
            .map(|(value, bytes)| value.map(|_| bytes.as_slice()))
            .collect();
        PgArrayValue::from_sql(&Type::INT4_ARRAY, &array_payload(23, dimensions, &elements))
            .unwrap()
            .0
    }

    #[test]
    fn array_with_null_element_keeps_the_null() {
        assert_eq!(
            int_array(&[3], &[Some(1), None, Some(3)]),
            Value::Array(vec![Value::Int32(1), Value::Null, Value::Int32(3)])
        );
    }

    #[test]
    fn multidimensional_array_nests() {
        let row = |a, b| Value::Array(vec![Value::Int32(a), Value::Int32(b)]);
        assert_eq!(
            int_array(&[2, 2], &[Some(1), Some(2), Some(3), Some(4)]),
            Value::Array(vec![row(1, 2), row(3, 4)])
        );
    }

    #[test]
    fn empty_array_is_empty_not_null() {
        let raw = array_payload(23, &[], &[]);
        assert_eq!(
            PgArrayValue::from_sql(&Type::INT4_ARRAY, &raw).unwrap().0,
            Value::Array(vec![])
        );
    }

    #[test]
    fn text_numeric_and_date_arrays_decode_elements() {
        let text = array_payload(25, &[2], &[Some(b"a"), None]);
        assert_eq!(
            PgArrayValue::from_sql(&Type::TEXT_ARRAY, &text).unwrap().0,
            Value::Array(vec![Value::String("a".into()), Value::Null])
        );

        let numeric = numeric_payload(0, 0x0000, 2, &[1, 1000]);
        let raw = array_payload(1700, &[1], &[Some(&numeric)]);
        assert_eq!(
            PgArrayValue::from_sql(&Type::NUMERIC_ARRAY, &raw)
                .unwrap()
                .0,
            Value::Array(vec![Value::Decimal("1.10".into())])
        );

        let raw = array_payload(
            1082,
            &[2],
            &[Some(&i32::MAX.to_be_bytes()), Some(&0i32.to_be_bytes())],
        );
        assert_eq!(
            PgArrayValue::from_sql(&Type::DATE_ARRAY, &raw).unwrap().0,
            Value::Array(vec![
                Value::String("infinity".into()),
                Value::Date(chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap()),
            ])
        );
    }

    #[test]
    fn truncated_array_errors_without_panicking() {
        let mut raw = array_payload(
            23,
            &[3],
            &[Some(&1i32.to_be_bytes()), Some(&2i32.to_be_bytes())],
        );
        assert!(PgArrayValue::from_sql(&Type::INT4_ARRAY, &raw).is_err());
        raw.truncate(5);
        assert!(PgArrayValue::from_sql(&Type::INT4_ARRAY, &raw).is_err());
    }

    fn decode_temporal(ty: &Type, raw: &[u8]) -> Value {
        PgTemporal::from_sql(ty, raw).unwrap().0
    }

    #[test]
    fn temporal_infinity_and_bc_render_like_psql() {
        assert_eq!(
            decode_temporal(&Type::DATE, &i32::MAX.to_be_bytes()),
            Value::String("infinity".into())
        );
        assert_eq!(
            decode_temporal(&Type::TIMESTAMP, &i64::MIN.to_be_bytes()),
            Value::String("-infinity".into())
        );
        assert_eq!(
            decode_temporal(&Type::TIMESTAMPTZ, &i64::MAX.to_be_bytes()),
            Value::String("infinity".into())
        );

        let days = (chrono::NaiveDate::from_ymd_opt(-43, 3, 15).unwrap() - pg_epoch().date())
            .num_days() as i32;
        assert_eq!(
            decode_temporal(&Type::DATE, &days.to_be_bytes()),
            Value::String("0044-03-15 BC".into())
        );

        let micros = (chrono::NaiveDate::from_ymd_opt(-43, 3, 15)
            .unwrap()
            .and_hms_micro_opt(10, 0, 0, 500_000)
            .unwrap()
            - pg_epoch())
        .num_microseconds()
        .unwrap();
        assert_eq!(
            decode_temporal(&Type::TIMESTAMP, &micros.to_be_bytes()),
            Value::String("0044-03-15 10:00:00.500 BC".into())
        );
        assert_eq!(
            decode_temporal(&Type::TIMESTAMPTZ, &micros.to_be_bytes()),
            Value::String("0044-03-15 10:00:00.500+00 BC".into())
        );
    }

    #[test]
    fn temporal_ordinary_values_stay_typed() {
        assert_eq!(
            decode_temporal(&Type::DATE, &9190i32.to_be_bytes()),
            Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 2, 28).unwrap())
        );
        assert!(matches!(
            decode_temporal(&Type::TIMESTAMP, &0i64.to_be_bytes()),
            Value::DateTime(_)
        ));
        assert!(matches!(
            decode_temporal(&Type::TIMESTAMPTZ, &0i64.to_be_bytes()),
            Value::DateTimeUtc(_)
        ));
    }

    #[test]
    fn special_temporal_text_round_trips_through_the_wire_form() {
        for (ty, text, raw) in [
            (Type::DATE, "infinity", i32::MAX.to_be_bytes().to_vec()),
            (Type::DATE, "-infinity", i32::MIN.to_be_bytes().to_vec()),
            (
                Type::TIMESTAMP,
                "-infinity",
                i64::MIN.to_be_bytes().to_vec(),
            ),
        ] {
            let parsed = parse_special_temporal(text, &ty).unwrap();
            let mut out = BytesMut::new();
            parsed.to_sql(&ty, &mut out).unwrap();
            assert_eq!(out.to_vec(), raw);
        }

        for (ty, text) in [
            (Type::DATE, "0044-03-15 BC"),
            (Type::TIMESTAMP, "0044-03-15 10:00:00.500 BC"),
            (Type::TIMESTAMPTZ, "0044-03-15 10:00:00+00 BC"),
        ] {
            let mut out = BytesMut::new();
            parse_special_temporal(text, &ty)
                .unwrap()
                .to_sql(&ty, &mut out)
                .unwrap();
            assert_eq!(decode_temporal(&ty, &out), Value::String(text.into()));
        }

        assert!(parse_special_temporal("2025-01-01", &Type::DATE).is_none());
    }

    fn encode_text(text: &str, ty: &Type) -> std::result::Result<Vec<u8>, String> {
        let mut out = BytesMut::new();
        PgValue::from_value_for_type(&Value::String(text.into()), ty)
            .to_sql(ty, &mut out)
            .map(|_| out.to_vec())
            .map_err(|error| error.to_string())
    }

    #[test]
    fn exported_and_server_spellings_of_temporals_are_parsed() {
        let timestamp = encode_text("2026-01-02 03:04:05", &Type::TIMESTAMP).unwrap();
        assert_eq!(timestamp.len(), 8);
        for (ty, text) in [
            (Type::TIMESTAMPTZ, "2026-01-02 03:04:05 UTC"),
            (Type::TIMESTAMPTZ, "2026-01-02 03:04:05+00"),
            (Type::TIMESTAMPTZ, "2026-01-02T03:04:05"),
            (Type::TIMESTAMP, "2026-01-02T03:04:05"),
        ] {
            assert_eq!(encode_text(text, &ty).unwrap(), timestamp, "{text}");
        }
        assert_eq!(
            encode_text("2026-01-02", &Type::TIMESTAMP).unwrap(),
            encode_text("2026-01-02 00:00:00", &Type::TIMESTAMP).unwrap()
        );
        assert_eq!(
            encode_text("24:00:00", &Type::TIME).unwrap(),
            MICROS_PER_DAY.to_be_bytes()
        );
        assert_eq!(
            encode_text("infinity", &Type::TIMESTAMPTZ).unwrap(),
            i64::MAX.to_be_bytes()
        );
    }

    #[test]
    fn unparsable_text_for_fixed_width_types_is_an_error_not_raw_bytes() {
        assert_eq!(
            encode_text("20260102", &Type::TIMESTAMPTZ).unwrap_err(),
            "\"20260102\" is not a valid timestamptz"
        );
        for (ty, text) in [
            (Type::TIMESTAMP, "20260102"),
            (Type::DATE, "2026"),
            (Type::TIME, "20260102"),
            (Type::TIMESTAMP, ""),
            (Type::DATE, "null"),
            (Type::MONEY, "12345678"),
            (Type::INTERVAL, "1 day"),
        ] {
            assert!(encode_text(text, &ty).is_err(), "{ty} <- {text:?}");
        }
        let sent_as = |value: Value, ty: &Type| {
            matches!(
                PgValue::for_parameter(&value, ty).encode_format(ty),
                postgres_types::Format::Text
            )
        };
        assert!(sent_as(Value::Decimal("12.50".into()), &Type::MONEY));
        assert!(sent_as(
            Value::String("2026-01-02 03:04:05 Europe/Berlin".into()),
            &Type::TIMESTAMPTZ
        ));
        for local in ["2026-01-02 03:04:05 pm", "2026-01-02 03.04", "2026-01-02T03:04:05"] {
            assert!(!sent_as(Value::String(local.into()), &Type::TIMESTAMPTZ), "{local}");
        }
        assert!(!sent_as(
            Value::String("1/2/2026 03:04:05 Europe/Berlin".into()),
            &Type::TIMESTAMPTZ
        ));
        assert!(!sent_as(
            Value::String("2026-01-02 03:04:05 Europe/Berlin".into()),
            &Type::TIMESTAMP
        ));
        assert!(!sent_as(Value::String("2026-01-02 03:04:05 UTC".into()), &Type::DATE));
        let parameter = |ty| PgValue::for_parameter(&Value::String("1 day".into()), ty);
        assert!(matches!(
            parameter(&Type::INTERVAL).encode_format(&Type::INTERVAL),
            postgres_types::Format::Text
        ));
        assert!(matches!(
            parameter(&Type::DATE).encode_format(&Type::DATE),
            postgres_types::Format::Binary
        ));
    }
}
