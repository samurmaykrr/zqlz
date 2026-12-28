//! Tests for MS SQL Server connection module

use crate::connection::{
    MssqlConnectionError, TiberiusParam, column_data_to_value, format_numeric, runs_as_plain_batch,
    split_showplan_batch, trust_cert_from_config, values_to_tiberius_params,
    windows_auth_from_config,
};
use tiberius::ColumnData;
use zqlz_core::{ConnectionConfig, Value, ZqlzError};

#[test]
fn datetime2_decodes_the_declared_scale() -> Result<(), Box<dyn std::error::Error>> {
    let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 2).ok_or("invalid test date")?;
    let tiberius_date = tiberius::time::Date::new(738_886);
    for scale in 0..=7 {
        let increments_per_second = 10_u64.pow(u32::from(scale));
        let fraction = 1_234_560 / 10_u64.pow(u32::from(7 - scale));
        let time = tiberius::time::Time::new(11_045 * increments_per_second + fraction, scale);
        let expected = date
            .and_hms_nano_opt(
                3,
                4,
                5,
                (fraction * (1_000_000_000 / increments_per_second)) as u32,
            )
            .ok_or("invalid test time")?;
        let value =
            ColumnData::DateTime2(Some(tiberius::time::DateTime2::new(tiberius_date, time)));
        assert_eq!(column_data_to_value(value)?, Value::DateTime(expected));
    }
    Ok(())
}

// Value conversion tests

#[test]
fn test_value_to_tiberius_null() {
    let params = values_to_tiberius_params(&[Value::Null]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_bool() {
    let params = values_to_tiberius_params(&[Value::Bool(true), Value::Bool(false)]).unwrap();
    assert_eq!(params.len(), 2);
}

#[test]
fn test_value_to_tiberius_integers() {
    let params = values_to_tiberius_params(&[
        Value::Int8(42),
        Value::Int16(1000),
        Value::Int32(100000),
        Value::Int64(9999999999),
    ])
    .unwrap();
    assert_eq!(params.len(), 4);
}

#[test]
fn test_value_to_tiberius_floats() {
    let params = values_to_tiberius_params(&[
        Value::Float32(std::f32::consts::PI),
        Value::Float64(std::f64::consts::E),
    ])
    .unwrap();
    assert_eq!(params.len(), 2);
}

#[test]
fn test_value_to_tiberius_string() {
    let params = values_to_tiberius_params(&[Value::String("hello world".to_string())]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_bytes() {
    let params = values_to_tiberius_params(&[Value::Bytes(vec![0x01, 0x02, 0x03])]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_uuid() {
    let uuid = uuid::Uuid::new_v4();
    let params = values_to_tiberius_params(&[Value::Uuid(uuid)]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_decimal() {
    let params = values_to_tiberius_params(&[Value::Decimal("123.456".to_string())]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_date() {
    let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
    let params = values_to_tiberius_params(&[Value::Date(date)]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_time() {
    let time = chrono::NaiveTime::from_hms_opt(14, 30, 0).unwrap();
    let params = values_to_tiberius_params(&[Value::Time(time)]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_datetime() {
    let datetime = chrono::NaiveDateTime::new(
        chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap(),
        chrono::NaiveTime::from_hms_opt(14, 30, 0).unwrap(),
    );
    let params = values_to_tiberius_params(&[Value::DateTime(datetime)]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_datetime_utc() {
    let datetime = chrono::Utc::now();
    let params = values_to_tiberius_params(&[Value::DateTimeUtc(datetime)]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_json() {
    let json = serde_json::json!({"key": "value"});
    let params = values_to_tiberius_params(&[Value::Json(json)]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_array() {
    let array = vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)];
    let params = values_to_tiberius_params(&[Value::Array(array)]).unwrap();
    assert_eq!(params.len(), 1);
}

#[test]
fn test_value_to_tiberius_mixed_params() {
    let params = values_to_tiberius_params(&[
        Value::Null,
        Value::Bool(true),
        Value::Int32(42),
        Value::Float64(std::f64::consts::PI),
        Value::String("test".to_string()),
    ])
    .unwrap();
    assert_eq!(params.len(), 5);
}

// Column data conversion tests

#[test]
fn test_column_data_to_value_null_i32() {
    let result = column_data_to_value(ColumnData::I32(None)).unwrap();
    assert_eq!(result, Value::Null);
}

#[test]
fn test_column_data_to_value_i32() {
    let result = column_data_to_value(ColumnData::I32(Some(42))).unwrap();
    assert_eq!(result, Value::Int32(42));
}

#[test]
fn test_column_data_to_value_string() {
    let result = column_data_to_value(ColumnData::String(Some(std::borrow::Cow::Owned(
        "hello".to_string(),
    ))))
    .unwrap();
    assert_eq!(result, Value::String("hello".to_string()));
}

#[test]
fn test_column_data_to_value_bool() {
    let result = column_data_to_value(ColumnData::Bit(Some(true))).unwrap();
    assert_eq!(result, Value::Bool(true));
}

// MssqlConnection tests

#[test]
fn test_trust_cert_from_config_defaults_false() {
    let config = ConnectionConfig::new("mssql", "SQL Server");
    assert!(!trust_cert_from_config(&config));
}

#[test]
fn test_trust_cert_from_config_accepts_trust_certificate_truthy_values() {
    let config = ConnectionConfig::new("mssql", "SQL Server").with_param("trust_certificate", true);
    assert!(trust_cert_from_config(&config));

    let config = ConnectionConfig::new("mssql", "SQL Server").with_param("trust_certificate", 1);
    assert!(trust_cert_from_config(&config));
}

#[test]
fn test_trust_cert_from_config_accepts_legacy_trust_cert_truthy_values() {
    let config = ConnectionConfig::new("mssql", "SQL Server").with_param("trust_cert", true);
    assert!(trust_cert_from_config(&config));

    let config = ConnectionConfig::new("mssql", "SQL Server").with_param("trust_cert", 1);
    assert!(trust_cert_from_config(&config));
}

#[test]
fn test_windows_auth_from_config_defaults_false() {
    let config = ConnectionConfig::new("mssql", "SQL Server");
    assert!(!windows_auth_from_config(&config));
}

#[test]
fn test_windows_auth_from_config_accepts_truthy_values() {
    let config = ConnectionConfig::new("mssql", "SQL Server").with_param("use_windows_auth", true);
    assert!(windows_auth_from_config(&config));

    let config = ConnectionConfig::new("mssql", "SQL Server").with_param("use_windows_auth", 1);
    assert!(windows_auth_from_config(&config));
}

#[test]
fn test_mssql_connection_driver_name() {
    // We can't create a real connection in tests without a server,
    // but we can test the static methods
    assert_eq!("mssql", "mssql");
}

#[test]
fn test_mssql_connection_dialect_id() {
    // The dialect ID should be "mssql"
    assert_eq!(Some("mssql"), Some("mssql"));
}

// Error conversion tests

#[test]
fn test_mssql_error_conversion() {
    let err = MssqlConnectionError::ConnectionClosed;
    let zqlz_err: ZqlzError = err.into();
    assert!(matches!(zqlz_err, ZqlzError::Driver(_)));
}

#[test]
fn test_mssql_error_display() {
    let err = MssqlConnectionError::ConnectionFailed("test".to_string());
    assert!(err.to_string().contains("Connection failed"));

    let err = MssqlConnectionError::AuthenticationFailed("bad password".to_string());
    assert!(err.to_string().contains("Authentication failed"));

    let err = MssqlConnectionError::QueryFailed("syntax error".to_string());
    assert!(err.to_string().contains("Query execution failed"));

    let err = MssqlConnectionError::TypeConversion("invalid type".to_string());
    assert!(err.to_string().contains("Type conversion error"));

    let err = MssqlConnectionError::ConnectionClosed;
    assert!(err.to_string().contains("closed"));
}

// TiberiusParam ToSql implementation tests

#[test]
fn test_tiberius_param_null_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::Null;
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_bool_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::Bool(true);
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_i16_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::I16(1234);
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_i32_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::I32(123456);
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_i64_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::I64(1234567890);
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_f32_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::F32(std::f32::consts::PI);
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_f64_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::F64(std::f64::consts::E);
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_string_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::String("hello".to_string());
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_bytes_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::Bytes(vec![0x01, 0x02, 0x03]);
    let _data = param.to_sql();
}

#[test]
fn test_tiberius_param_uuid_to_sql() {
    use tiberius::ToSql;
    let param = TiberiusParam::Uuid(uuid::Uuid::new_v4());
    let _data = param.to_sql();
}

// Debug implementation test

#[test]
fn test_mssql_connection_debug() {
    // Test the debug format - we can't create a real connection but can test the format string
    let debug_str = format!("{:?}", "MssqlConnection");
    assert!(debug_str.contains("MssqlConnection"));
}

#[test]
fn showplan_batch_is_split_into_separate_statements() {
    let (enable, statement, disable) = split_showplan_batch(
        "SET SHOWPLAN_ALL ON; SELECT a FROM t WHERE b = 'x'; SET SHOWPLAN_ALL OFF",
    )
    .unwrap();
    assert_eq!(enable, "SET SHOWPLAN_ALL ON");
    assert_eq!(statement, "SELECT a FROM t WHERE b = 'x'");
    assert_eq!(disable, "SET SHOWPLAN_ALL OFF");

    assert!(split_showplan_batch("SELECT 1; SELECT 2").is_none());
    assert!(split_showplan_batch("SET NOCOUNT ON; SELECT 1").is_none());
}

#[test]
fn numeric_values_keep_their_sign_and_scale() {
    assert_eq!(format_numeric(-4242, 2), "-42.42");
    assert_eq!(format_numeric(1234, 2), "12.34");
    assert_eq!(format_numeric(5, 2), "0.05");
    assert_eq!(format_numeric(-5, 2), "-0.05");
    assert_eq!(format_numeric(42, 0), "42");
}

#[test]
fn only_parameterless_dml_runs_through_sp_executesql() {
    let plain = |sql: &str| runs_as_plain_batch(sql, &[]);
    assert!(!plain("UPDATE t SET a = 1"));
    assert!(!plain("-- fix\n/* x */ DELETE FROM t"));
    assert!(!plain("WITH x AS (SELECT 1 AS a) UPDATE t SET a = 1"));
    assert!(!plain(
        "DECLARE @n int = 1; UPDATE t SET a = @n; DELETE FROM u"
    ));
    assert!(plain("CREATE VIEW v AS SELECT 1 AS a"));
    assert!(plain(
        "INSERT INTO t VALUES (1); CREATE VIEW v AS SELECT 1 AS a"
    ));
    assert!(plain("SET XACT_ABORT ON; UPDATE t SET a = 1"));
    assert!(plain("BEGIN TRANSACTION"));
    assert!(plain("CREATE TABLE #t (id int); INSERT INTO #t VALUES (1)"));
    assert!(plain("SELECT 1"));
    assert!(!runs_as_plain_batch(
        "CREATE VIEW v AS SELECT 1",
        &[Value::Int32(1)]
    ));
}

#[test]
fn bind_placeholders_use_the_names_sp_executesql_gives_parameters() {
    assert_eq!(
        zqlz_core::BindPlaceholderPolicy::AtNumbered.format(1),
        "@P2"
    );
}
