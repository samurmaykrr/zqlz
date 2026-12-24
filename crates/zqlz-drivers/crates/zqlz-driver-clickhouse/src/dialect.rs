//! What the editor and the table designer know about ClickHouse SQL.

use std::borrow::Cow;

use zqlz_core::{
    CommentStyles, DataTypeCategory, DataTypeInfo, DialectInfo, ExplainConfig, FunctionCategory,
    KeywordCategory, KeywordInfo, SqlFunctionInfo, TableOptionDef, TableOptionType,
};

use crate::forms::TABLE_ENGINES;

// What the servers themselves list: the names in `system.functions`, `system.table_functions`,
// `system.data_type_families`, `system.keywords`, `system.table_engines`,
// `system.database_engines` and `system.formats` of versions 24.8, 25.8 and 27.1.
const FUNCTIONS: &str = include_str!("../dialect/reference/functions.tsv");
const TYPES: &str = include_str!("../dialect/reference/types.tsv");
const ENGINES: &str = include_str!("../dialect/reference/engines.tsv");
const KEYWORDS: &str = include_str!("../dialect/reference/keywords.txt");
const FORMATS: &str = include_str!("../dialect/reference/formats.txt");

/// Create ClickHouse dialect information
pub fn clickhouse_dialect() -> DialectInfo {
    DialectInfo {
        id: Cow::Borrowed("clickhouse"),
        display_name: Cow::Borrowed("ClickHouse SQL"),
        keywords: keywords(),
        functions: functions(),
        data_types: data_types(),
        table_options: table_options(),
        auto_increment: None, // ClickHouse doesn't have auto-increment in the traditional sense
        identifier_quote: '`', // ClickHouse uses backticks
        string_quote: '\'',
        case_sensitive_identifiers: true,
        statement_terminator: ';',
        comment_styles: CommentStyles::sql_standard(),
        explain_config: explain_config(),
    }
}

pub(crate) fn explain_config() -> ExplainConfig {
    ExplainConfig {
        explain_format: Cow::Borrowed("EXPLAIN {sql}"),
        query_plan_format: Some(Cow::Borrowed("EXPLAIN json = 1, indexes = 1 {sql}")),
        analyze_format: Some(Cow::Borrowed("EXPLAIN ANALYZE {sql}")),
        explain_description: Cow::Borrowed("Shows query execution plan"),
        query_plan_description: Some(Cow::Borrowed("Shows detailed execution plan")),
        analyze_is_safe: false, // EXPLAIN ANALYZE actually executes the query
    }
}

fn table_options() -> Vec<TableOptionDef> {
    vec![
        TableOptionDef {
            key: Cow::Borrowed("engine"),
            label: Cow::Borrowed("ENGINE"),
            option_type: TableOptionType::Choice,
            default_value: Some(Cow::Borrowed("MergeTree")),
            description: Some(Cow::Borrowed(
                "Table engine determining storage and query semantics",
            )),
            choices: TABLE_ENGINES.iter().copied().map(Cow::Borrowed).collect(),
        },
        TableOptionDef {
            key: Cow::Borrowed("order_by"),
            label: Cow::Borrowed("ORDER BY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed(
                "Columns or expressions that MergeTree tables are sorted by",
            )),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("partition_by"),
            label: Cow::Borrowed("PARTITION BY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed(
                "Partitioning expression for data organization",
            )),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("primary_key"),
            label: Cow::Borrowed("PRIMARY KEY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed("Primary key (subset of ORDER BY)")),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("sample_by"),
            label: Cow::Borrowed("SAMPLE BY"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed("Expression for sampling queries")),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("ttl"),
            label: Cow::Borrowed("TTL"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed(
                "Time-to-live rule for automatic data deletion",
            )),
            choices: vec![],
        },
        TableOptionDef {
            key: Cow::Borrowed("settings"),
            label: Cow::Borrowed("SETTINGS"),
            option_type: TableOptionType::Text,
            default_value: None,
            description: Some(Cow::Borrowed("Additional table settings")),
            choices: vec![],
        },
    ]
}

/// The first field of each line, and the rest.
fn entries(list: &'static str) -> impl Iterator<Item = (&'static str, Vec<&'static str>)> {
    list.lines().filter_map(|line| {
        let mut fields = line.split('\t');
        let name = fields.next().filter(|name| !name.is_empty())?;
        Some((name, fields.collect()))
    })
}

fn some_text(fields: &[&'static str], index: usize) -> Option<Cow<'static, str>> {
    fields
        .get(index)
        .filter(|text| !text.is_empty())
        .map(|text| Cow::Borrowed(*text))
}

fn keyword_category(keyword: &str) -> KeywordCategory {
    let first = keyword.split(' ').next().unwrap_or(keyword);
    match first {
        "SELECT" | "FROM" | "DISTINCT" | "FINAL" | "SAMPLE" | "SHOW" | "DESCRIBE" | "EXPLAIN"
        | "WITH" | "RECURSIVE" | "UNION" | "INTERSECT" | "EXCEPT" => KeywordCategory::Dql,
        "INSERT" | "UPDATE" | "DELETE" | "VALUES" => KeywordCategory::Dml,
        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "RENAME" | "EXCHANGE" | "ATTACH" | "DETACH"
        | "UNDROP" | "ADD" | "MODIFY" | "TABLE" | "VIEW" | "DATABASE" | "DICTIONARY" => {
            KeywordCategory::Ddl
        }
        "GRANT" | "REVOKE" | "GRANTEES" | "IDENTIFIED" => KeywordCategory::Dcl,
        "BEGIN" | "START" | "COMMIT" | "ROLLBACK" => KeywordCategory::Transaction,
        "AND" | "OR" | "NOT" | "IN" | "LIKE" | "ILIKE" | "REGEXP" | "BETWEEN" | "IS" | "DIV"
        | "MOD" | "EXISTS" => KeywordCategory::Operator,
        "WHERE" | "PREWHERE" | "GROUP" | "ORDER" | "HAVING" | "QUALIFY" | "LIMIT" | "OFFSET"
        | "JOIN" | "LEFT" | "RIGHT" | "INNER" | "OUTER" | "FULL" | "CROSS" | "GLOBAL" | "ANY"
        | "ALL" | "ASOF" | "SEMI" | "ANTI" | "PASTE" | "ARRAY" | "ON" | "USING" | "AS" | "OVER"
        | "PARTITION" | "WINDOW" | "INTERPOLATE" | "INTO" => KeywordCategory::Clause,
        "ENGINE" | "SETTINGS" | "FORMAT" | "OPTIMIZE" | "TTL" | "SYSTEM" | "CODEC" | "POPULATE"
        | "KILL" | "BACKUP" | "RESTORE" | "MATERIALIZE" | "FREEZE" => {
            KeywordCategory::DatabaseSpecific
        }
        _ => KeywordCategory::Other,
    }
}

fn keywords() -> Vec<KeywordInfo> {
    let mut keywords: Vec<_> = KEYWORDS
        .lines()
        .map(|keyword| KeywordInfo::new(keyword, keyword_category(keyword)))
        .collect();
    keywords.extend(entries(ENGINES).map(|(name, fields)| KeywordInfo {
        description: some_text(&fields, 0).or(Some(Cow::Borrowed("Engine"))),
        ..KeywordInfo::new(name, KeywordCategory::DatabaseSpecific)
    }));
    // `Null`, `File` and a few more are both an engine and a format.
    let engines: std::collections::HashSet<_> = entries(ENGINES).map(|(name, _)| name).collect();
    keywords.extend(
        FORMATS
            .lines()
            .filter(|format| !engines.contains(format))
            .map(|format| {
                KeywordInfo::with_desc(format, KeywordCategory::DatabaseSpecific, "Format")
            }),
    );
    keywords
}

fn functions() -> Vec<SqlFunctionInfo> {
    entries(FUNCTIONS)
        .map(|(name, fields)| {
            let category = match fields.first().copied().unwrap_or_default() {
                "aggregate" => FunctionCategory::Aggregate,
                "window" => FunctionCategory::Window,
                "string" => FunctionCategory::String,
                "numeric" => FunctionCategory::Numeric,
                "datetime" => FunctionCategory::DateTime,
                "conversion" => FunctionCategory::Conversion,
                "conditional" => FunctionCategory::Conditional,
                "json" => FunctionCategory::Json,
                "array" => FunctionCategory::Array,
                "clickhouse" | "table" => FunctionCategory::DatabaseSpecific,
                _ => FunctionCategory::Other,
            };
            let mut function = SqlFunctionInfo::new(name, category);
            if let Some(signature) = fields.get(1).filter(|signature| !signature.is_empty()) {
                function = function.with_signature(signature);
            }
            function.return_type = some_text(&fields, 2);
            function.description = some_text(&fields, 3);
            function
        })
        .collect()
}

fn data_types() -> Vec<DataTypeInfo> {
    entries(TYPES)
        .map(|(name, fields)| {
            let category = match name {
                "Bool" => DataTypeCategory::Boolean,
                "String" | "FixedString" => DataTypeCategory::String,
                "Date" | "Date32" => DataTypeCategory::Date,
                "Time" | "Time64" => DataTypeCategory::Time,
                "UUID" => DataTypeCategory::Uuid,
                "IPv4" | "IPv6" => DataTypeCategory::Network,
                "JSON" => DataTypeCategory::Json,
                "Array" => DataTypeCategory::Array,
                "Point" | "MultiPoint" | "Ring" | "Polygon" | "MultiPolygon" | "LineString"
                | "MultiLineString" | "Geometry" => DataTypeCategory::Geometry,
                name if name.starts_with("DateTime") => DataTypeCategory::DateTime,
                name if name.starts_with("Interval") => DataTypeCategory::Interval,
                name if name.starts_with("Decimal") => DataTypeCategory::Decimal,
                name if name.starts_with("Int") || name.starts_with("UInt") => {
                    DataTypeCategory::Integer
                }
                name if name.contains("Float") => DataTypeCategory::Float,
                _ => DataTypeCategory::Other,
            };
            let mut data_type = DataTypeInfo::new(name, category);
            data_type.aliases = fields
                .first()
                .into_iter()
                .flat_map(|aliases| aliases.split(','))
                .filter(|alias| !alias.is_empty())
                .map(Cow::Borrowed)
                .collect();
            data_type.description = some_text(&fields, 1);
            match name {
                "Decimal" => {
                    data_type = data_type.with_length(Some(10), Some(76));
                    data_type.accepts_scale = true;
                }
                "FixedString" => data_type = data_type.with_length(Some(16), None),
                "DateTime64" | "Time64" => data_type = data_type.with_length(Some(3), Some(9)),
                name if name.starts_with("Decimal") => {
                    data_type = data_type.with_length(Some(2), Some(76));
                }
                _ => {}
            }
            data_type.example = match name {
                "Array" => Some("Array(String)"),
                "Tuple" => Some("Tuple(name String, age UInt8)"),
                "Map" => Some("Map(String, UInt64)"),
                "Nested" => Some("Nested(id UInt32, value String)"),
                "Nullable" => Some("Nullable(Int32)"),
                "LowCardinality" => Some("LowCardinality(String)"),
                "Enum" | "Enum8" | "Enum16" => Some("Enum8('new' = 1, 'done' = 2)"),
                "Variant" => Some("Variant(UInt64, String)"),
                "JSON" => Some("JSON(id UInt64, max_dynamic_paths = 256)"),
                "Dynamic" => Some("Dynamic(max_types = 8)"),
                "QBit" => Some("QBit(Float32, 1536)"),
                "DateTime" => Some("DateTime('UTC')"),
                "DateTime64" => Some("DateTime64(3, 'UTC')"),
                "AggregateFunction" => Some("AggregateFunction(uniq, UInt64)"),
                "SimpleAggregateFunction" => Some("SimpleAggregateFunction(sum, UInt64)"),
                _ => None,
            }
            .map(Cow::Borrowed);
            data_type
        })
        .collect()
}
