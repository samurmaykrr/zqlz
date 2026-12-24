//! What the editor knows about DuckDB SQL: keywords, functions, types and query plans.

use std::borrow::Cow;
use std::sync::{LazyLock, OnceLock};

use zqlz_core::{
    CommentStyles, DataTypeCategory, DataTypeInfo, DialectBundle, DialectInfo, ExplainConfig,
    FunctionCategory, FunctionSignature, KeywordCategory, KeywordInfo, SqlFunctionInfo,
    dialect_bundle_from_legacy_info,
};

const CONFIG_TOML: &str = include_str!("../dialect/config.toml");

/// Every function of the bundled engine and its built-in extensions, one per line: name,
/// category, signature, return type and description, separated by tabs. A test compares the
/// names with `duckdb_functions()`, so an engine upgrade that changes them fails there.
const FUNCTIONS_TSV: &str = include_str!("../dialect/functions.tsv");

pub(crate) fn bundle() -> &'static DialectBundle {
    static BUNDLE: OnceLock<DialectBundle> = OnceLock::new();
    BUNDLE.get_or_init(|| dialect_bundle_from_legacy_info(CONFIG_TOML, &duckdb_dialect(), "DuckDB"))
}

/// Create DuckDB dialect information
pub fn duckdb_dialect() -> DialectInfo {
    DialectInfo {
        id: Cow::Borrowed("duckdb"),
        display_name: Cow::Borrowed("DuckDB SQL"),
        keywords: keywords(),
        functions: FUNCTIONS.clone(),
        data_types: data_types(),
        table_options: vec![],
        // No identity columns: a generated key is a sequence in the column's default.
        auto_increment: None,
        identifier_quote: '"',
        string_quote: '\'',
        case_sensitive_identifiers: false,
        statement_terminator: ';',
        comment_styles: CommentStyles::sql_standard(),
        explain_config: explain_config(),
    }
}

pub(crate) fn explain_config() -> ExplainConfig {
    ExplainConfig {
        explain_format: Cow::Borrowed("EXPLAIN {sql}"),
        query_plan_format: Some(Cow::Borrowed("EXPLAIN (FORMAT json) {sql}")),
        analyze_format: Some(Cow::Borrowed("EXPLAIN (ANALYZE, FORMAT json) {sql}")),
        explain_description: Cow::Borrowed("Shows query execution plan"),
        query_plan_description: Some(Cow::Borrowed(
            "Shows the plan as a tree with estimated rows",
        )),
        analyze_is_safe: false,
    }
}

fn keywords() -> Vec<KeywordInfo> {
    use KeywordCategory::{
        Clause, DatabaseSpecific, Dcl, Ddl, Dml, Dql, Operator, Transaction as Tx,
    };
    let plain: &[(KeywordCategory, &[&'static str])] = &[
        (
            Dql,
            &[
                "SELECT", "FROM", "WHERE", "DISTINCT", "ALL", "VALUES", "TABLE", "SHOW",
            ],
        ),
        (
            Dml,
            &[
                "INSERT", "UPDATE", "DELETE", "MERGE", "COPY", "INTO", "SET", "MATCHED",
            ],
        ),
        (
            Ddl,
            &[
                "CREATE",
                "ALTER",
                "DROP",
                "TRUNCATE",
                "COMMENT",
                "RENAME",
                "ADD",
                "COLUMN",
                "CONSTRAINT",
                "PRIMARY",
                "FOREIGN",
                "KEY",
                "REFERENCES",
                "UNIQUE",
                "CHECK",
                "DEFAULT",
                "GENERATED",
                "VIRTUAL",
                "VIEW",
                "INDEX",
                "SCHEMA",
                "SEQUENCE",
                "TYPE",
                "TRIGGER",
                "FUNCTION",
                "TEMPORARY",
                "TEMP",
                "REPLACE",
                "CASCADE",
                "RESTRICT",
                "IF",
                "BEFORE",
                "AFTER",
                "EACH",
                "STATEMENT",
                "REFERENCING",
                "OLD",
                "NEW",
            ],
        ),
        (Tx, &["BEGIN", "COMMIT", "ROLLBACK", "ABORT", "TRANSACTION"]),
        (
            Clause,
            &[
                "JOIN",
                "INNER",
                "LEFT",
                "RIGHT",
                "OUTER",
                "CROSS",
                "FULL",
                "NATURAL",
                "LATERAL",
                "ON",
                "USING",
                "GROUP",
                "BY",
                "HAVING",
                "ORDER",
                "ASC",
                "DESC",
                "NULLS",
                "FIRST",
                "LAST",
                "LIMIT",
                "OFFSET",
                "WITH",
                "RECURSIVE",
                "MATERIALIZED",
                "AS",
                "OVER",
                "PARTITION",
                "WINDOW",
                "RANGE",
                "ROWS",
                "GROUPS",
                "PRECEDING",
                "FOLLOWING",
                "UNBOUNDED",
                "CURRENT",
                "ROW",
                "FILTER",
                "WITHIN",
                "RETURNING",
                "CONFLICT",
                "DO",
                "NOTHING",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "CUBE",
                "ROLLUP",
                "GROUPING",
                "SETS",
                "TIES",
                "RESPECT",
                "IGNORE",
                "PERCENT",
                "ORDINALITY",
            ],
        ),
        (
            Operator,
            &[
                "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "BETWEEN", "EXISTS", "IS", "NULL",
                "GLOB", "SIMILAR", "TO", "ANY", "SOME", "CASE", "WHEN", "THEN", "ELSE", "END",
                "COLLATE", "ESCAPE", "TRUE", "FALSE", "ISNULL", "NOTNULL",
            ],
        ),
        // Parsed, although DuckDB has no roles to grant to.
        (Dcl, &["GRANT", "REVOKE"]),
    ];
    let described: &[(KeywordCategory, &'static str, &'static str)] = &[
        (
            Clause,
            "QUALIFY",
            "Filter on the result of a window function",
        ),
        (Clause, "SAMPLE", "Read a random part of the rows"),
        (Clause, "TABLESAMPLE", "Read a random part of one table"),
        (
            Clause,
            "ASOF",
            "Join each row to the nearest match before it",
        ),
        (
            Clause,
            "POSITIONAL",
            "Join two tables row by row, by position",
        ),
        (Clause, "SEMI", "Keep left rows that have a match"),
        (Clause, "ANTI", "Keep left rows that have no match"),
        (Clause, "EXCLUDE", "Leave columns out of a star"),
        (
            Clause,
            "COLUMNS",
            "Apply an expression to every matching column",
        ),
        (
            Clause,
            "NAME",
            "Match columns by name: UNION BY NAME, INSERT BY NAME",
        ),
        (
            Operator,
            "LAMBDA",
            "A function to pass to list functions: lambda x: x + 1",
        ),
        (Dql, "PIVOT", "Turn rows into columns"),
        (Dql, "UNPIVOT", "Turn columns into rows"),
        (Dql, "PIVOT_WIDER", "Turn rows into columns"),
        (Dql, "PIVOT_LONGER", "Turn columns into rows"),
        (
            Dql,
            "SUMMARIZE",
            "Statistics for every column of a table or query",
        ),
        (Dql, "DESCRIBE", "Columns and types of a table or query"),
        (Dql, "EXPLAIN", "Show the plan of a query"),
        (
            Dql,
            "ANALYZE",
            "Run the query and time its plan, or collect statistics",
        ),
        (Ddl, "MACRO", "A named expression or query with parameters"),
        (Ddl, "SECRET", "Credentials for S3, HTTP and other sources"),
        (Ddl, "PERSISTENT", "Keep a secret after the session ends"),
        (Ddl, "ENUM", "A type with a fixed list of text values"),
        (
            DatabaseSpecific,
            "ATTACH",
            "Open another database next to this one",
        ),
        (DatabaseSpecific, "DETACH", "Close an attached database"),
        (
            DatabaseSpecific,
            "USE",
            "Change the default database and schema",
        ),
        (DatabaseSpecific, "EXPORT", "Write the database to a folder"),
        (
            DatabaseSpecific,
            "IMPORT",
            "Load a database from an exported folder",
        ),
        (
            DatabaseSpecific,
            "DATABASE",
            "The whole database, for EXPORT, IMPORT and COPY",
        ),
        (DatabaseSpecific, "INSTALL", "Download an extension"),
        (DatabaseSpecific, "LOAD", "Turn an installed extension on"),
        (
            DatabaseSpecific,
            "FORCE",
            "Install an extension again, or checkpoint now",
        ),
        (
            DatabaseSpecific,
            "EXTENSIONS",
            "Update installed extensions",
        ),
        (DatabaseSpecific, "PRAGMA", "Read or change a setting"),
        (DatabaseSpecific, "RESET", "Return a setting to its default"),
        (
            DatabaseSpecific,
            "VARIABLE",
            "A session value, read with getvariable()",
        ),
        (DatabaseSpecific, "CALL", "Run a table function"),
        (
            DatabaseSpecific,
            "CHECKPOINT",
            "Write the log into the database file",
        ),
        (DatabaseSpecific, "VACUUM", "Rebuild statistics"),
        (DatabaseSpecific, "PREPARE", "Name a statement to run later"),
        (DatabaseSpecific, "EXECUTE", "Run a prepared statement"),
        (DatabaseSpecific, "DEALLOCATE", "Drop a prepared statement"),
        (
            DatabaseSpecific,
            "CONNECT",
            "Send statements to a remote DuckDB",
        ),
        (
            DatabaseSpecific,
            "DISCONNECT",
            "Return to the local database",
        ),
        (DatabaseSpecific, "FORMAT", "File format for COPY"),
        (
            DatabaseSpecific,
            "HEADER",
            "Whether a CSV file has a header row",
        ),
        (
            DatabaseSpecific,
            "DELIMITER",
            "Column separator of a CSV file",
        ),
    ];
    plain
        .iter()
        .flat_map(|(category, words)| words.iter().map(|word| KeywordInfo::new(word, *category)))
        .chain(
            described
                .iter()
                .map(|(category, word, text)| KeywordInfo::with_desc(word, *category, text)),
        )
        .collect()
}

static FUNCTIONS: LazyLock<Vec<SqlFunctionInfo>> = LazyLock::new(|| {
    let mut functions: Vec<SqlFunctionInfo> =
        FUNCTIONS_TSV.lines().filter_map(parse_function).collect();
    // Part of the grammar, so the catalog does not list them.
    for (name, category, signature, description) in [
        (
            "CAST",
            FunctionCategory::Conversion,
            "CAST(expression AS type)",
            "Converts a value",
        ),
        (
            "TRY_CAST",
            FunctionCategory::Conversion,
            "TRY_CAST(expression AS type)",
            "Converts a value, or returns NULL when it cannot",
        ),
        (
            "CASE",
            FunctionCategory::Conditional,
            "CASE WHEN condition THEN result ELSE default END",
            "The first result whose condition is true",
        ),
        (
            "COALESCE",
            FunctionCategory::Conditional,
            "COALESCE(value, ...)",
            "The first value that is not NULL",
        ),
        (
            "NULLIF",
            FunctionCategory::Conditional,
            "NULLIF(value, other)",
            "NULL when the two are equal, otherwise the first",
        ),
        (
            "IFNULL",
            FunctionCategory::Conditional,
            "IFNULL(value, default)",
            "The default when the value is NULL",
        ),
        (
            "IF",
            FunctionCategory::Conditional,
            "IF(condition, then, else)",
            "One of two values",
        ),
        (
            "EXTRACT",
            FunctionCategory::DateTime,
            "EXTRACT(part FROM timestamp)",
            "One part of a date or time",
        ),
        (
            "POSITION",
            FunctionCategory::String,
            "POSITION(search IN string)",
            "Where a text starts in another, from 1",
        ),
        (
            "CURRENT_DATE",
            FunctionCategory::DateTime,
            "CURRENT_DATE",
            "Today",
        ),
        (
            "CURRENT_TIME",
            FunctionCategory::DateTime,
            "CURRENT_TIME",
            "The time now",
        ),
        (
            "CURRENT_TIMESTAMP",
            FunctionCategory::DateTime,
            "CURRENT_TIMESTAMP",
            "The date and time now",
        ),
        (
            "UNNEST",
            FunctionCategory::Array,
            "UNNEST(list_or_struct, recursive := false, max_depth := n)",
            "One row for each element of a list, or one column for each field of a struct",
        ),
        (
            "COLUMNS",
            FunctionCategory::Other,
            "COLUMNS('regex')",
            "Every column whose name matches",
        ),
        (
            "GROUPING",
            FunctionCategory::Aggregate,
            "GROUPING(column, ...)",
            "Which columns a grouping set leaves out",
        ),
    ] {
        if !functions.iter().any(|function| function.name == name) {
            functions.push(function(name, category, signature, "", description));
        }
    }
    functions
});

fn parse_function(line: &'static str) -> Option<SqlFunctionInfo> {
    let mut fields = line.split('\t');
    let name = fields.next().filter(|name| !name.is_empty())?;
    let category = match (name, fields.next()?) {
        ("GREATEST" | "LEAST", _) => FunctionCategory::Conditional,
        (_, "aggregate") => FunctionCategory::Aggregate,
        (_, "window") => FunctionCategory::Window,
        (_, "string") => FunctionCategory::String,
        (_, "numeric") => FunctionCategory::Numeric,
        (_, "datetime") => FunctionCategory::DateTime,
        (_, "array") => FunctionCategory::Array,
        (_, "json") => FunctionCategory::Json,
        (_, "table") => FunctionCategory::DatabaseSpecific,
        _ => FunctionCategory::Other,
    };
    Some(function(
        name,
        category,
        fields.next()?,
        fields.next().unwrap_or(""),
        fields.next().unwrap_or(""),
    ))
}

fn function(
    name: &'static str,
    category: FunctionCategory,
    signature: &'static str,
    return_type: &'static str,
    description: &'static str,
) -> SqlFunctionInfo {
    let given = |text: &'static str| (!text.is_empty()).then_some(Cow::Borrowed(text));
    SqlFunctionInfo {
        name: Cow::Borrowed(name),
        category,
        description: given(description),
        signatures: vec![FunctionSignature {
            signature: Cow::Borrowed(signature),
            parameters: Vec::new(),
        }],
        return_type: given(return_type),
    }
}

fn data_types() -> Vec<DataTypeInfo> {
    use DataTypeCategory::{
        Array, Binary, Boolean, Date, DateTime, Decimal, Float, Integer, Json, Other, String, Time,
        Uuid,
    };
    let types: &[(DataTypeCategory, &[(&'static str, &'static str)])] = &[
        (Boolean, &[("BOOLEAN", ""), ("BOOL", "")]),
        (
            Integer,
            &[
                ("TINYINT", "8 bits"),
                ("SMALLINT", "16 bits"),
                ("INTEGER", "32 bits"),
                ("INT", "32 bits"),
                ("BIGINT", "64 bits"),
                ("HUGEINT", "128 bits"),
                ("UTINYINT", "8 bits, unsigned"),
                ("USMALLINT", "16 bits, unsigned"),
                ("UINTEGER", "32 bits, unsigned"),
                ("UBIGINT", "64 bits, unsigned"),
                ("UHUGEINT", "128 bits, unsigned"),
                ("BIGNUM", "Whole number of any size"),
            ],
        ),
        (
            Float,
            &[("REAL", ""), ("FLOAT", "32 bits"), ("DOUBLE", "64 bits")],
        ),
        (
            String,
            &[("VARCHAR", ""), ("TEXT", ""), ("STRING", ""), ("CHAR", "")],
        ),
        (
            Binary,
            &[("BLOB", ""), ("BYTEA", ""), ("BIT", "A string of bits")],
        ),
        (Date, &[("DATE", "")]),
        (
            Time,
            &[
                ("TIME", "Microseconds"),
                ("TIME_NS", "Nanoseconds"),
                ("TIMETZ", "With an offset from UTC"),
            ],
        ),
        (
            DateTime,
            &[
                ("TIMESTAMP", "Microseconds"),
                ("TIMESTAMP_S", "Seconds"),
                ("TIMESTAMP_MS", "Milliseconds"),
                ("TIMESTAMP_NS", "Nanoseconds"),
                (
                    "TIMESTAMPTZ",
                    "A point in time, shown in the session's time zone",
                ),
                ("TIMESTAMPTZ_NS", "A point in time, with nanoseconds"),
                ("TIMESTAMP WITH TIME ZONE", ""),
                ("DATETIME", ""),
                ("INTERVAL", ""),
            ],
        ),
        (Uuid, &[("UUID", "")]),
        (Json, &[("JSON", "Text that must be valid JSON")]),
        (
            Array,
            &[
                ("LIST", "Any number of values of one type"),
                ("ARRAY", "A fixed number of values"),
            ],
        ),
        (
            Other,
            &[
                ("STRUCT", "Named fields"),
                ("MAP", "Keys and values"),
                ("UNION", "One of several types, with a tag"),
                ("ENUM", "One of a fixed list of texts"),
                ("VARIANT", "A value of any type, stored in binary"),
                ("GEOMETRY", "Points, lines and shapes"),
            ],
        ),
    ];
    let mut types: Vec<DataTypeInfo> = types
        .iter()
        .flat_map(|(category, names)| {
            names.iter().map(|(name, description)| DataTypeInfo {
                description: (!description.is_empty()).then_some(Cow::Borrowed(*description)),
                ..DataTypeInfo::new(name, *category)
            })
        })
        .collect();
    for name in ["DECIMAL", "NUMERIC"] {
        let mut decimal = DataTypeInfo::new(name, Decimal).with_length(Some(18), Some(38));
        decimal.accepts_scale = true;
        types.push(decimal);
    }
    types
}
