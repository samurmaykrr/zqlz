//! Terminal output formatting
//!
//! Renders query results, connection lists, schema info, and history in one of
//! several output formats: ASCII/Unicode table (default), JSON, CSV, or TSV.
//! Formatting behaviour is further controlled by [`OutputOptions`].

use std::fmt::Write as _;

use comfy_table::{Cell, Table, presets::UTF8_FULL};
use zqlz_core::json_column_keys;

use crate::OutputFormat;
use crate::ipc::{
    ColumnInfo, ConnectionSummary, FunctionSummary, HistoryEntry, IndexSummary, QueryExecution,
    Row, StatementResult, ViewSummary, cell_text,
};

// ---------------------------------------------------------------------------
// Output options
// ---------------------------------------------------------------------------

/// Rendering modifiers that augment the chosen output format.
#[derive(Debug, Default)]
pub struct OutputOptions {
    /// Suppress column headers in table, CSV, and TSV output.
    pub no_header: bool,
    /// Render each row as vertical `column = value` pairs instead of a grid.
    pub expanded: bool,
    /// Plain pipe-separated (`|`) output with no Unicode box-drawing characters.
    /// Takes precedence over `expanded`.
    pub no_align: bool,
    /// Append an explicit `Time: X ms` line after each statement in all formats.
    pub timing: bool,
    /// Suppress row-count and status footer lines. When combined with `timing`,
    /// only the timing line is emitted (row counts are still suppressed).
    pub quiet: bool,
}

// ---------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------

pub fn print_connections(connections: &[ConnectionSummary]) {
    if connections.is_empty() {
        println!("No saved connections.");
        return;
    }

    let mut table = Table::new();
    table.load_preset(UTF8_FULL);
    table.set_header(["ID", "Name", "Driver", "Host", "Database", "Folder"]);

    for conn in connections {
        let host = if conn.hidden_from_agents {
            "hidden from agents".to_string()
        } else {
            conn.host.clone().unwrap_or_default()
        };
        table.add_row([
            conn.id.to_string(),
            conn.name.clone(),
            conn.driver.clone(),
            host,
            conn.database.clone().unwrap_or_default(),
            conn.folder.clone().unwrap_or_default(),
        ]);
    }

    println!("{table}");
}

pub fn print_connection_detail(conn: &ConnectionSummary) {
    let mut table = Table::new();
    table.load_preset(UTF8_FULL);
    table.set_header(["Field", "Value"]);

    let rows: &[(&str, String)] = &[
        ("ID", conn.id.to_string()),
        ("Name", conn.name.clone()),
        ("Driver", conn.driver.clone()),
        ("Host", conn.host.clone().unwrap_or_default()),
        ("Port", conn.port.clone().unwrap_or_default()),
        ("Database", conn.database.clone().unwrap_or_default()),
        ("File", conn.path.clone().unwrap_or_default()),
        ("Username", conn.username.clone().unwrap_or_default()),
        ("Folder", conn.folder.clone().unwrap_or_default()),
        ("Color", conn.color.clone().unwrap_or_default()),
    ];

    for (field, value) in rows {
        table.add_row([*field, value.as_str()]);
    }

    println!("{table}");
}

// ---------------------------------------------------------------------------
// Query results
// ---------------------------------------------------------------------------

/// What a query run prints, split by stream.
#[derive(Debug, Default)]
pub struct Rendered {
    /// Result data (goes to `--output` when given).
    pub stdout: String,
    /// Notices, and, outside table mode, errors and skipped statements.
    pub stderr: String,
}

/// Render query execution results.
///
/// Table mode keeps errors and skipped statements inline so they stay in order
/// with the results; every other format keeps stdout parseable. Notices
/// (`RAISE NOTICE`, ...) always go to stderr, except in JSON where they are
/// part of each statement object.
pub fn render_query_execution(
    execution: &QueryExecution,
    format: &OutputFormat,
    limit: usize,
    opts: &OutputOptions,
) -> Rendered {
    let mut out = String::new();
    let mut err = String::new();
    let is_table = matches!(format, OutputFormat::Table);
    let is_json = matches!(format, OutputFormat::Json);

    for statement in &execution.statements {
        if statement.skipped || statement.error.is_some() {
            let diagnostics = if is_table { &mut out } else { &mut err };
            write_failure(diagnostics, statement);
            continue;
        }
        if !is_json {
            for warning in &statement.warnings {
                writeln!(err, "{warning}").ok();
            }
        }

        let rows_to_display = if limit == 0 {
            statement.rows.len()
        } else {
            statement.rows.len().min(limit)
        };
        let truncated = rows_to_display < statement.rows.len();

        match format {
            OutputFormat::Table => {
                // DML statement — no result set
                if statement.columns.is_empty() {
                    if !opts.quiet {
                        writeln!(
                            out,
                            "Statement OK. {} row(s) affected. ({} ms)",
                            statement.affected_rows, statement.duration_ms
                        )
                        .ok();
                    }
                    if opts.timing {
                        writeln!(out, "Time: {} ms", statement.duration_ms).ok();
                    }
                    continue;
                }

                if opts.no_align {
                    render_no_align(&mut out, statement, rows_to_display, opts);
                } else if opts.expanded {
                    render_expanded(&mut out, statement, rows_to_display, opts);
                } else {
                    render_table(&mut out, statement, rows_to_display, opts);
                }

                if !opts.quiet {
                    if truncated {
                        writeln!(
                            out,
                            "  ({} rows, showing first {}. Use --limit to change.)",
                            statement.rows.len(),
                            rows_to_display
                        )
                        .ok();
                    } else {
                        writeln!(
                            out,
                            "  {} row(s) ({} ms)",
                            statement.rows.len(),
                            statement.duration_ms
                        )
                        .ok();
                    }
                }

                if opts.timing {
                    writeln!(out, "Time: {} ms", statement.duration_ms).ok();
                }
            }

            // Collected into one array after the loop.
            OutputFormat::Json => {}

            OutputFormat::Csv => {
                if !opts.no_header && !statement.columns.is_empty() {
                    let headers: Vec<&str> =
                        statement.columns.iter().map(|c| c.name.as_str()).collect();
                    writeln!(out, "{}", csv_row(&headers)).ok();
                }
                for row in statement.rows.iter().take(rows_to_display) {
                    let fields: Vec<String> = (0..statement.columns.len())
                        .map(|index| csv_field(typed_cell(row, index).as_deref()))
                        .collect();
                    writeln!(out, "{}", fields.join(",")).ok();
                }
                if opts.timing {
                    // Prefix with `#` so downstream tools can treat it as a comment
                    writeln!(out, "# Time: {} ms", statement.duration_ms).ok();
                }
            }

            OutputFormat::Tsv => {
                if !opts.no_header && !statement.columns.is_empty() {
                    let headers: Vec<String> = statement
                        .columns
                        .iter()
                        .map(|c| tsv_field(Some(&c.name)))
                        .collect();
                    writeln!(out, "{}", headers.join("\t")).ok();
                }
                for row in statement.rows.iter().take(rows_to_display) {
                    let fields: Vec<String> = (0..statement.columns.len())
                        .map(|index| tsv_field(typed_cell(row, index).as_deref()))
                        .collect();
                    writeln!(out, "{}", fields.join("\t")).ok();
                }
                if opts.timing {
                    writeln!(out, "# Time: {} ms", statement.duration_ms).ok();
                }
            }
        }
    }

    if is_json {
        let statements: Vec<serde_json::Value> = execution
            .statements
            .iter()
            .map(|statement| statement_json(statement, limit))
            .collect();
        writeln!(
            out,
            "{}",
            serde_json::to_string_pretty(&statements)
                .unwrap_or_else(|e| format!("{{\"error\": \"{e}\"}}"))
        )
        .ok();
    }

    Rendered {
        stdout: out,
        stderr: err,
    }
}

fn write_failure(out: &mut String, statement: &StatementResult) {
    if let Some(error) = &statement.error {
        writeln!(out, "Error: {error}").ok();
        writeln!(out, "  SQL: {}", statement.sql).ok();
    } else if statement.skipped {
        writeln!(out, "Skipped: {}", sql_one_line(&statement.sql, 80)).ok();
    }
}

/// One statement as a JSON object. `rows` are column-keyed records whose
/// values are the typed cells (SQL NULL is `null`, never the text "NULL").
fn statement_json(statement: &StatementResult, limit: usize) -> serde_json::Value {
    let shown = if limit == 0 {
        statement.rows.len()
    } else {
        statement.rows.len().min(limit)
    };
    let column_keys = json_column_keys(statement.columns.iter().map(|column| column.name.as_str()));
    let rows: Vec<serde_json::Value> = statement
        .rows
        .iter()
        .take(shown)
        .map(|row| {
            let mut record = serde_json::Map::new();
            for (index, key) in column_keys.iter().enumerate() {
                let cell = match row.cells.get(index) {
                    Some(cell) => cell.clone(),
                    None => row.values.get(index).map_or(serde_json::Value::Null, |v| {
                        serde_json::Value::from(v.clone())
                    }),
                };
                record.insert(key.clone(), cell);
            }
            serde_json::Value::Object(record)
        })
        .collect();

    serde_json::json!({
        "sql": statement.sql,
        "columns": statement
            .columns
            .iter()
            .map(|c| serde_json::json!({ "name": c.name, "data_type": c.data_type }))
            .collect::<Vec<_>>(),
        "rows": rows,
        "row_count": statement.rows.len(),
        "affected_rows": statement.affected_rows,
        "duration_ms": statement.duration_ms,
        "warnings": statement.warnings,
        "error": statement.error,
        "skipped": statement.skipped,
    })
}

/// Cell text for CSV/TSV; `None` is SQL NULL. Servers that predate typed
/// cells only send display text, so there NULL cannot be told from "NULL".
fn typed_cell(row: &Row, index: usize) -> Option<String> {
    match row.cells.get(index) {
        Some(serde_json::Value::Null) => None,
        Some(cell) => Some(cell_text(cell)),
        None => row.values.get(index).cloned(),
    }
}

/// CSV field with the usual NULL convention: SQL NULL is an empty unquoted
/// field, so the empty string has to be quoted to stay distinct from it.
fn csv_field(field: Option<&str>) -> String {
    match field {
        None => String::new(),
        Some("") => "\"\"".to_string(),
        Some(text) => csv_row(&[text]),
    }
}

/// TSV field in PostgreSQL COPY text form: NULL is `\N`, and backslash, tab and
/// line breaks are escaped so a value can never split a row or column.
fn tsv_field(field: Option<&str>) -> String {
    let Some(text) = field else {
        return "\\N".to_string();
    };
    text.replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

// ---------------------------------------------------------------------------
// Render helpers (table-format variants)
// ---------------------------------------------------------------------------

/// Render a result set as a Unicode box-drawing table (default table mode).
fn render_table(
    out: &mut String,
    statement: &StatementResult,
    rows_to_display: usize,
    opts: &OutputOptions,
) {
    let mut table = Table::new();
    table.load_preset(UTF8_FULL);

    if !opts.no_header {
        table.set_header(
            statement
                .columns
                .iter()
                .map(|c| Cell::new(&c.name))
                .collect::<Vec<_>>(),
        );
    }

    for row in statement.rows.iter().take(rows_to_display) {
        table.add_row(row.values.iter().map(Cell::new).collect::<Vec<_>>());
    }

    writeln!(out, "{table}").ok();
}

/// Render a result set as vertical `column = value` pairs, one record at a time
/// (analogous to psql's `\x` expanded mode).
fn render_expanded(
    out: &mut String,
    statement: &StatementResult,
    rows_to_display: usize,
    opts: &OutputOptions,
) {
    for (record_idx, row) in statement.rows.iter().take(rows_to_display).enumerate() {
        if !opts.no_header {
            writeln!(out, "-[ RECORD {} ]{}", record_idx + 1, "-".repeat(30)).ok();
        }
        for (col, val) in statement.columns.iter().zip(row.values.iter()) {
            writeln!(out, "{} = {}", col.name, val).ok();
        }
    }
}

/// Render a result set as plain pipe-separated rows with no box-drawing characters.
fn render_no_align(
    out: &mut String,
    statement: &StatementResult,
    rows_to_display: usize,
    opts: &OutputOptions,
) {
    if !opts.no_header && !statement.columns.is_empty() {
        let headers: Vec<&str> = statement.columns.iter().map(|c| c.name.as_str()).collect();
        writeln!(out, "{}", headers.join("|")).ok();
    }
    for row in statement.rows.iter().take(rows_to_display) {
        writeln!(out, "{}", row.values.join("|")).ok();
    }
}

// ---------------------------------------------------------------------------
// Schema: columns
// ---------------------------------------------------------------------------

pub fn print_columns(columns: &[ColumnInfo]) {
    if columns.is_empty() {
        println!("No columns found.");
        return;
    }

    let mut table = Table::new();
    table.load_preset(UTF8_FULL);
    table.set_header(["Column", "Type", "Nullable", "Default", "PK"]);

    for col in columns {
        table.add_row([
            col.name.as_str(),
            col.data_type.as_str(),
            if col.nullable { "YES" } else { "NO" },
            col.default_value.as_deref().unwrap_or(""),
            if col.is_primary_key { "✓" } else { "" },
        ]);
    }

    println!("{table}");
}

pub fn print_views(views: &[ViewSummary]) {
    if views.is_empty() {
        println!("No views found.");
        return;
    }

    let mut table = Table::new();
    table.load_preset(UTF8_FULL);
    table.set_header(["Name", "Schema", "Materialized"]);

    for view in views {
        table.add_row([
            view.name.as_str(),
            view.schema.as_deref().unwrap_or(""),
            if view.is_materialized { "YES" } else { "NO" },
        ]);
    }

    println!("{table}");
}

pub fn print_indexes(indexes: &[IndexSummary]) {
    if indexes.is_empty() {
        println!("No indexes found.");
        return;
    }

    let mut table = Table::new();
    table.load_preset(UTF8_FULL);
    table.set_header(["Name", "Columns", "Unique", "Primary", "Type"]);

    for idx in indexes {
        table.add_row([
            idx.name.as_str(),
            idx.columns.join(", ").as_str(),
            if idx.is_unique { "YES" } else { "NO" },
            if idx.is_primary { "YES" } else { "NO" },
            idx.index_type.as_str(),
        ]);
    }

    println!("{table}");
}

pub fn print_functions(functions: &[FunctionSummary]) {
    if functions.is_empty() {
        println!("No functions found.");
        return;
    }

    let mut table = Table::new();
    table.load_preset(UTF8_FULL);
    table.set_header(["Name", "Schema", "Language", "Returns"]);

    for func in functions {
        table.add_row([
            func.name.as_str(),
            func.schema.as_deref().unwrap_or(""),
            func.language.as_str(),
            func.return_type.as_str(),
        ]);
    }

    println!("{table}");
}

// ---------------------------------------------------------------------------
// History
// ---------------------------------------------------------------------------

pub fn print_history(entries: &[HistoryEntry], format: &OutputFormat) {
    print!("{}", render_history(entries, format));
}

fn render_history(entries: &[HistoryEntry], format: &OutputFormat) -> String {
    let mut out = String::new();

    match format {
        OutputFormat::Table => {
            if entries.is_empty() {
                writeln!(out, "No history entries.").ok();
                return out;
            }

            let mut table = Table::new();
            table.load_preset(UTF8_FULL);
            table.set_header(["Time", "Duration (ms)", "Rows", "Status", "Source", "SQL"]);

            for entry in entries {
                let status = if entry.success { "OK" } else { "ERR" };
                let row_count = entry
                    .row_count
                    .map(|count| count.to_string())
                    .unwrap_or_default();
                let sql_preview = sql_one_line(&entry.sql, 80);
                table.add_row([
                    entry
                        .executed_at
                        .format("%Y-%m-%d %H:%M:%S")
                        .to_string()
                        .as_str(),
                    entry.duration_ms.to_string().as_str(),
                    row_count.as_str(),
                    status,
                    entry.source.as_deref().unwrap_or(""),
                    sql_preview.as_str(),
                ]);
            }

            writeln!(out, "{table}").ok();
        }

        OutputFormat::Json => {
            let records: Vec<serde_json::Value> = entries
                .iter()
                .map(|entry| {
                    serde_json::json!({
                        "id": entry.id.to_string(),
                        "sql": entry.sql,
                        "connection_id": entry.connection_id.map(|id| id.to_string()),
                        "executed_at": entry.executed_at.to_rfc3339(),
                        "duration_ms": entry.duration_ms,
                        "row_count": entry.row_count,
                        "success": entry.success,
                        "error": entry.error,
                        "source": entry.source,
                    })
                })
                .collect();

            writeln!(
                out,
                "{}",
                serde_json::to_string_pretty(&records)
                    .unwrap_or_else(|error| format!("{{\"error\": \"{error}\"}}"))
            )
            .ok();
        }

        OutputFormat::Csv => {
            writeln!(
                out,
                "id,sql,connection_id,executed_at,duration_ms,row_count,success,error,source"
            )
            .ok();
            for entry in entries {
                writeln!(
                    out,
                    "{}",
                    csv_row(&[
                        &entry.id.to_string(),
                        &entry.sql,
                        &entry
                            .connection_id
                            .map(|id| id.to_string())
                            .unwrap_or_default(),
                        &entry.executed_at.to_rfc3339(),
                        &entry.duration_ms.to_string(),
                        &entry
                            .row_count
                            .map(|count| count.to_string())
                            .unwrap_or_default(),
                        if entry.success { "true" } else { "false" },
                        entry.error.as_deref().unwrap_or(""),
                        entry.source.as_deref().unwrap_or(""),
                    ])
                )
                .ok();
            }
        }

        OutputFormat::Tsv => {
            writeln!(
                out,
                "id\tsql\tconnection_id\texecuted_at\tduration_ms\trow_count\tsuccess\terror\tsource"
            )
            .ok();
            for entry in entries {
                writeln!(
                    out,
                    "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                    entry.id,
                    tsv_field(Some(&entry.sql)),
                    entry
                        .connection_id
                        .map(|id| id.to_string())
                        .unwrap_or_default(),
                    entry.executed_at.to_rfc3339(),
                    entry.duration_ms,
                    entry
                        .row_count
                        .map(|count| count.to_string())
                        .unwrap_or_default(),
                    entry.success,
                    tsv_field(Some(entry.error.as_deref().unwrap_or(""))),
                    tsv_field(Some(entry.source.as_deref().unwrap_or(""))),
                )
                .ok();
            }
        }
    }

    out
}

/// Print full details for a single history entry, including the complete SQL.
///
/// Used by `history show <id>` to display the untruncated query text alongside
/// all available metadata in a human-readable key/value layout.
pub fn print_history_entry(entry: &HistoryEntry) {
    let status = if entry.success { "OK" } else { "ERR" };
    println!("ID:           {}", entry.id);
    println!(
        "Executed at:  {}",
        entry.executed_at.format("%Y-%m-%d %H:%M:%S UTC")
    );
    println!("Duration:     {} ms", entry.duration_ms);
    println!("Status:       {}", status);
    if let Some(rows) = entry.row_count {
        println!("Rows:         {}", rows);
    }
    if let Some(conn_id) = entry.connection_id {
        println!("Connection:   {}", conn_id);
    }
    if let Some(source) = &entry.source {
        println!("Source:       {}", source);
    }
    if let Some(err) = &entry.error {
        println!("Error:        {}", err);
    }
    println!();
    println!("{}", entry.sql);
}

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

/// Collapse all whitespace runs (including newlines and tabs) in `sql` to
/// single spaces, then truncate to `max_chars`, appending "…" when cut.
///
/// Used for single-line SQL previews in table cells so that multiline queries
/// don't expand the row height.
fn sql_one_line(sql: &str, max_chars: usize) -> String {
    let flat: String = sql.split_whitespace().collect::<Vec<_>>().join(" ");

    if flat.chars().count() <= max_chars {
        return flat;
    }

    let cutoff = flat
        .char_indices()
        .nth(max_chars.saturating_sub(1))
        .map(|(i, _)| i)
        .unwrap_or(flat.len());
    format!("{}…", &flat[..cutoff])
}

/// Encode a row as a CSV line (RFC 4180: fields containing commas, quotes or
/// newlines are wrapped in double-quotes with internal quotes doubled).
fn csv_row(fields: &[&str]) -> String {
    fields
        .iter()
        .map(|field| {
            if field.contains([',', '"', '\n', '\r']) {
                format!("\"{}\"", field.replace('"', "\"\""))
            } else {
                (*field).to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc::ColumnMeta;
    use serde_json::json;

    fn statement(rows: Vec<Vec<serde_json::Value>>) -> StatementResult {
        StatementResult {
            sql: "SELECT a, b".into(),
            duration_ms: 1,
            columns: ["a", "b"]
                .iter()
                .map(|name| ColumnMeta {
                    name: name.to_string(),
                    data_type: "text".into(),
                })
                .collect(),
            rows: rows
                .into_iter()
                .map(|cells| {
                    let mut row = Row {
                        values: Vec::new(),
                        cells,
                    };
                    row.normalize();
                    row
                })
                .collect(),
            affected_rows: 0,
            error: None,
            warnings: Vec::new(),
            skipped: false,
        }
    }

    fn execution(statements: Vec<StatementResult>) -> QueryExecution {
        QueryExecution {
            sql: String::new(),
            duration_ms: 0,
            statements,
        }
    }

    fn render(execution: &QueryExecution, format: OutputFormat) -> Rendered {
        render_query_execution(execution, &format, 0, &OutputOptions::default())
    }

    fn null_vs_text() -> QueryExecution {
        execution(vec![statement(vec![
            vec![json!(null), json!("NULL")],
            vec![json!(""), json!(7)],
        ])])
    }

    #[test]
    fn json_keeps_sql_null_distinct_from_the_text_null() {
        let rendered = render(&null_vs_text(), OutputFormat::Json);
        let parsed: serde_json::Value = serde_json::from_str(&rendered.stdout).unwrap();
        assert_eq!(parsed[0]["rows"][0], json!({"a": null, "b": "NULL"}));
        assert_eq!(parsed[0]["rows"][1], json!({"a": "", "b": 7}));
        assert_eq!(parsed[0]["skipped"], json!(false));
    }

    #[test]
    fn json_preserves_duplicate_column_values() {
        for (names, expected) in [
            (&["x", "x"][..], json!({"x": 1, "x_2": 2})),
            (&["x", "x", "x"][..], json!({"x": 1, "x_2": 2, "x_3": 3})),
            (&["x", "x", "x_2"][..], json!({"x": 1, "x_3": 2, "x_2": 3})),
        ] {
            let mut result = statement(Vec::new());
            result.columns = names
                .iter()
                .map(|&name| ColumnMeta {
                    name: name.into(),
                    data_type: "integer".into(),
                })
                .collect();

            let original_columns: Vec<_> = names
                .iter()
                .map(|name| json!({"name": name, "data_type": "integer"}))
                .collect();
            let empty = statement_json(&result, 0);
            assert_eq!(empty["rows"], json!([]));
            assert_eq!(empty["columns"], json!(original_columns));

            result.rows.push(Row {
                values: Vec::new(),
                cells: (1..=names.len()).map(|cell| json!(cell)).collect(),
            });
            let rendered = render(&execution(vec![result]), OutputFormat::Json);
            let parsed: serde_json::Value =
                serde_json::from_str(&rendered.stdout).expect("valid JSON output");
            assert_eq!(parsed[0]["rows"], json!([expected]), "{names:?}");
            assert_eq!(parsed[0]["columns"], json!(original_columns));
        }
    }

    #[test]
    fn csv_and_tsv_keep_sql_null_distinct_from_the_text_null_and_empty() {
        let csv = render(&null_vs_text(), OutputFormat::Csv).stdout;
        assert_eq!(csv, "a,b\n,NULL\n\"\",7\n");

        let tsv = render(&null_vs_text(), OutputFormat::Tsv).stdout;
        assert_eq!(tsv, "a\tb\n\\N\tNULL\n\t7\n");
    }

    #[test]
    fn tsv_escapes_values_that_would_split_rows_or_columns() {
        let execution = execution(vec![statement(vec![vec![
            json!("x\ty"),
            json!("l1\nl2\\"),
        ]])]);
        let tsv = render(&execution, OutputFormat::Tsv).stdout;
        assert_eq!(tsv, "a\tb\nx\\ty\tl1\\nl2\\\\\n");
    }

    #[test]
    fn old_servers_without_typed_cells_still_render() {
        let mut old = statement(Vec::new());
        old.rows.push(Row {
            values: vec!["1".into(), "NULL".into()],
            cells: Vec::new(),
        });
        let csv = render(&execution(vec![old]), OutputFormat::Csv).stdout;
        assert_eq!(csv, "a,b\n1,NULL\n");
    }

    #[test]
    fn notices_go_to_stderr_in_table_and_csv_but_into_json() {
        let mut noisy = statement(vec![vec![json!(1), json!(2)]]);
        noisy.warnings = vec!["NOTICE: hi".into()];
        let run = execution(vec![noisy]);

        for format in [OutputFormat::Table, OutputFormat::Csv, OutputFormat::Tsv] {
            let rendered = render(&run, format);
            assert_eq!(rendered.stderr, "NOTICE: hi\n");
            assert!(!rendered.stdout.contains("NOTICE"));
        }

        let rendered = render(&run, OutputFormat::Json);
        assert!(rendered.stderr.is_empty());
        let parsed: serde_json::Value = serde_json::from_str(&rendered.stdout).unwrap();
        assert_eq!(parsed[0]["warnings"], json!(["NOTICE: hi"]));
    }

    fn failed_then_skipped() -> QueryExecution {
        let mut failed = statement(Vec::new());
        failed.sql = "SELECT boom".into();
        failed.error = Some("boom".into());
        let mut skipped = statement(Vec::new());
        skipped.sql = "SELECT 2".into();
        skipped.skipped = true;
        execution(vec![failed, skipped])
    }

    #[test]
    fn table_mode_shows_errors_and_skipped_statements_in_order() {
        let rendered = render(&failed_then_skipped(), OutputFormat::Table);
        assert_eq!(
            rendered.stdout,
            "Error: boom\n  SQL: SELECT boom\nSkipped: SELECT 2\n"
        );
    }

    #[test]
    fn json_marks_skipped_and_failed_statements_and_csv_keeps_stdout_clean() {
        let rendered = render(&failed_then_skipped(), OutputFormat::Json);
        let parsed: serde_json::Value = serde_json::from_str(&rendered.stdout).unwrap();
        assert_eq!(parsed[0]["error"], json!("boom"));
        assert_eq!(parsed[0]["skipped"], json!(false));
        assert_eq!(parsed[1]["skipped"], json!(true));
        assert_eq!(parsed[1]["error"], json!(null));

        let rendered = render(&failed_then_skipped(), OutputFormat::Csv);
        assert!(rendered.stdout.is_empty());
        assert!(
            rendered.stderr.contains("Error: boom")
                && rendered.stderr.contains("Skipped: SELECT 2")
        );
    }

    #[test]
    fn empty_history_renders_structured_formats_without_prose() {
        let json_output = render_history(&[], &OutputFormat::Json);
        let parsed: serde_json::Value = serde_json::from_str(&json_output).unwrap();
        assert_eq!(parsed, json!([]));

        assert_eq!(
            render_history(&[], &OutputFormat::Csv),
            "id,sql,connection_id,executed_at,duration_ms,row_count,success,error,source\n"
        );
        assert_eq!(
            render_history(&[], &OutputFormat::Tsv),
            "id\tsql\tconnection_id\texecuted_at\tduration_ms\trow_count\tsuccess\terror\tsource\n"
        );
        assert_eq!(
            render_history(&[], &OutputFormat::Table),
            "No history entries.\n"
        );
    }
}
