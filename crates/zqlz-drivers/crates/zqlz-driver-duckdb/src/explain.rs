//! Reads `EXPLAIN (FORMAT json)` and `EXPLAIN (ANALYZE, FORMAT json)` into the shared plan tree.

use serde_json::{Map, Value as Json};
use zqlz_analyzer::explain::{ActualTime, JoinType, NodeType, PlanNode, QueryPlan};
use zqlz_core::QueryResult;

pub fn parse_duckdb_explain_result(result: &QueryResult) -> Option<QueryPlan> {
    result.rows.iter().find_map(|row| {
        let text = row.get_by_name("explain_value")?.as_str()?;
        parse_plan(&serde_json::from_str(text).ok()?)
    })
}

fn parse_plan(plan: &Json) -> Option<QueryPlan> {
    // A plan is a list of roots; a plan with timings wraps the list with totals for the query.
    let roots = plan
        .as_array()
        .or_else(|| plan.get("operator")?.as_array())?;
    let mut root = roots.iter().find_map(Json::as_object)?;
    // The operators that collect the result and run EXPLAIN itself say nothing about the query.
    while matches!(name(root), "RESULT_COLLECTOR" | "EXPLAIN_ANALYZE" | "QUERY") {
        root = children(root).next()?;
    }

    let mut query_plan = QueryPlan::new(node(root));
    let seconds = |section: &str| {
        plan.get(section)?
            .get("total_time")?
            .as_f64()
            .map(|seconds| seconds * 1000.0)
    };
    query_plan.planning_time_ms = seconds("planner");
    query_plan.execution_time_ms = seconds("query");
    Some(query_plan)
}

fn name(operator: &Map<String, Json>) -> &str {
    operator
        .get("name")
        .and_then(Json::as_str)
        .unwrap_or_default()
        .trim()
}

fn children(operator: &Map<String, Json>) -> impl Iterator<Item = &Map<String, Json>> {
    operator
        .get("children")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(Json::as_object)
}

fn node(operator: &Map<String, Json>) -> PlanNode {
    let name = name(operator);
    let mut node = PlanNode::new(node_type(name));
    node.description = Some(name.to_string());

    let info = operator.get("extra_info").and_then(Json::as_object);
    for (key, value) in info.into_iter().flatten() {
        match key.as_str() {
            "Table" => {
                let mut path = crate::names::split_path(&text(value));
                node.relation = path.pop();
                node.schema = path.pop();
            }
            "Function" => node.alias = Some(text(value)),
            "Estimated Cardinality" => {
                node.rows = text(value).trim_start_matches('~').trim().parse().ok();
            }
            "Filters" | "Expression" => node.filter = Some(text(value)),
            "Join Type" => node.join_type = join_type(&text(value)),
            "Conditions" => node.join_cond = Some(text(value)),
            "Groups" => node.group_keys = list(value),
            "Order By" => node.sort_keys = list(value),
            "Projections" => node.output = list(value),
            "Index" => node.index_name = Some(text(value)),
            _ => {
                if key == "Type" && text(value) == "Index Scan" {
                    node.node_type = NodeType::IndexScan;
                }
                node.extra.insert(key.clone(), value.clone());
            }
        }
    }
    // Present only when the statement ran. The time is the operator's own, over all threads.
    if let Some(seconds) = operator.get("timing").and_then(Json::as_f64) {
        node.actual_time_ms = Some(ActualTime::new(0.0, seconds * 1000.0));
        node.actual_rows = operator.get("intermediate_rows").and_then(Json::as_u64);
    }
    for key in [
        "rows_scanned",
        "row_groups_scanned",
        "total_row_groups_to_scan",
    ] {
        if let Some(value) = operator.get(key) {
            node.extra.insert(key.to_string(), value.clone());
        }
    }
    node.children = children(operator).map(self::node).collect();
    node
}

fn text(value: &Json) -> String {
    match value {
        Json::String(text) => text.clone(),
        Json::Array(items) => items.iter().map(text).collect::<Vec<_>>().join(", "),
        other => other.to_string(),
    }
}

fn list(value: &Json) -> Vec<String> {
    match value {
        Json::Array(items) => items.iter().map(text).collect(),
        value => text(value).lines().map(ToString::to_string).collect(),
    }
}

fn node_type(name: &str) -> NodeType {
    match name {
        "INDEX_SCAN" => NodeType::IndexScan,
        "CTE_SCAN" => NodeType::CteScan,
        "REC_CTE_SCAN" => NodeType::WorkTableScan,
        "COLUMN_DATA_SCAN" | "DUMMY_SCAN" | "EMPTY_RESULT" | "EXPRESSION_SCAN" => {
            NodeType::ValuesScan
        }
        "DELIM_SCAN" => NodeType::SubqueryScan,
        "SEQ_SCAN" | "TABLE_SCAN" => NodeType::SeqScan,
        "HASH_JOIN" | "RIGHT_DELIM_JOIN" | "LEFT_DELIM_JOIN" => NodeType::HashJoin,
        "PIECEWISE_MERGE_JOIN" | "IE_JOIN" | "ASOF_JOIN" => NodeType::MergeJoin,
        "NESTED_LOOP_JOIN" | "BLOCKWISE_NL_JOIN" | "CROSS_PRODUCT" | "POSITIONAL_JOIN" => {
            NodeType::NestedLoop
        }
        "HASH_GROUP_BY" | "PERFECT_HASH_GROUP_BY" => NodeType::HashAggregate,
        "PARTITIONED_AGGREGATE" => NodeType::GroupAggregate,
        "UNGROUPED_AGGREGATE" | "SIMPLE_AGGREGATE" => NodeType::Aggregate,
        "WINDOW" | "STREAMING_WINDOW" => NodeType::WindowAgg,
        "ORDER_BY" | "TOP_N" => NodeType::Sort,
        "LIMIT" | "LIMIT_PERCENT" | "STREAMING_LIMIT" => NodeType::Limit,
        "FILTER" => NodeType::Filter,
        "PROJECTION" => NodeType::Result,
        "UNNEST" | "INOUT_FUNCTION" => NodeType::ProjectSet,
        "UNION" => NodeType::Append,
        "REC_CTE" | "REC_KEY_CTE" => NodeType::RecursiveUnion,
        "CTE" => NodeType::Cte,
        "INSERT" | "BATCH_INSERT" => NodeType::Insert,
        "UPDATE" => NodeType::Update,
        "DELETE" => NodeType::Delete,
        "MERGE_INTO" => NodeType::ModifyTable,
        // Any other scan is a table function: READ_PARQUET, READ_CSV, POSTGRES_SCAN, RANGE.
        name if name.starts_with("READ_")
            || name.ends_with("_SCAN")
            || matches!(name, "RANGE" | "GENERATE_SERIES" | "GLOB") =>
        {
            NodeType::FunctionScan
        }
        _ => NodeType::Unknown,
    }
}

fn join_type(name: &str) -> Option<JoinType> {
    match name {
        "INNER" => Some(JoinType::Inner),
        "LEFT" => Some(JoinType::Left),
        "RIGHT" => Some(JoinType::Right),
        "OUTER" | "FULL" => Some(JoinType::Full),
        "SEMI" | "RIGHT_SEMI" => Some(JoinType::Semi),
        "ANTI" | "RIGHT_ANTI" => Some(JoinType::Anti),
        _ => None,
    }
}
