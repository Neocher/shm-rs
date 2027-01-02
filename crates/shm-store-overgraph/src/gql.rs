//! 只读 GQL 执行：JSON 参数进、JSON 行出，引擎类型不外泄。

use std::collections::BTreeMap;

use overgraph::{
    EngineError, GqlEdge, GqlExecutionMode, GqlExecutionOptions, GqlNode, GqlParamValue, GqlValue,
};
use serde_json::{Map, Value, json};

use crate::store::OverGraphStore;

/// 单次查询最多返回的行数。
pub const QUERY_MAX_ROWS: usize = 1000;

const WORK_LIMIT: usize = 20_000;

/// 一次只读查询的结果。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryRows {
    pub rows: Vec<Map<String, Value>>,
    /// 还有更多行没返回（撞到 [`QUERY_MAX_ROWS`]）。
    pub truncated: bool,
}

/// 查询失败：请求本身不被接受（语法、参数、超限），或存储不可用。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryError {
    Rejected(String),
    Store(String),
}

impl OverGraphStore {
    /// 以 `ReadOnly` 模式执行 GQL；引擎会拒绝任何写语句。
    pub fn query_read_only(
        &self,
        query: &str,
        params: &Map<String, Value>,
    ) -> Result<QueryRows, QueryError> {
        let params: BTreeMap<String, GqlParamValue> = params
            .iter()
            .map(|(k, v)| (k.clone(), to_param(v)))
            .collect();
        let result = self
            .db_ref()
            .map_err(|e| QueryError::Store(e.to_string()))?
            .execute_gql(query, &params, &read_options())
            .map_err(classify)?;
        let rows = result
            .rows
            .into_iter()
            .map(|row| {
                result
                    .columns
                    .iter()
                    .cloned()
                    .zip(row.values.iter().map(to_json))
                    .collect()
            })
            .collect();
        Ok(QueryRows {
            rows,
            truncated: result.next_cursor.is_some(),
        })
    }
}

fn read_options() -> GqlExecutionOptions {
    GqlExecutionOptions {
        mode: GqlExecutionMode::ReadOnly,
        allow_full_scan: true,
        max_rows: QUERY_MAX_ROWS,
        max_pipeline_rows: WORK_LIMIT,
        max_groups: WORK_LIMIT,
        max_collect_items: WORK_LIMIT,
        max_intermediate_bindings: WORK_LIMIT,
        max_frontier: WORK_LIMIT,
        max_order_materialization: WORK_LIMIT,
        max_paths_per_start: 1024,
        max_subquery_invocations: 1024,
        max_shortest_path_pairs: 1024,
        max_path_hops: 8,
        max_query_bytes: 64 * 1024,
        max_param_bytes: 256 * 1024,
        max_literal_items: 1000,
        include_vectors: false,
        ..GqlExecutionOptions::default()
    }
}

fn classify(e: EngineError) -> QueryError {
    match e {
        EngineError::GqlParse { .. }
        | EngineError::GqlUnsupported { .. }
        | EngineError::GqlSemantic { .. }
        | EngineError::GqlParameter { .. }
        | EngineError::ResourceLimit { .. }
        | EngineError::InvalidCursor { .. }
        | EngineError::InvalidOperation(_) => QueryError::Rejected(e.to_string()),
        other => QueryError::Store(other.to_string()),
    }
}

fn to_param(v: &Value) -> GqlParamValue {
    match v {
        Value::Null => GqlParamValue::Null,
        Value::Bool(b) => GqlParamValue::Bool(*b),
        Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => GqlParamValue::Int(i),
            (None, Some(u)) => GqlParamValue::UInt(u),
            _ => GqlParamValue::Float(n.as_f64().unwrap_or(f64::NAN)),
        },
        Value::String(s) => GqlParamValue::String(s.clone()),
        Value::Array(items) => GqlParamValue::List(items.iter().map(to_param).collect()),
        Value::Object(m) => {
            GqlParamValue::Map(m.iter().map(|(k, v)| (k.clone(), to_param(v))).collect())
        }
    }
}

fn to_json(v: &GqlValue) -> Value {
    match v {
        GqlValue::Null => Value::Null,
        GqlValue::Bool(b) => json!(b),
        GqlValue::Int(i) => json!(i),
        GqlValue::UInt(u) => json!(u),
        GqlValue::Float(f) => json!(f),
        GqlValue::String(s) => json!(s),
        GqlValue::Bytes(b) => json!(b.iter().map(|x| format!("{x:02x}")).collect::<String>()),
        GqlValue::List(items) => Value::Array(items.iter().map(to_json).collect()),
        GqlValue::Map(m) => map_json(m),
        GqlValue::Node(n) => node_json(n),
        GqlValue::Edge(e) => edge_json(e),
        GqlValue::Path(p) => json!({
            "node_ids": p.node_ids,
            "edge_ids": p.edge_ids,
            "nodes": p.nodes.as_ref().map(|ns| ns.iter().map(node_json).collect::<Vec<_>>()),
            "edges": p.edges.as_ref().map(|es| es.iter().map(edge_json).collect::<Vec<_>>()),
        }),
    }
}

fn map_json(m: &BTreeMap<String, GqlValue>) -> Value {
    Value::Object(m.iter().map(|(k, v)| (k.clone(), to_json(v))).collect())
}

fn node_json(n: &GqlNode) -> Value {
    json!({
        "id": n.id,
        "labels": n.labels,
        "key": n.key,
        "props": n.props.as_ref().map(map_json),
        "weight": n.weight,
        "created_at": n.created_at,
        "updated_at": n.updated_at,
    })
}

fn edge_json(e: &GqlEdge) -> Value {
    json!({
        "id": e.id,
        "from": e.from,
        "to": e.to,
        "label": e.label,
        "props": e.props.as_ref().map(map_json),
        "weight": e.weight,
        "created_at": e.created_at,
        "updated_at": e.updated_at,
        "valid_from": e.valid_from,
        "valid_to": e.valid_to,
    })
}
