//! `PropValue` 映射：shm-store 标量 `PropValue` ↔ overgraph `PropValue`。
//!
//! - **写方向**（`props_to_overgraph`）：`Null` 剔除（对齐 Python `_locked_upsert_node` 剔 None）。
//! - **读方向**（`props_from_overgraph`）：标量原样；`UInt` 超 i64 上限 → `Float` 兜底；
//!   非标量（`Bytes`/`Array`/`Map`）跳过——shm-store `PropValue` 冻结为标量（漂移 D7，
//!   不做 list/dict 侧车、不做 JSON-string 化）。

use std::collections::BTreeMap;

use overgraph::PropValue as OgProp;
use shm_store::{PropValue, Props};

/// shm-store `Props` → overgraph props（`Null` 剔除）。
pub fn props_to_overgraph(props: &Props) -> BTreeMap<String, OgProp> {
    props
        .iter()
        .filter_map(|(k, v)| prop_to_overgraph(v).map(|p| (k.clone(), p)))
        .collect()
}

fn prop_to_overgraph(v: &PropValue) -> Option<OgProp> {
    match v {
        PropValue::Str(s) => Some(OgProp::String(s.clone())),
        PropValue::Int(i) => Some(OgProp::Int(*i)),
        PropValue::Float(f) => Some(OgProp::Float(*f)),
        PropValue::Bool(b) => Some(OgProp::Bool(*b)),
        PropValue::Null => None, // 剔 None
    }
}

/// overgraph props → shm-store `Props`（非标量跳过）。
pub fn props_from_overgraph(props: &BTreeMap<String, OgProp>) -> Props {
    props
        .iter()
        .filter_map(|(k, v)| prop_from_overgraph(v).map(|p| (k.clone(), p)))
        .collect()
}

fn prop_from_overgraph(v: &OgProp) -> Option<PropValue> {
    match v {
        OgProp::Null => Some(PropValue::Null),
        OgProp::Bool(b) => Some(PropValue::Bool(*b)),
        OgProp::Int(i) => Some(PropValue::Int(*i)),
        OgProp::UInt(u) => Some(if *u <= i64::MAX as u64 {
            PropValue::Int(*u as i64)
        } else {
            PropValue::Float(*u as f64)
        }),
        OgProp::Float(f) => Some(PropValue::Float(*f)),
        OgProp::String(s) => Some(PropValue::Str(s.clone())),
        // 非标量（Bytes/Array/Map）→ shm-store 无对应变体，跳过（漂移 D7）。
        OgProp::Bytes(_) | OgProp::Array(_) | OgProp::Map(_) => None,
    }
}
