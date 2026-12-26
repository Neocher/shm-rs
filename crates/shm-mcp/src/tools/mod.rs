//! 工具注册表类型 + 三套聚合（v1 gateway 4 / v2 6 / 本机 4）。

pub mod local;
pub mod v1;
pub mod v2;

use serde_json::{Map, Value, json};

/// 参数类型（映射到 JSON Schema `type`）。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ParamType {
    Str,
    Int,
    Bool,
    Num,
    Object,
    Null,
}

/// 单个参数：`default == None` 表示必填（无默认值）；`Some(v)` 表示可选且默认 `v`
/// （含 `Some(Value::Null)` 表示默认 null）。
#[derive(Clone, Debug)]
pub struct ParamSpec {
    pub name: &'static str,
    pub ty: ParamType,
    pub default: Option<Value>,
}

/// 工具描述（注册表条目）。
#[derive(Clone, Debug)]
pub struct ToolSpec {
    pub name: &'static str,
    pub description: &'static str,
    pub params: Vec<ParamSpec>,
}

impl ToolSpec {
    /// `inputSchema`：`{"type":"object","properties":{...},"required":[...]}`。
    /// `required` = 无默认值的参数；`default` 按签名原值写入。
    pub fn input_schema(&self) -> Value {
        let mut props = Map::new();
        let mut required = Vec::new();
        for p in &self.params {
            let mut prop = Map::new();
            prop.insert("type".to_string(), json!(type_name(p.ty)));
            if let Some(d) = &p.default {
                prop.insert("default".to_string(), d.clone());
            } else {
                required.push(Value::String(p.name.to_string()));
            }
            props.insert(p.name.to_string(), Value::Object(prop));
        }
        json!({
            "type": "object",
            "properties": props,
            "required": required,
        })
    }

    /// `tools/list` 条目。
    pub fn to_list_entry(&self) -> Value {
        json!({
            "name": self.name,
            "description": self.description,
            "inputSchema": self.input_schema(),
        })
    }

    /// 参数是否必填（无默认值）。
    pub fn is_required(&self, name: &str) -> bool {
        self.params
            .iter()
            .find(|p| p.name == name)
            .is_some_and(|p| p.default.is_none())
    }
}

fn type_name(t: ParamType) -> &'static str {
    match t {
        ParamType::Str => "string",
        ParamType::Int => "integer",
        ParamType::Bool => "boolean",
        ParamType::Num => "number",
        ParamType::Object => "object",
        ParamType::Null => "null",
    }
}

/// 必填参数（无默认值）。
pub fn param(name: &'static str, ty: ParamType) -> ParamSpec {
    ParamSpec {
        name,
        ty,
        default: None,
    }
}

/// 可选参数（带默认值）。
pub fn param_def(name: &'static str, ty: ParamType, default: Value) -> ParamSpec {
    ParamSpec {
        name,
        ty,
        default: Some(default),
    }
}
