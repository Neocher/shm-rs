//! 写路径事实抽取（LLM 路）：对齐 Python `core/fact_extract.py::extract_facts_llm`。
//!
//! 语义（逐条对齐真值）：
//! - `content` 为空或字符数 `< 80` → `[]`（**不发起任何网络调用**）。
//! - 无 key / 超时 / transport 异常 / 非法 JSON / 字段缺失 → `[]`（**永不 Err、永不 panic**）。
//! - 顶层 dict 时取 `facts` / `result` 数组；每项 `subject`/`predicate`/`object` 必须为
//!   非空 `str`（`strip` 后），`valid_time` 非 `str` 缺省 `""`；`strip` 后入列，最多 10 条。
//! - 规则路（`extract_facts_cjk_rules`）不在本 crate 范围；去重编排由 `dedup_facts` 提供。

use std::collections::BTreeSet;

use crate::DeepSeekClient;
use crate::transport::{LlmTransport, Message};

/// 单次抽取的事实上限（Python `_MAX_FACTS`）。
pub const MAX_FACTS: usize = 10;
/// 短文本门槛（Python `len(content) < 80`）。
pub const MIN_CONTENT_CHARS: usize = 80;
/// LLM 抽取提示词（对齐 Python `_FACT_PROMPT`）。
const FACT_PROMPT: &str = "你是记忆事实抽取器。从给定文本中抽取显式事实三元组，只输出 JSON 数组，\
每个元素形如 {\"subject\": \"主语\", \"predicate\": \"谓词\", \"object\": \"宾语\", \
\"valid_time\": \"时间(可选)\"}。最多 10 条，无事实则输出 []。\
不要输出任何 JSON 数组以外的内容。\n\n文本：\n";

/// 一条抽取出的事实三元组。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fact {
    pub subject: String,
    pub predicate: String,
    pub object: String,
    pub valid_time: String,
}

impl<T: LlmTransport> DeepSeekClient<T> {
    /// 用 LLM 从 `content` 抽取事实三元组（永不 Err、永不 panic）。
    pub fn extract_facts(&self, content: &str) -> Vec<Fact> {
        if content.is_empty() || content.chars().count() < MIN_CONTENT_CHARS {
            return Vec::new();
        }
        let messages = vec![Message::new("user", format!("{FACT_PROMPT}{content}"))];
        match self.chat_with_timeout(&messages, 0.0, 1024, None, crate::WRITE_TIMEOUT_SECS) {
            Ok(raw) => parse_facts(&raw),
            Err(_) => Vec::new(),
        }
    }
}

/// 解析 LLM 返回的事实 JSON（失败/形状不符/空 → `[]`）。
pub fn parse_facts(raw: &str) -> Vec<Fact> {
    if raw.is_empty() {
        return Vec::new();
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Vec::new();
    };
    let items = match value {
        serde_json::Value::Array(arr) => arr,
        serde_json::Value::Object(obj) => {
            let found = ["facts", "result"]
                .iter()
                .find_map(|k| obj.get(*k).and_then(|v| v.as_array()).cloned());
            match found {
                Some(arr) => arr,
                None => return Vec::new(),
            }
        }
        _ => return Vec::new(),
    };
    let mut out = Vec::new();
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let (Some(subject), Some(predicate), Some(object)) = (
            obj.get("subject").and_then(|v| v.as_str()),
            obj.get("predicate").and_then(|v| v.as_str()),
            obj.get("object").and_then(|v| v.as_str()),
        ) else {
            continue;
        };
        if subject.trim().is_empty() || predicate.trim().is_empty() || object.trim().is_empty() {
            continue;
        }
        let valid_time = obj
            .get("valid_time")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        out.push(Fact {
            subject: subject.trim().to_string(),
            predicate: predicate.trim().to_string(),
            object: object.trim().to_string(),
            valid_time,
        });
        if out.len() >= MAX_FACTS {
            break;
        }
    }
    out
}

/// 按 `(subject, predicate, object)` 小写去重（保留首次出现，≤10 条）。
pub fn dedup_facts(facts: &[Fact]) -> Vec<Fact> {
    let mut seen: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut out = Vec::new();
    for fact in facts {
        let key = (
            fact.subject.to_lowercase(),
            fact.predicate.to_lowercase(),
            fact.object.to_lowercase(),
        );
        if !seen.insert(key) {
            continue;
        }
        out.push(fact.clone());
        if out.len() >= MAX_FACTS {
            break;
        }
    }
    out
}
