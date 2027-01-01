//! 梦境路径社区摘要：对齐 Python `core/llm_client.py::summarize_community` / `_fallback_keywords`。
//!
//! 语义（逐条对齐真值）：
//! - 空 `contents` → `summary = "Empty community"`，其余空。
//! - 截断 `c[:300]`、取前 `max_nodes` 个、去空白行；全空 → `"No meaningful content"`。
//! - LLM 失败 → 模板 fallback：`summary = "Community with {n} entries"` + 词频关键词。
//! - 成功 → 解析 JSON 四字段；`summary[:1000]`、`keywords[:10]` 截断；解析失败 →
//!   `summary = result[:500]` + 词频关键词。
//! - **永不 Err / 永不 panic**。
//! - 漂移 D3：Python 关键词优先 TF-IDF（sklearn），Rust 只用词频回退分支（不引 sklearn）。

use std::collections::BTreeMap;

use crate::DeepSeekClient;
use crate::error::LlmError;
use crate::transport::{LlmTransport, Message};

/// 摘要结果（对齐 Python 返回 dict 的四字段）。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CommunitySummary {
    pub summary: String,
    pub keywords: Vec<String>,
    pub patterns: Vec<String>,
    pub contradictions: Vec<String>,
}

/// 摘要提示词前缀（对齐 Python `summarize_community`）。
fn summary_prompt(combined: &str) -> String {
    format!(
        "You are a memory curator for a self-evolving hypergraph memory system.\n\
Analyze the following cluster of related memory entries and produce a structured summary.\n\n\
Memory entries:\n{combined}\n\n\
Respond in JSON format with exactly these fields:\n\
{{\n\
  \"summary\": \"A concise 2-3 sentence summary of what this cluster is about\",\n\
  \"keywords\": [\"keyword1\", \"keyword2\", \"keyword3\", \"keyword4\", \"keyword5\"],\n\
  \"patterns\": [\"Any recurring themes or patterns observed across entries\"],\n\
  \"contradictions\": [\"Two entries that state incompatible facts about the same thing, quoting both\"]\n\
}}\n\n\
Focus on factual content and meaningful connections. Be concise. \
Write every value in the main language of the entries. \
Use [] for contradictions unless two entries cannot both be true: progress over time, \
missing details, truncated text and differences in wording are not contradictions."
    )
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// 取前 `max_nodes` 条、各截 300 字、去空白条；没有内容 → `None`。
fn combine(node_contents: &[String], max_nodes: usize) -> Option<String> {
    let lines: Vec<String> = node_contents
        .iter()
        .take(max_nodes)
        .filter(|c| !c.trim().is_empty())
        .map(|c| format!("- {}", truncate_chars(c, 300)))
        .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

impl<T: LlmTransport> DeepSeekClient<T> {
    /// 为社区节点内容生成语义摘要（永不 Err、永不 panic）。
    pub fn summarize_community(
        &self,
        node_contents: &[String],
        max_nodes: usize,
    ) -> CommunitySummary {
        if node_contents.is_empty() {
            return CommunitySummary {
                summary: "Empty community".to_string(),
                ..CommunitySummary::default()
            };
        }
        let Some(combined) = combine(node_contents, max_nodes) else {
            return CommunitySummary {
                summary: "No meaningful content".to_string(),
                ..CommunitySummary::default()
            };
        };
        match self.request_summary(&combined) {
            Err(_) => self.fallback_summary(node_contents),
            Ok(text) => match parse_summary(&text) {
                Some(summary) => summary,
                None => CommunitySummary {
                    summary: truncate_chars(&text, 500),
                    keywords: self.fallback_keywords(node_contents, 5),
                    patterns: Vec::new(),
                    contradictions: Vec::new(),
                },
            },
        }
    }

    /// 同 [`Self::summarize_community`]，但不用模板冒充：LLM 失败、输出不是约定的 JSON、
    /// 或摘要为空都返回 `Err`。
    pub fn try_summarize_community(
        &self,
        node_contents: &[String],
        max_nodes: usize,
    ) -> Result<CommunitySummary, LlmError> {
        let combined = combine(node_contents, max_nodes).ok_or(LlmError::EmptyResponse)?;
        let text = self.request_summary(&combined)?;
        let summary = parse_summary(&text).ok_or(LlmError::InvalidJson)?;
        if summary.summary.trim().is_empty() {
            return Err(LlmError::EmptyResponse);
        }
        Ok(summary)
    }

    fn request_summary(&self, combined: &str) -> Result<String, LlmError> {
        self.chat_with_timeout(
            &[Message::new("user", summary_prompt(combined))],
            0.3,
            1024,
            Some("{\"type\":\"json_object\"}"),
            crate::SUMMARY_TIMEOUT_SECS,
        )
    }

    /// LLM 失败时的模板 fallback（对齐 Python）。
    fn fallback_summary(&self, node_contents: &[String]) -> CommunitySummary {
        CommunitySummary {
            summary: format!("Community with {} entries", node_contents.len()),
            keywords: self.fallback_keywords(node_contents, 5),
            patterns: Vec::new(),
            contradictions: Vec::new(),
        }
    }

    /// 词频关键词回退（对齐 Python `_fallback_keywords` 的词频分支）。
    pub fn fallback_keywords(&self, contents: &[String], max_features: usize) -> Vec<String> {
        let mut freq: Vec<(String, usize)> = Vec::new();
        let mut index: BTreeMap<String, usize> = BTreeMap::new();
        for text in contents {
            for word in text.to_lowercase().split_whitespace() {
                let cleaned: String = word.chars().filter(|c| c.is_alphabetic()).collect();
                if cleaned.chars().count() <= 2 {
                    continue;
                }
                if let Some(&i) = index.get(&cleaned) {
                    freq[i].1 += 1;
                } else {
                    index.insert(cleaned.clone(), freq.len());
                    freq.push((cleaned, 1));
                }
            }
        }
        // 稳定排序：计数相同保持首次出现顺序（对齐 Python sorted(reverse=True) 的稳定性）。
        freq.sort_by_key(|a| std::cmp::Reverse(a.1));
        freq.into_iter()
            .take(max_features)
            .map(|(w, _)| w)
            .collect()
    }
}

/// 解析 LLM 摘要 JSON；形状不符（非对象 / 字段类型错）→ `None`（调用方走 fallback）。
fn parse_summary(text: &str) -> Option<CommunitySummary> {
    let value = serde_json::from_str::<serde_json::Value>(text).ok()?;
    let obj = value.as_object()?;

    let summary = match obj.get("summary") {
        None => String::new(),
        Some(v) => v.as_str()?.to_string(),
    };
    let keywords = parse_string_array(obj.get("keywords"))?
        .into_iter()
        .take(10)
        .collect();
    let patterns = parse_string_array(obj.get("patterns"))?;
    let contradictions = parse_string_array(obj.get("contradictions"))?;

    Some(CommunitySummary {
        summary: truncate_chars(&summary, 1000),
        keywords,
        patterns,
        contradictions,
    })
}

/// `None` → 空数组；数组 → 其中的字符串项；其它类型 → `None`（对齐 Python 的 TypeError → fallback）。
fn parse_string_array(value: Option<&serde_json::Value>) -> Option<Vec<String>> {
    match value {
        None => Some(Vec::new()),
        Some(v) => {
            let arr = v.as_array()?;
            Some(
                arr.iter()
                    .filter_map(|item| item.as_str().map(|s| s.to_string()))
                    .collect(),
            )
        }
    }
}
