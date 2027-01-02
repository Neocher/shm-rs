//! 跨社区概念（对齐 Python `core/conceptual_memory.py::analyze_communities`）。
//!
//! 只在内存里算，不落库：Python 调用的存储方法并不存在，从来没存过。

use std::collections::BTreeMap;

/// 一个关键词至少出现在几个社区才算概念。
const MIN_COMMUNITIES: usize = 2;
/// 返回的概念上限（按社区数倒序）。
pub const MAX_CONCEPTS: usize = 1000;
/// 每个概念最多列出的来源社区 id。
pub const MAX_SOURCE_IDS: usize = 100;

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzedConcept {
    pub concept_name: String,
    pub description: String,
    pub abstraction_level: String,
    pub confidence: f64,
    pub community_count: usize,
    pub source_communities: Vec<String>,
}

/// 概念分析结果：`total` 是发现的概念总数，`concepts` 可能被截到 [`MAX_CONCEPTS`]。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Analysis {
    pub total: usize,
    pub concepts: Vec<AnalyzedConcept>,
}

/// 逐页喂社区，只留关键词到社区 id 的映射。
#[derive(Default)]
pub struct Collector {
    communities: usize,
    by_keyword: BTreeMap<String, Vec<String>>,
}

impl Collector {
    /// 没有关键词的社区不参与。
    pub fn add(&mut self, id: &str, keywords: &[String]) {
        let mut seen = Vec::new();
        for kw in keywords {
            let kw = kw.trim().to_lowercase();
            if !kw.is_empty() && !seen.contains(&kw) {
                seen.push(kw);
            }
        }
        if seen.is_empty() {
            return;
        }
        self.communities += 1;
        for kw in seen {
            self.by_keyword.entry(kw).or_default().push(id.to_string());
        }
    }

    pub fn finish(self) -> Analysis {
        if self.communities < MIN_COMMUNITIES {
            return Analysis::default();
        }
        let mut concepts: Vec<AnalyzedConcept> = self
            .by_keyword
            .into_iter()
            .filter(|(_, ids)| ids.len() >= MIN_COMMUNITIES)
            .map(|(keyword, mut ids)| {
                let freq = ids.len();
                ids.truncate(MAX_SOURCE_IDS);
                AnalyzedConcept {
                    description: format!("跨社区概念: '{keyword}' 出现在 {freq} 个社区中"),
                    abstraction_level: if freq >= 3 { "theory" } else { "hypothesis" }.to_string(),
                    confidence: 0.5,
                    community_count: freq,
                    source_communities: ids,
                    concept_name: keyword,
                }
            })
            .collect();
        concepts.sort_by(|a, b| {
            b.community_count
                .cmp(&a.community_count)
                .then_with(|| a.concept_name.cmp(&b.concept_name))
        });
        let total = concepts.len();
        concepts.truncate(MAX_CONCEPTS);
        Analysis { total, concepts }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kws(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn shared_keywords_become_concepts_and_empty_communities_are_ignored() {
        let mut c = Collector::default();
        c.add("c1", &kws(&["Rust", "db"]));
        c.add("c2", &kws(&["rust ", "rust"]));
        c.add("c3", &kws(&["rust", "db"]));
        c.add("c4", &[]);
        let a = c.finish();
        assert_eq!(a.total, 2);
        assert_eq!(a.concepts[0].concept_name, "rust");
        assert_eq!(a.concepts[0].community_count, 3);
        assert_eq!(a.concepts[0].abstraction_level, "theory");
        assert_eq!(a.concepts[1].concept_name, "db");
        assert_eq!(a.concepts[1].abstraction_level, "hypothesis");
    }

    #[test]
    fn fewer_than_two_communities_with_keywords_finds_nothing() {
        let mut c = Collector::default();
        c.add("c1", &kws(&["a"]));
        c.add("c2", &[]);
        assert_eq!(c.finish(), Analysis::default());
    }
}
