//! dream 分组摘要：`DeepSeekClient::try_summarize_community` → `CommunitySummarizer`。

use shm_http::{CommunitySummarizer, CommunityText};
use shm_llm::DeepSeekClient;
use shm_llm::transport::LlmTransport;

/// 每组最多送这么多条（每条截 300 字）。
const MAX_MEMBERS: usize = 20;

pub struct LlmSummarizer<T: LlmTransport> {
    client: DeepSeekClient<T>,
}

impl<T: LlmTransport> LlmSummarizer<T> {
    pub fn new(client: DeepSeekClient<T>) -> Self {
        Self { client }
    }
}

impl<T: LlmTransport + Send + Sync> CommunitySummarizer for LlmSummarizer<T> {
    fn summarize(&self, contents: &[String]) -> Result<CommunityText, String> {
        let s = self
            .client
            .try_summarize_community(contents, MAX_MEMBERS)
            .map_err(|e| e.to_string())?;
        Ok(CommunityText {
            report: s.summary,
            keywords: s.keywords,
            patterns: s.patterns,
            contradictions: s.contradictions,
        })
    }
}
