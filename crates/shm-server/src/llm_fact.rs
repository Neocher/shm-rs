//! R9-13：`shm-llm` 事实抽取适配器（`DeepSeekClient::extract_facts` → `FactExtractor`）。
//!
//! - 编排：调用 `DeepSeekClient::extract_facts`（内部永不 Err/panic；无 key / 超时 / 非法 JSON /
//!   短文本 → `[]`）→ `dedup_facts`（`(subject,predicate,object)` 小写去重，保首次，≤10）
//!   → 映射到 `shm_http::FactRecord`。
//! - 诚实边界（P4）：`RawHttpTransport` 仅 `http://`；真实 DeepSeek 是 HTTPS → 生产当前恒
//!   返 `[]`（无事实产出，队列照常跑、不阻塞写）。真实抽取等 R3 `HttpsTransport`。
//! - `MIN_CONTENT_CHARS`：`shm-http::fact_queue::MIN_CONTENT_CHARS` 与
//!   `shm_llm::fact_extract::MIN_CONTENT_CHARS` 同源（均 80，Python `len(content) < 80`）；
//!   测试断言两边相等（`shm-http` 不依赖 `shm-llm`，故在此侧断言）。

use std::sync::Arc;

use shm_http::{FactExtractor, FactRecord};
use shm_llm::fact_extract::{Fact, dedup_facts};
use shm_llm::transport::LlmTransport;
use shm_llm::{DeepSeekClient, LlmConfig, RawHttpTransport};

/// 默认 `.env` 路径（`~/.hermes/.env`；仅当存在时读取）。
pub fn default_env_path() -> Option<std::path::PathBuf> {
    std::env::var_os("HOME").map(|home| std::path::PathBuf::from(home).join(".hermes/.env"))
}

/// 构造生产 LLM 客户端（`RawHttpTransport` 仅明文 http → 生产当前恒 `[]`，P4）。
pub fn build_client() -> DeepSeekClient<RawHttpTransport> {
    let api_key = shm_llm::resolve_api_key(None, default_env_path().as_deref(), &|name| {
        std::env::var(name).ok()
    });
    DeepSeekClient::new(
        RawHttpTransport::new(std::time::Duration::from_secs_f64(
            shm_llm::DEFAULT_TIMEOUT_SECS,
        )),
        LlmConfig::new(api_key),
    )
}

/// `shm_llm::Fact` → `shm_http::FactRecord`。
pub fn to_record(fact: Fact) -> FactRecord {
    FactRecord {
        subject: fact.subject,
        predicate: fact.predicate,
        object: fact.object,
        valid_time: fact.valid_time,
    }
}

/// `FactExtractor` 适配器：`extract_facts` → `dedup_facts` → `FactRecord`。
pub struct LlmFactExtractor<T: LlmTransport> {
    client: Arc<DeepSeekClient<T>>,
}

impl<T: LlmTransport> LlmFactExtractor<T> {
    pub fn new(client: Arc<DeepSeekClient<T>>) -> Self {
        Self { client }
    }
}

impl<T: LlmTransport + Send + Sync + 'static> FactExtractor for LlmFactExtractor<T> {
    fn extract(&self, content: &str) -> Vec<FactRecord> {
        let facts = self.client.extract_facts(content);
        dedup_facts(&facts).into_iter().map(to_record).collect()
    }
}
