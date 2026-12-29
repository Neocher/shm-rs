//! R9-13：`shm-llm` 事实抽取适配器（`LlmFactExtractor`）hermetic 测试。
//!
//! `MockTransport` 注入响应/错误，不联网；覆盖：dedup 映射、transport 错误 → `[]`、
//! 无 key → `[]` 且零调用、短文本 → `[]` 且零调用。

use std::sync::Arc;
use std::time::Duration;

use shm_http::FactExtractor;
use shm_llm::LlmError;
use shm_llm::transport::{ChatRequest, ChatResponse, LlmTransport, MockTransport};
use shm_llm::{DeepSeekClient, LlmConfig};
use shm_server::llm_fact::{LlmFactExtractor, to_record};

/// `Arc<MockTransport>` 的 `LlmTransport` 包装（测试持有 Arc 以便事后读 `call_count`）。
struct SharedMock(Arc<MockTransport>);

impl LlmTransport for SharedMock {
    fn post(&self, url: &str, api_key: &str, req: &ChatRequest) -> Result<ChatResponse, LlmError> {
        self.0.post(url, api_key, req)
    }

    fn post_with_timeout(
        &self,
        url: &str,
        api_key: &str,
        req: &ChatRequest,
        timeout: Duration,
    ) -> Result<ChatResponse, LlmError> {
        self.0.post_with_timeout(url, api_key, req, timeout)
    }
}

fn long_content() -> String {
    "这是一段足够长的测试文本，用来触发 LLM 事实抽取路径；".repeat(4)
}

fn chat_body(content: &str) -> ChatResponse {
    let value = serde_json::json!({
        "choices": [{ "message": { "content": content } }]
    });
    ChatResponse {
        status: 200,
        body: value.to_string().into_bytes(),
    }
}

#[test]
fn llm_fact_extractor_dedups_and_maps_to_records() {
    let facts_json = serde_json::json!([
        {"subject": "Alice", "predicate": "works_at", "object": "Acme", "valid_time": "2024"},
        {"subject": "alice", "predicate": "WORKS_AT", "object": "acme", "valid_time": ""},
        {"subject": "Bob", "predicate": "lives_in", "object": "Paris"}
    ])
    .to_string();
    let transport = Arc::new(MockTransport::new(Ok(chat_body(&facts_json))));
    let client = Arc::new(DeepSeekClient::new(
        SharedMock(Arc::clone(&transport)),
        LlmConfig::new(Some("test-key".to_string())),
    ));
    let extractor = LlmFactExtractor::new(client);
    let facts = extractor.extract(&long_content());
    // 3 条输入（后两条按 (subject,predicate,object) 小写去重后为 2 条）。
    assert_eq!(
        facts.len(),
        2,
        "dedup_facts must keep first occurrence per lowercased spov"
    );
    assert_eq!(facts[0].subject, "Alice");
    assert_eq!(facts[0].predicate, "works_at");
    assert_eq!(facts[0].object, "Acme");
    assert_eq!(facts[0].valid_time, "2024");
    assert_eq!(facts[1].subject, "Bob");
    assert_eq!(facts[1].object, "Paris");
    assert_eq!(facts[1].valid_time, "");
    assert_eq!(transport.call_count(), 1);
}

#[test]
fn llm_fact_extractor_transport_error_returns_empty() {
    let transport = Arc::new(MockTransport::new(Err(LlmError::Timeout { secs: 8.0 })));
    let client = Arc::new(DeepSeekClient::new(
        SharedMock(transport),
        LlmConfig::new(Some("test-key".to_string())),
    ));
    let extractor = LlmFactExtractor::new(client);
    assert!(extractor.extract(&long_content()).is_empty());
}

#[test]
fn llm_fact_extractor_no_key_returns_empty_without_calling_transport() {
    let transport = Arc::new(MockTransport::new(Ok(chat_body("[]"))));
    let client = Arc::new(DeepSeekClient::new(
        SharedMock(Arc::clone(&transport)),
        LlmConfig::new(None),
    ));
    let extractor = LlmFactExtractor::new(client);
    assert!(extractor.extract(&long_content()).is_empty());
    assert_eq!(transport.call_count(), 0, "no key must not call transport");
}

#[test]
fn llm_fact_extractor_short_content_makes_no_call() {
    let transport = Arc::new(MockTransport::new(Ok(chat_body("[]"))));
    let client = Arc::new(DeepSeekClient::new(
        SharedMock(Arc::clone(&transport)),
        LlmConfig::new(Some("test-key".to_string())),
    ));
    let extractor = LlmFactExtractor::new(client);
    assert!(extractor.extract("too short").is_empty());
    assert_eq!(transport.call_count(), 0, "short content must not call LLM");
}

#[test]
fn to_record_maps_all_fields() {
    let fact = shm_llm::Fact {
        subject: "s".to_string(),
        predicate: "p".to_string(),
        object: "o".to_string(),
        valid_time: "t".to_string(),
    };
    let record = to_record(fact);
    assert_eq!(record.subject, "s");
    assert_eq!(record.predicate, "p");
    assert_eq!(record.object, "o");
    assert_eq!(record.valid_time, "t");
}
