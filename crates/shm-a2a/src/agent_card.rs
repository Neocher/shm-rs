//! A2A AgentCard 元数据（对齐 `a2a_server.py:104-131`）。
//!
//! `version` 冻结为 `"5.10.0"`（Python 硬编码现状，非 `shm._version` 动态读取；动态化留后续）。

use crate::response::{A2aResponse, json_escape};

/// Agent 能力条目。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentCapability {
    pub name: &'static str,
    pub description: &'static str,
}

/// A2A AgentCard。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentCard {
    pub name: &'static str,
    pub description: &'static str,
    pub url: &'static str,
    pub version: &'static str,
    pub capabilities: Vec<AgentCapability>,
}

/// 默认 AgentCard（逐字段对齐 `a2a_server.py:110-131`）。
pub fn default_card() -> AgentCard {
    AgentCard {
        name: "SHM Memory Agent",
        description: "Self-evolving Hypergraph Memory — 让 AI Agent 拥有类人记忆能力：写入、检索、演化的全周期记忆管理。",
        url: "http://localhost:8001",
        version: "5.10.0",
        capabilities: vec![
            AgentCapability {
                name: "memory.write",
                description: "将原始文本写入 Layer1 感觉缓冲区",
            },
            AgentCapability {
                name: "memory.store_episode",
                description: "直接创建 Layer2 情节记忆节点",
            },
            AgentCapability {
                name: "memory.retrieve",
                description: "三级融合检索（语义+关键词+图）",
            },
            AgentCapability {
                name: "memory.search",
                description: "纯向量检索（FAISS）",
            },
            AgentCapability {
                name: "memory.health",
                description: "深度健康检查",
            },
            AgentCapability {
                name: "memory.dream",
                description: "显式触发梦境整合管道",
            },
        ],
    }
}

impl AgentCard {
    /// 序列化为 JSON（字段名与顺序逐字节对齐 Python `AgentCard()` 默认构造）。
    pub fn to_json(&self) -> String {
        let caps: Vec<String> = self
            .capabilities
            .iter()
            .map(|c| {
                format!(
                    r#"{{"name":"{}","description":"{}"}}"#,
                    json_escape(c.name),
                    json_escape(c.description)
                )
            })
            .collect();
        format!(
            r#"{{"name":"{}","description":"{}","url":"{}","version":"{}","capabilities":[{}]}}"#,
            json_escape(self.name),
            json_escape(self.description),
            json_escape(self.url),
            json_escape(self.version),
            caps.join(",")
        )
    }
}

/// 路由 handler：`GET /.well-known/agent-card.json` → 200。
pub fn agent_card() -> A2aResponse {
    A2aResponse::json(200, default_card().to_json())
}
