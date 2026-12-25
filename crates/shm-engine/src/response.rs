//! 写入响应与错误体映射（TASK-20261224-16）。
//!
//! `PipelineOutcome`/`PipelineError` → `(HTTP status, WriteStatus 五值, body)`。
//! 只做映射，不补触发者（`rejected_credential`/`rpe_filtered` 的触发留 gateway 层与 RPE 真实门）。
//! 错误体两形状对齐 golden `error_bodies`：`{"error": ...}`（403）/ `{"detail": ...}`（422/503）。
//! 手写 JSON 序列化，零新外部 crate。

use crate::error::PipelineError;
use crate::pipeline::PipelineOutcome;

/// status 五值闭域（对齐任务单 + Python 真值 `write.py:591/694/972/974`、`gateway_api.py:212`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteStatus {
    /// `created`
    Created,
    /// `filtered`（SSM 门控拒）
    Filtered,
    /// `rpe_filtered`（RPE 门控拒）
    RpeFiltered,
    /// `rejected_credential`（凭证扫描拒，gateway 层）
    RejectedCredential,
    /// `error`
    Error,
}

impl WriteStatus {
    /// 五值 ↔ 五串双射。
    pub fn as_str(&self) -> &'static str {
        match self {
            WriteStatus::Created => "created",
            WriteStatus::Filtered => "filtered",
            WriteStatus::RpeFiltered => "rpe_filtered",
            WriteStatus::RejectedCredential => "rejected_credential",
            WriteStatus::Error => "error",
        }
    }

    /// 非法值显式拒绝，不静默收敛。
    // `from_str` 是 design 定名（返回 `WriteStatusError` 而非 `Infallible`，与 `std::str::FromStr` 语义不同）。
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Result<Self, WriteStatusError> {
        match s {
            "created" => Ok(WriteStatus::Created),
            "filtered" => Ok(WriteStatus::Filtered),
            "rpe_filtered" => Ok(WriteStatus::RpeFiltered),
            "rejected_credential" => Ok(WriteStatus::RejectedCredential),
            "error" => Ok(WriteStatus::Error),
            other => Err(WriteStatusError::UnknownStatus(other.to_string())),
        }
    }
}

/// 非法 status 串。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteStatusError {
    UnknownStatus(String),
}

/// 写入响应（字段对齐 golden `response_fields`）。
#[derive(Debug, Clone, PartialEq)]
pub struct WriteResponse {
    pub episode_id: String,
    pub content: String,
    pub tau_initial: f64,
    pub tau_decay_seconds: f64,
    pub created_at: f64,
    pub source: String,
    pub status: WriteStatus,
    /// `rejected_credential`/`error` 时非空，其余 `None`（序列化为 `null`）。
    pub error: Option<String>,
}

impl WriteResponse {
    /// 手写序列化；字段顺序对齐 golden `response_fields`；`error=None` → `null`。
    pub fn to_json(&self) -> String {
        format!(
            "{{\"episode_id\":\"{}\",\"content\":\"{}\",\"tau_initial\":{},\"tau_decay_seconds\":{},\"created_at\":{},\"source\":\"{}\",\"status\":\"{}\",\"error\":{}}}",
            json_escape(&self.episode_id),
            json_escape(&self.content),
            self.tau_initial,
            self.tau_decay_seconds,
            self.created_at,
            json_escape(&self.source),
            self.status.as_str(),
            match &self.error {
                Some(e) => format!("\"{}\"", json_escape(e)),
                None => "null".to_string(),
            }
        )
    }
}

/// 错误体：两形状之一（对齐 golden `error_bodies`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorBody {
    /// `{"error": <value>}`（403；`reason` 可选附字段）。
    Error {
        value: String,
        reason: Option<String>,
    },
    /// `{"detail": <value>}`（422 校验 / 503 队列满/存储不可用；`status` 区分二者）。
    Detail { value: String, status: u16 },
}

impl ErrorBody {
    /// 手写序列化 + `json_escape`，零新依赖。
    pub fn to_json(&self) -> String {
        match self {
            ErrorBody::Error { value, reason } => match reason {
                Some(r) => format!(
                    "{{\"error\":\"{}\",\"reason\":\"{}\"}}",
                    json_escape(value),
                    json_escape(r)
                ),
                None => format!("{{\"error\":\"{}\"}}", json_escape(value)),
            },
            ErrorBody::Detail { value, .. } => format!("{{\"detail\":\"{}\"}}", json_escape(value)),
        }
    }

    /// 403（Error）/ 422 / 503（Detail）。
    pub fn status_code(&self) -> u16 {
        match self {
            ErrorBody::Error { .. } => 403,
            ErrorBody::Detail { status, .. } => *status,
        }
    }
}

/// `PipelineOutcome` → `WriteResponse`（2xx 类，含五值 status）。
///
/// 非 status 字段（episode_id/content/tau_*/created_at/source）`PipelineOutcome` 不携带，
/// 此处取空/零默认——映射层契约只覆盖 status/error，完整响应组装由 HTTP 层用 `WriteContext` + outcome 完成。
pub fn outcome_to_response(outcome: &PipelineOutcome) -> WriteResponse {
    let (status, error) = match outcome {
        PipelineOutcome::Created => (WriteStatus::Created, None),
        PipelineOutcome::Filtered => (WriteStatus::Filtered, None),
        PipelineOutcome::RpeFiltered => (WriteStatus::RpeFiltered, None),
        PipelineOutcome::RejectedCredential => (
            WriteStatus::RejectedCredential,
            Some("Content rejected: credential-like pattern detected".to_string()),
        ),
        // BlockedByDefense 正常不进 WriteResponse（走 error_to_body 403），此处兜底映射为 error。
        PipelineOutcome::BlockedByDefense { .. } => (WriteStatus::Error, None),
        PipelineOutcome::Error(s) => (WriteStatus::Error, Some(s.clone())),
    };
    WriteResponse {
        episode_id: String::new(),
        content: String::new(),
        tau_initial: 0.0,
        tau_decay_seconds: 0.0,
        created_at: 0.0,
        source: String::new(),
        status,
        error,
    }
}

/// `PipelineError` → `ErrorBody`（403 / 503）。
pub fn error_to_body(err: &PipelineError) -> ErrorBody {
    match err {
        PipelineError::BlockedByDefense { reason } => ErrorBody::Error {
            value: "blocked_by_defense".to_string(),
            reason: Some(reason.clone()),
        },
        PipelineError::WriteQueueBusy => ErrorBody::Detail {
            value: "write queue busy".to_string(),
            status: 503,
        },
        PipelineError::Store(s) => ErrorBody::Detail {
            value: s.clone(),
            status: 503,
        },
        // OrderViolation 属构造期错误，运行时不可达；为函数 total 映射为 503 Detail。
        PipelineError::OrderViolation(s) => ErrorBody::Detail {
            value: s.clone(),
            status: 503,
        },
    }
}

/// 最小 JSON 字符串转义（`"` `\` 与 C0 控制字符）；与 `defense.rs::json_escape` 字节一致。
fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}
