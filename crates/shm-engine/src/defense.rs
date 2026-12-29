//! 防御 pre_check（超时 fail-closed → 403）+ 403 响应体（手写 JSON，零新依赖）。

use std::time::{Duration, Instant};

use crate::error::PipelineError;
use crate::pipeline::WriteContext;
use crate::step::{PipelineStep, StepOutcome, WriteStepId};

/// 防御判定（对齐 `MemoryDefenseVerdict{ALLOW,QUARANTINE,BLOCK}`，`defense.py:59`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefenseVerdict {
    Allow,
    Block { reason: String },
    Quarantine { reason: String },
}

/// 可替换防御检查器（阻塞调用；超时由步内包装，fail-closed）。
pub trait DefenseChecker: Send + Sync {
    /// 返回判定；实现可阻塞（`thread::sleep` 等），耗时由 `DefensePrecheckStep` 量测。
    fn pre_check(&self, content: &str, source: &str) -> DefenseVerdict;
}

/// 防御 pre_check 步骤：超时 → `BlockedByDefense{reason:"defense_timeout"}`（fail-closed，不落库）。
pub struct DefensePrecheckStep {
    checker: Box<dyn DefenseChecker>,
    timeout: Duration,
    enabled: bool,
}

impl DefensePrecheckStep {
    /// 默认超时 10s（对齐 `write.py:30` `_EXTERNAL_CALL_TIMEOUT=10.0`）。
    pub fn new(checker: Box<dyn DefenseChecker>) -> Self {
        Self {
            checker,
            timeout: Duration::from_secs(10),
            enabled: true,
        }
    }

    pub fn with_timeout(checker: Box<dyn DefenseChecker>, timeout: Duration) -> Self {
        Self {
            checker,
            timeout,
            enabled: true,
        }
    }

    /// 防御关闭（对齐 `defense_engine.config.enabled=false`）：整步跳过、不 403。
    pub fn disabled(checker: Box<dyn DefenseChecker>) -> Self {
        Self {
            checker,
            timeout: Duration::from_secs(10),
            enabled: false,
        }
    }
}

impl PipelineStep for DefensePrecheckStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::DefensePrecheck
    }
    fn enabled(&self) -> bool {
        self.enabled
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        let start = Instant::now();
        let verdict = self.checker.pre_check(&ctx.content, &ctx.source);
        // 超时 fail-closed：不论判定，耗时超阈值即拒绝（SDD §2.4 权威，非 Python quarantine-on-timeout）。
        if start.elapsed() > self.timeout {
            return Err(PipelineError::BlockedByDefense {
                reason: "defense_timeout".to_string(),
            });
        }
        match verdict {
            DefenseVerdict::Allow => Ok(StepOutcome::Continue),
            DefenseVerdict::Block { reason } => Err(PipelineError::BlockedByDefense { reason }),
            // quarantine 分支留 M6 治理；本任务超时/隔离均 fail-closed。
            DefenseVerdict::Quarantine { .. } => Err(PipelineError::BlockedByDefense {
                reason: "quarantine".to_string(),
            }),
        }
    }
}

/// 403 响应体：`{"error":"blocked_by_defense","reason":"<reason>"}`（固定两字段）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefenseBlock {
    pub reason: String,
}

impl DefenseBlock {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    pub fn to_json(&self) -> String {
        format!(
            "{{\"error\":\"blocked_by_defense\",\"reason\":\"{}\"}}",
            json_escape(&self.reason)
        )
    }
}

/// 最小 JSON 字符串转义（`"` `\` 与 C0 控制字符）。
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
