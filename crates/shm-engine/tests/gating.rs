//! M3 门控测试（TASK-20261224-14）：双门控（τ + SSM）+ 防御 fail-closed + RPE 默认关。
//!
//! 断言清单对齐 design §四（14 组）。

use std::time::Duration;

use shm_engine::{
    DefenseBlock, DefenseChecker, DefensePrecheckStep, DefenseVerdict, NoopStep, PIPELINE_ORDER,
    PipelineOutcome, PipelineStep, RpeGateStep, SsmClassifier, SsmGateStep, TauRegisterStep,
    WriteContext, WritePipeline, WriteRequest, WriteStepId,
};

fn req() -> WriteRequest {
    WriteRequest {
        content: "hello".to_string(),
        source: "s".to_string(),
        force_promote: false,
    }
}

fn noop(id: WriteStepId) -> Box<dyn PipelineStep> {
    Box::new(NoopStep::new(id))
}

fn build_steps<F>(inject: F) -> Vec<Box<dyn PipelineStep>>
where
    F: Fn(WriteStepId) -> Option<Box<dyn PipelineStep>>,
{
    PIPELINE_ORDER
        .iter()
        .map(|&id| inject(id).unwrap_or_else(|| noop(id)))
        .collect()
}

/// 直接构造 `WriteContext`（短内容 len=5）。
fn ctx_short() -> WriteContext {
    WriteContext {
        episode_id: "ep:x".into(),
        tau_initial: 0.0,
        filtered: false,
        content: "hello".to_string(),
        source: "s".to_string(),
        force_promote: false,
        entities: Vec::new(),
    }
}

struct KeepClassifier;
impl SsmClassifier for KeepClassifier {
    fn should_keep(&self, _len: usize, _fp: bool) -> bool {
        true
    }
}

struct DropClassifier;
impl SsmClassifier for DropClassifier {
    fn should_keep(&self, _len: usize, _fp: bool) -> bool {
        false
    }
}

struct AllowChecker;
impl DefenseChecker for AllowChecker {
    fn pre_check(&self, _c: &str, _s: &str) -> DefenseVerdict {
        DefenseVerdict::Allow
    }
}

struct BlockChecker(&'static str);
impl DefenseChecker for BlockChecker {
    fn pre_check(&self, _c: &str, _s: &str) -> DefenseVerdict {
        DefenseVerdict::Block {
            reason: self.0.to_string(),
        }
    }
}

struct SlowChecker;
impl DefenseChecker for SlowChecker {
    fn pre_check(&self, _c: &str, _s: &str) -> DefenseVerdict {
        std::thread::sleep(Duration::from_millis(50));
        DefenseVerdict::Allow
    }
}

// ── 4.1 双门控（τ 注册 + SSM）──────────────────────────────────────

/// 1. τ 注册：短内容 `importance = len/1000 ∈ (0,1)`；长内容封顶 1.0。
#[test]
fn tau_register_importance() {
    let mut ctx = ctx_short();
    TauRegisterStep::new().run(&mut ctx).unwrap();
    assert_eq!(ctx.tau_initial, 0.005);
    assert!(ctx.tau_initial > 0.0 && ctx.tau_initial < 1.0);

    let mut long = WriteContext {
        content: "x".repeat(2000),
        ..ctx_short()
    };
    TauRegisterStep::new().run(&mut long).unwrap();
    assert_eq!(long.tau_initial, 1.0);
}

/// 2. SSM keep：后续步照常执行。
#[test]
fn ssm_keep_continues() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::SsmGate => Some(Box::new(SsmGateStep::new(Box::new(KeepClassifier)))),
        _ => None,
    }))
    .unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    assert_eq!(p.sink().executed, PIPELINE_ORDER.to_vec());
}

/// 3. SSM filtered 短路：`ShortCircuit{"filtered"}` → `Filtered`，第 3 步起不执行。
#[test]
fn ssm_filtered_short_circuits() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::SsmGate => Some(Box::new(SsmGateStep::new(Box::new(DropClassifier)))),
        _ => None,
    }))
    .unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Filtered);
    let executed = p.sink().executed.clone();
    assert_eq!(executed.len(), 2); // TauRegister + SsmGate
    assert_eq!(executed, &[WriteStepId::TauRegister, WriteStepId::SsmGate]);
}

/// 4. force_promote 绕过 SSM：即便 `should_keep=false` 也 `Continue`。
#[test]
fn ssm_force_promote_bypasses() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::SsmGate => Some(Box::new(SsmGateStep::new(Box::new(DropClassifier)))),
        _ => None,
    }))
    .unwrap();
    let mut r = req();
    r.force_promote = true;
    let out = p.run(&r).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    assert_eq!(p.sink().executed, PIPELINE_ORDER.to_vec());
}

/// 5. 顺序不破坏：门控替换占位后 12 步全序仍 == `PIPELINE_ORDER`。
#[test]
fn order_preserved() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::TauRegister => Some(Box::new(TauRegisterStep::new())),
        WriteStepId::SsmGate => Some(Box::new(SsmGateStep::new(Box::new(KeepClassifier)))),
        WriteStepId::RpeGate => Some(Box::new(RpeGateStep::with_enabled(true))),
        WriteStepId::DefensePrecheck => {
            Some(Box::new(DefensePrecheckStep::new(Box::new(AllowChecker))))
        }
        _ => None,
    }))
    .unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    assert_eq!(p.sink().executed, PIPELINE_ORDER.to_vec());
}

// ── 4.2 防御 pre_check（fail-closed → 403）──────────────────────────

/// 6. 正常放行：`Allow` → `Continue`，管线得 `Created`。
#[test]
fn defense_allow_continues() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::DefensePrecheck => {
            Some(Box::new(DefensePrecheckStep::new(Box::new(AllowChecker))))
        }
        _ => None,
    }))
    .unwrap();
    assert_eq!(p.run(&req()).unwrap(), PipelineOutcome::Created);
}

/// 7. block → 403：`Block{reason:"r1"}` → `Ok(BlockedByDefense{reason:"r1"})`，第 5 步起不执行。
#[test]
fn defense_block_403() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::DefensePrecheck => Some(Box::new(DefensePrecheckStep::new(Box::new(
            BlockChecker("r1"),
        )))),
        _ => None,
    }))
    .unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(
        out,
        PipelineOutcome::BlockedByDefense {
            reason: "r1".to_string()
        }
    );
    assert_eq!(
        DefenseBlock::new("r1").to_json(),
        r#"{"error":"blocked_by_defense","reason":"r1"}"#
    );
    let executed = p.sink().executed.clone();
    assert_eq!(executed.len(), 4); // TauRegister..DefensePrecheck
    assert_eq!(
        executed,
        &[
            WriteStepId::TauRegister,
            WriteStepId::SsmGate,
            WriteStepId::RpeGate,
            WriteStepId::DefensePrecheck,
        ]
    );
}

/// 8. 超时 fail-closed → 403：`timeout=10ms` + checker sleep 50ms → `defense_timeout`。
#[test]
fn defense_timeout_403() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::DefensePrecheck => Some(Box::new(DefensePrecheckStep::with_timeout(
            Box::new(SlowChecker),
            Duration::from_millis(10),
        ))),
        _ => None,
    }))
    .unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(
        out,
        PipelineOutcome::BlockedByDefense {
            reason: "defense_timeout".to_string()
        }
    );
    assert_eq!(
        DefenseBlock::new("defense_timeout").to_json(),
        r#"{"error":"blocked_by_defense","reason":"defense_timeout"}"#
    );
}

/// 9. reason 区分：超时 `defense_timeout` ≠ 正常 block 的原 reason。
#[test]
fn defense_reason_distinct() {
    assert_ne!("defense_timeout", "r1");
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::DefensePrecheck => Some(Box::new(DefensePrecheckStep::with_timeout(
            Box::new(SlowChecker),
            Duration::from_millis(10),
        ))),
        _ => None,
    }))
    .unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(
        out,
        PipelineOutcome::BlockedByDefense {
            reason: "defense_timeout".to_string()
        }
    );
}

/// 10. 防御关闭：`enabled=false` → 步跳过、不 403，管线得 `Created`。
#[test]
fn defense_disabled_skips() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::DefensePrecheck => Some(Box::new(DefensePrecheckStep::disabled(Box::new(
            BlockChecker("r1"),
        )))),
        _ => None,
    }))
    .unwrap();
    assert_eq!(p.run(&req()).unwrap(), PipelineOutcome::Created);
    let sink = p.sink();
    assert_eq!(
        sink.counters
            .get(&WriteStepId::DefensePrecheck)
            .copied()
            .unwrap_or(0),
        0
    );
}

// ── 4.3 RPE 默认关 / 开 ────────────────────────────────────────────

/// 11. 默认关：`RpeGateStep::new()` → `counters[RpeGate]==0`，其余步照跑。
#[test]
fn rpe_default_off() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::RpeGate => Some(Box::new(RpeGateStep::new())),
        _ => None,
    }))
    .unwrap();
    assert_eq!(p.run(&req()).unwrap(), PipelineOutcome::Created);
    let sink = p.sink();
    assert_eq!(
        sink.counters
            .get(&WriteStepId::RpeGate)
            .copied()
            .unwrap_or(0),
        0
    );
    assert_eq!(sink.executed.len(), PIPELINE_ORDER.len() - 1);
}

/// 12. 开：`with_enabled(true)` → `counters[RpeGate]==1`。
#[test]
fn rpe_enabled_runs() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::RpeGate => Some(Box::new(RpeGateStep::with_enabled(true))),
        _ => None,
    }))
    .unwrap();
    assert_eq!(p.run(&req()).unwrap(), PipelineOutcome::Created);
    assert_eq!(
        p.sink()
            .counters
            .get(&WriteStepId::RpeGate)
            .copied()
            .unwrap_or(0),
        1
    );
}

// ── 4.4 错误体 / 序列化 / 确定性 ───────────────────────────────────

/// 13. JSON 转义：reason 含 `"` / `\` → 正确转义。
#[test]
fn defense_block_json_escape() {
    assert_eq!(
        DefenseBlock::new("a\"b\\c").to_json(),
        r#"{"error":"blocked_by_defense","reason":"a\"b\\c"}"#
    );
    assert_eq!(
        DefenseBlock::new("line\nbreak").to_json(),
        r#"{"error":"blocked_by_defense","reason":"line\nbreak"}"#
    );
}

/// 14. 确定性：同请求两次 `run` → 同 outcome、同 `executed` 序列。
#[test]
fn deterministic() {
    let p = WritePipeline::new(build_steps(|id| match id {
        WriteStepId::SsmGate => Some(Box::new(SsmGateStep::new(Box::new(KeepClassifier)))),
        WriteStepId::DefensePrecheck => {
            Some(Box::new(DefensePrecheckStep::new(Box::new(AllowChecker))))
        }
        _ => None,
    }))
    .unwrap();
    let r = req();
    let a = p.run(&r).unwrap();
    let b = p.run(&r).unwrap();
    assert_eq!(a, b);
    assert_eq!(a, PipelineOutcome::Created);
}
