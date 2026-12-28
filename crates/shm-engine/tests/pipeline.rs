//! 12 步写入管线顺序契约测试（TASK-20261224-13）。
//!
//! 断言清单对齐 design §三（12 组）：全序 / 每步一次 / 缺步 Err / 重排 Err /
//! 重复 Err / 短路后续不执行 / 写队列满 503 / 默认 RPE 关 / 开则执行 /
//! 真实接 WriterQueue+InMemoryTx / 其余步占位 / 确定性。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use shm_engine::{
    GateStep, NoopStep, PIPELINE_ORDER, PipelineOutcome, PipelineStep, RpeGateStep, WritePipeline,
    WriteQueueStep, WriteRequest, WriteStepId,
};
use shm_store::{NodeLabel, Props, Query, SingleWriter, WriteOp, WriterQueue};

const PROBE_MS: Duration = Duration::from_millis(50);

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

/// 按 `PIPELINE_ORDER` 构造 12 步，用 `inject` 在指定 id 处替换自定义步骤。
fn build_steps<F>(inject: F) -> Vec<Box<dyn PipelineStep>>
where
    F: Fn(WriteStepId) -> Option<Box<dyn PipelineStep>>,
{
    PIPELINE_ORDER
        .iter()
        .map(|&id| inject(id).unwrap_or_else(|| noop(id)))
        .collect()
}

fn ep_query(key: &str) -> Query {
    Query::UpsertNode {
        label: NodeLabel::EpisodeNode,
        key: key.to_string(),
        props: Props::new(),
        dense_vector: None,
    }
}

/// 1. 12 步全序：run 后 executed == PIPELINE_ORDER（不重排、不遗漏）。
#[test]
fn pipeline_full_order() {
    let p = WritePipeline::new(build_steps(|_| None)).unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    assert_eq!(p.sink().executed, PIPELINE_ORDER.to_vec());
}

/// 2. 每步执行且仅一次。
#[test]
fn each_step_once() {
    let p = WritePipeline::new(build_steps(|_| None)).unwrap();
    p.run(&req()).unwrap();
    let sink = p.sink();
    for id in PIPELINE_ORDER {
        assert_eq!(sink.counters.get(&id).copied().unwrap_or(0), 1);
    }
}

/// 断言构造返回 `Err(OrderViolation)`（`WritePipeline` 未实现 `Debug`，用 match 而非 `unwrap_err`）。
fn assert_order_violation(result: Result<WritePipeline, shm_engine::PipelineError>) {
    match result {
        Ok(_) => panic!("expected OrderViolation, got Ok"),
        Err(shm_engine::PipelineError::OrderViolation(_)) => {}
        Err(e) => panic!("expected OrderViolation, got {e:?}"),
    }
}

/// 3. 缺步：漏 VersionChain（11 步）→ Err(OrderViolation)。
#[test]
fn missing_step_errors() {
    let mut steps = build_steps(|_| None);
    steps.remove(9);
    assert_order_violation(WritePipeline::new(steps));
}

/// 4. 重排：交换 SsmGate/RpeGate → Err(OrderViolation)。
#[test]
fn reordered_errors() {
    let mut steps = build_steps(|_| None);
    steps.swap(1, 2);
    assert_order_violation(WritePipeline::new(steps));
}

/// 5. 重复 id：第 5 步（OntologyValidate）也设为 WriteQueue → 两个 WriteQueue → Err。
#[test]
fn duplicate_errors() {
    let mut steps = build_steps(|_| None);
    steps[4] = noop(WriteStepId::WriteQueue);
    assert_order_violation(WritePipeline::new(steps));
}

/// 6. 短路：DefensePrecheck 短路 → RejectedCredential，第 5-12 步不执行。
#[test]
fn short_circuit_stops_rest() {
    let steps = build_steps(|id| match id {
        WriteStepId::DefensePrecheck => Some(Box::new(GateStep::block(id, "block"))),
        WriteStepId::RpeGate => Some(Box::new(RpeGateStep::with_enabled(true))),
        _ => None,
    });
    let p = WritePipeline::new(steps).unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::RejectedCredential);
    let sink = p.sink();
    assert_eq!(sink.executed.len(), 4);
    assert_eq!(
        sink.executed,
        vec![
            WriteStepId::TauRegister,
            WriteStepId::SsmGate,
            WriteStepId::RpeGate,
            WriteStepId::DefensePrecheck,
        ]
    );
    for id in &PIPELINE_ORDER[4..] {
        assert_eq!(sink.counters.get(id).copied().unwrap_or(0), 0);
    }
}

/// 7. 写队列满 → 503 语义：WriteQueue 遇 Full → Error("write queue busy")，后续步不执行。
#[test]
fn write_queue_full_503() {
    // capacity=2，预填 2 条 → 满。
    let queue = Arc::new(Mutex::new(WriterQueue::new(2, 1, PROBE_MS)));
    queue
        .lock()
        .unwrap()
        .enqueue(WriteOp {
            query: ep_query("pre_a"),
        })
        .unwrap();
    queue
        .lock()
        .unwrap()
        .enqueue(WriteOp {
            query: ep_query("pre_b"),
        })
        .unwrap();
    let sink = Arc::new(Mutex::new(vec![]));
    let steps = build_steps(|id| {
        if id == WriteStepId::WriteQueue {
            Some(Box::new(WriteQueueStep::new(queue.clone(), sink.clone())))
        } else {
            None
        }
    });
    let p = WritePipeline::new(steps).unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Error("write queue busy".to_string()));
    let sink = p.sink();
    assert_eq!(sink.executed.len(), 6);
    for id in &PIPELINE_ORDER[6..] {
        assert_eq!(sink.counters.get(id).copied().unwrap_or(0), 0);
    }
}

/// 8. RPE 默认关：RpeGate 不执行（counters==0），其余 11 步照跑。
#[test]
fn rpe_default_off() {
    let steps = build_steps(|id| {
        if id == WriteStepId::RpeGate {
            Some(Box::new(RpeGateStep::new()))
        } else {
            None
        }
    });
    let p = WritePipeline::new(steps).unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    let sink = p.sink();
    assert_eq!(
        sink.counters
            .get(&WriteStepId::RpeGate)
            .copied()
            .unwrap_or(0),
        0
    );
    assert_eq!(sink.executed.len(), 11);
    for id in PIPELINE_ORDER
        .iter()
        .filter(|&&i| i != WriteStepId::RpeGate)
    {
        assert_eq!(sink.counters.get(id).copied().unwrap_or(0), 1);
    }
}

/// 9. RPE 开：置 enabled=true → RpeGate 执行（counters==1）。
#[test]
fn rpe_enabled_runs() {
    let steps = build_steps(|id| {
        if id == WriteStepId::RpeGate {
            Some(Box::new(RpeGateStep::with_enabled(true)))
        } else {
            None
        }
    });
    let p = WritePipeline::new(steps).unwrap();
    p.run(&req()).unwrap();
    let sink = p.sink();
    assert_eq!(
        sink.counters
            .get(&WriteStepId::RpeGate)
            .copied()
            .unwrap_or(0),
        1
    );
    assert_eq!(sink.executed.len(), 12);
}

/// 10. 真实接：步骤 6 用 WriterQueue + InMemoryTx，run 后事务原子落库（可观测计数）。
#[test]
fn write_queue_tx_real() {
    let queue = Arc::new(Mutex::new(WriterQueue::new(8, 4, PROBE_MS)));
    let sink = Arc::new(Mutex::new(vec![]));
    let steps = build_steps(|id| {
        if id == WriteStepId::WriteQueue {
            Some(Box::new(WriteQueueStep::new(queue.clone(), sink.clone())))
        } else {
            None
        }
    });
    let p = WritePipeline::new(steps).unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    let committed = sink.lock().unwrap();
    assert_eq!(committed.as_slice(), &[ep_query("ep:s")]);
    drop(committed);
    assert_eq!(
        p.sink()
            .counters
            .get(&WriteStepId::WriteQueue)
            .copied()
            .unwrap_or(0),
        1
    );
}

/// 11. 占位：算法步（1-5、7-12）用 NoopStep 被调用且不短路；不断言算法产出。
#[test]
fn placeholder_steps_called() {
    let queue = Arc::new(Mutex::new(WriterQueue::new(8, 4, PROBE_MS)));
    let sink = Arc::new(Mutex::new(vec![]));
    let steps = build_steps(|id| {
        if id == WriteStepId::WriteQueue {
            Some(Box::new(WriteQueueStep::new(queue.clone(), sink.clone())))
        } else {
            None
        }
    });
    let p = WritePipeline::new(steps).unwrap();
    let out = p.run(&req()).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    let sink = p.sink();
    // 占位步（非 WriteQueue）均被调用且不短路 → 全序执行完。
    for id in PIPELINE_ORDER
        .iter()
        .filter(|&&i| i != WriteStepId::WriteQueue)
    {
        assert_eq!(sink.counters.get(id).copied().unwrap_or(0), 1);
    }
    assert_eq!(sink.executed, PIPELINE_ORDER.to_vec());
}

/// 12. 确定性：同请求两次 run → executed 序列一致。
#[test]
fn deterministic() {
    let p1 = WritePipeline::new(build_steps(|_| None)).unwrap();
    let out1 = p1.run(&req()).unwrap();
    let seq1 = p1.sink().executed.clone();
    let p2 = WritePipeline::new(build_steps(|_| None)).unwrap();
    let out2 = p2.run(&req()).unwrap();
    let seq2 = p2.sink().executed.clone();
    assert_eq!(out1, out2);
    assert_eq!(seq1, seq2);
    assert_eq!(seq1, PIPELINE_ORDER.to_vec());
}
