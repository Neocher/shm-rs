//! TASK-20261224-24 — Dream 调度状态机纯函数测试（TDD，design §8 12 组断言）。

use shm_engine::dream::TriggerMode;
use shm_engine::dream::{
    DREAM_ORDER, DreamSchedulerConfig, DreamStep, SchedulerState, check_and_trigger, finish,
    trigger_explicit,
};

/// 固定 seed xorshift64（确定性 property）。
fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn cfg() -> DreamSchedulerConfig {
    DreamSchedulerConfig::default()
}

fn idle_state() -> SchedulerState {
    // last_activity 很久以前 → idle 满足；last_run 很久以前 → 间隔满足。
    SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 0.0,
        new_node_count: 0,
        is_running: false,
    }
}

// §8-1 idle 触发
#[test]
fn idle_triggers() {
    let mut s = SchedulerState {
        last_run_time: 1000.0,
        last_activity_time: 500.0,
        new_node_count: 0,
        is_running: false,
    };
    // now - last_activity = 900 > 300；now - last_run = 500 >= 600? 900? 检查间隔：
    // now = 1400：idle = 900 > 300；interval = 400 < 600 → 被间隔门挡住。换 now = 1200。
    let r = check_and_trigger(&mut s, 1200.0, &cfg());
    // idle = 700 > 300；interval = 200 < 600 → 挡。再换：last_run 更早。
    assert!(r.is_none());
    let mut s2 = idle_state();
    s2.last_run_time = 0.0;
    s2.last_activity_time = 0.0;
    let r2 = check_and_trigger(&mut s2, 1000.0, &cfg());
    // idle = 1000 > 300；interval = 1000 >= 600 → Idle
    assert_eq!(r2, Some(TriggerMode::Idle));
    assert!(s2.is_running);
}

// §8-2 idle 边界：==300 严格 >，不触发
#[test]
fn idle_boundary_strict() {
    let mut s = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 0.0,
        new_node_count: 0,
        is_running: false,
    };
    // idle == 300 恰好：now=300, last_activity=0 → idle=300 不 > 300；accum=0 < 200 → None
    let r = check_and_trigger(&mut s, 300.0, &cfg());
    assert_eq!(r, None);
    assert!(!s.is_running);
}

// §8-3 accum 触发
#[test]
fn accum_triggers() {
    let mut s = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 500.0,
        new_node_count: 250,
        is_running: false,
    };
    // now = 800：idle = 300 不 > 300（严格）；accum=250 >= 200 → Accum；interval 800>=600 OK
    let r = check_and_trigger(&mut s, 800.0, &cfg());
    assert_eq!(r, Some(TriggerMode::Accum));
    assert!(s.is_running);
}

// §8-4 accum 边界：==200 触发，199 不触发
#[test]
fn accum_boundary() {
    let mut s = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 500.0,
        new_node_count: 200,
        is_running: false,
    };
    let r = check_and_trigger(&mut s, 800.0, &cfg());
    assert_eq!(r, Some(TriggerMode::Accum));

    let mut s2 = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 500.0,
        new_node_count: 199,
        is_running: false,
    };
    let r2 = check_and_trigger(&mut s2, 800.0, &cfg());
    assert_eq!(r2, None);
}

// §8-5 优先级：idle 优先于 accum
#[test]
fn idle_priority_over_accum() {
    let mut s = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 0.0,
        new_node_count: 999,
        is_running: false,
    };
    let r = check_and_trigger(&mut s, 1000.0, &cfg());
    assert_eq!(r, Some(TriggerMode::Idle));
}

// §8-6 间隔门：<600 → None
#[test]
fn interval_gate_blocks() {
    let mut s = SchedulerState {
        last_run_time: 1000.0,
        last_activity_time: 0.0,
        new_node_count: 999,
        is_running: false,
    };
    // now = 1400：interval = 400 < 600 → None（尽管 idle/accum 都满足）
    let r = check_and_trigger(&mut s, 1400.0, &cfg());
    assert_eq!(r, None);
    assert!(!s.is_running);
}

// §8-7 间隔边界：==600 放行
#[test]
fn interval_boundary_releases() {
    let mut s = SchedulerState {
        last_run_time: 1000.0,
        last_activity_time: 0.0,
        new_node_count: 0,
        is_running: false,
    };
    // now = 1600：interval = 600 不 < 600 → 放行；idle=1600>300 → Idle
    let r = check_and_trigger(&mut s, 1600.0, &cfg());
    assert_eq!(r, Some(TriggerMode::Idle));
}

// §8-8 无并发重叠：is_running → None
#[test]
fn no_concurrent_overlap() {
    let mut s = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 0.0,
        new_node_count: 999,
        is_running: true,
    };
    let r = check_and_trigger(&mut s, 10000.0, &cfg());
    assert_eq!(r, None);
    let r2 = trigger_explicit(&mut s);
    assert_eq!(r2, None);
}

// §8-9 首跑 last_run_time==0：间隔门按 600 单层统一约束（本任务口径，非 Python inf 特判）
#[test]
fn first_run_interval_gate() {
    // now 很小（< 600）时，now - 0 < 600 → 被间隔门挡住（无 inf 特判）。
    let mut s = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 0.0,
        new_node_count: 999,
        is_running: false,
    };
    let r = check_and_trigger(&mut s, 100.0, &cfg());
    assert_eq!(r, None);
    // now >= 600 时放行（idle=now > 300 成立）。
    let mut s2 = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 0.0,
        new_node_count: 0,
        is_running: false,
    };
    let r2 = check_and_trigger(&mut s2, 600.0, &cfg());
    assert_eq!(r2, Some(TriggerMode::Idle));
}

// §8-10 8 步顺序：DREAM_ORDER 固定、无遗漏、无重排
#[test]
fn step_order_fixed() {
    let expected = [
        DreamStep::Gather,
        DreamStep::Cluster,
        DreamStep::Synthesize,
        DreamStep::OntologyEvolve,
        DreamStep::Prune,
        DreamStep::Resolve,
        DreamStep::Persist,
        DreamStep::Audit,
    ];
    assert_eq!(DREAM_ORDER, expected);
    // 人为乱序 → 不等于 DREAM_ORDER
    let mut reordered = expected.to_vec();
    reordered.swap(0, 7);
    assert_ne!(reordered.as_slice(), DREAM_ORDER);
}

// §8-11 确定性 property（固定 seed 3000 组）
#[test]
fn property_deterministic_and_safety() {
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    for _ in 0..3000 {
        let last_run = (xorshift64(&mut seed) % 5000) as f64;
        let last_activity = (xorshift64(&mut seed) % 5000) as f64;
        let count = (xorshift64(&mut seed) % 400) as usize;
        let running = xorshift64(&mut seed).is_multiple_of(2);
        let now = (xorshift64(&mut seed) % 10000) as f64;

        let mut s = SchedulerState {
            last_run_time: last_run,
            last_activity_time: last_activity,
            new_node_count: count,
            is_running: running,
        };
        let c = cfg();
        let r1 = check_and_trigger(&mut s, now, &c);
        // Safety：触发后必 is_running=true；未触发则 is_running 保持原值。
        assert_eq!(s.is_running, running || r1.is_some());
        // 确定性：同输入复算同输出
        let mut s2 = SchedulerState {
            last_run_time: last_run,
            last_activity_time: last_activity,
            new_node_count: count,
            is_running: running,
        };
        let r2 = check_and_trigger(&mut s2, now, &c);
        assert_eq!(r1, r2);
    }
}

// §8-12 finish 语义
#[test]
fn finish_semantics() {
    let mut s = SchedulerState {
        last_run_time: 0.0,
        last_activity_time: 0.0,
        new_node_count: 250,
        is_running: true,
    };
    finish(&mut s, 5000.0);
    assert!(!s.is_running);
    assert_eq!(s.last_run_time, 5000.0);
    assert_eq!(s.new_node_count, 0);
    assert_eq!(s.last_activity_time, 5000.0);
}
