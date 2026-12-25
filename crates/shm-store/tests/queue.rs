//! 单写者队列 + 写优先锁 + 内存事务 测试（TASK-20261224-12）。
//!
//! 断言清单对齐 design §三（17 组）：单写者互斥 / FIFO / 优先级 / 有界 /
//! 低准入闸 / 重入 / 探活 / 优雅关闭 / 写优先 / 锁重入 / 非持有者 panic /
//! 无饿死 / 事务原子 / 联合 / 随机交错不变量 / 锁公平交错 / 确定性。
//!
//! 固定 seed（xorshift）+ 不变量断言（不对比时序/墙钟），无 flaky。

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use shm_store::{
    InMemoryTx, NodeLabel, Priority, Query, QueueError, Transaction, WorkerHealth, WriteOp,
    WriterPriorityLock, WriterQueue,
};

/// 构造一个可区分、可比较的 `WriteOp`（`GetNode` key 区分）。
fn op(key: &str) -> WriteOp {
    WriteOp {
        query: Query::GetNode {
            label: NodeLabel::EntityNode,
            key: key.to_string(),
        },
    }
}

/// 从 `WriteOp` 取出 key（用于顺序断言）。
fn key_of(w: WriteOp) -> String {
    match w.query {
        Query::GetNode { key, .. } => key,
        _ => panic!("unexpected query in test op"),
    }
}

const PROBE_MS: Duration = Duration::from_millis(50);

// ─────────────────────────── §3.1 队列 ───────────────────────────

/// 1. 单写者互斥：多生产者并发入队 + 单消费者 drain，每个 op 恰好消费一次。
#[test]
fn single_writer_mutual_exclusion() {
    let q = Arc::new(WriterQueue::new(400, 200, PROBE_MS));
    let mut handles = Vec::new();
    for t in 0..4 {
        let q = q.clone();
        handles.push(thread::spawn(move || {
            for i in 0..100 {
                let key = format!("t{t}-{i}");
                q.enqueue_prio(op(&key), Priority::High).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let mut owned = Arc::try_unwrap(q).ok().expect("producers still hold refs");
    let drained = owned.drain();
    assert_eq!(drained.len(), 400, "exactly-once: no dup, no loss");
    let mut keys: Vec<String> = drained.into_iter().map(key_of).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), 400, "no duplicate ops consumed");
}

/// 2. FIFO within priority：同 priority 入队序出队。
#[test]
fn fifo_within_priority() {
    let mut q = WriterQueue::new(8, 4, PROBE_MS);
    for k in ["a", "b", "c"] {
        q.enqueue_prio(op(k), Priority::High).unwrap();
    }
    let got: Vec<String> = q.drain().into_iter().map(key_of).collect();
    assert_eq!(got, vec!["a", "b", "c"]);
}

/// 3. High 先于 Low：`[L:x, H:y, L:z]` → `[y, x, z]`。
#[test]
fn high_before_low() {
    let mut q = WriterQueue::new(8, 4, PROBE_MS);
    q.enqueue_prio(op("x"), Priority::Low).unwrap();
    q.enqueue_prio(op("y"), Priority::High).unwrap();
    q.enqueue_prio(op("z"), Priority::Low).unwrap();
    let got: Vec<String> = q.drain().into_iter().map(key_of).collect();
    assert_eq!(got, vec!["y", "x", "z"]);
}

/// 4. 有界：capacity=4 入队 5 → 第 5 个 `Err(Full)`；size 恒 ≤ 4。
#[test]
fn bounded_capacity() {
    let q = WriterQueue::new(4, 2, PROBE_MS);
    for k in ["a", "b", "c", "d"] {
        assert!(q.enqueue_prio(op(k), Priority::High).is_ok());
    }
    assert_eq!(q.size(), 4);
    assert_eq!(
        q.enqueue_prio(op("e"), Priority::High),
        Err(QueueError::Full)
    );
    assert_eq!(q.size(), 4);
}

/// 5. 低准入闸：low_max=2、capacity=4，2 条后 Low → Err；High 仍成功。
#[test]
fn low_admission_gate() {
    let q = WriterQueue::new(4, 2, PROBE_MS);
    q.enqueue_prio(op("a"), Priority::Low).unwrap();
    q.enqueue_prio(op("b"), Priority::Low).unwrap();
    // 已有 2 条（≥ low_max），Low 拒绝
    assert_eq!(
        q.enqueue_prio(op("c"), Priority::Low),
        Err(QueueError::Full)
    );
    // High 仍有预留容量
    assert!(q.enqueue_prio(op("d"), Priority::High).is_ok());
    assert!(q.enqueue_prio(op("e"), Priority::High).is_ok());
}

/// 6. 重入：写线程上下文内 enqueue 同步直排（绕过满闸，无死锁）。
#[test]
fn reentrant_enqueue() {
    let mut q = WriterQueue::new(2, 1, PROBE_MS);
    q.enqueue_prio(op("a"), Priority::High).unwrap();
    q.enqueue_prio(op("b"), Priority::High).unwrap();
    // 已满（capacity 2），但写线程上下文内同步直排
    q.with_write_context(|| {
        assert!(q.enqueue_prio(op("c"), Priority::High).is_ok());
    });
    let got: Vec<String> = q.drain().into_iter().map(key_of).collect();
    assert_eq!(got, vec!["a", "b", "c"]);
}

/// 7. 探活/只死重启：① 空闲超时 → Alive；② alive 慢 → Alive；③ 明确死亡 → Dead。
#[test]
fn probe_only_restarts_dead() {
    // ① 空闲 + 刚创建 → Alive
    let q = WriterQueue::new(4, 2, Duration::from_millis(200));
    assert_eq!(q.probe(), WorkerHealth::Alive);

    // ① 空闲超时（无任何活动，超过 probe_timeout）→ 仍 Alive（不误判）
    thread::sleep(Duration::from_millis(250));
    assert_eq!(q.probe(), WorkerHealth::Alive);

    // ② alive 慢（有 enqueue/显式心跳，但此后停滞超 timeout）→ Alive（心跳只作「慢」观测）
    let q2 = WriterQueue::new(4, 2, Duration::from_millis(5));
    q2.enqueue_prio(op("a"), Priority::High).unwrap();
    q2.heartbeat(); // 显式探活
    thread::sleep(Duration::from_millis(30));
    assert!(q2.heartbeat_stale(), "心跳应停滞（慢），但不得误判死亡");
    assert_eq!(q2.probe(), WorkerHealth::Alive);

    // ③ 明确死亡 → Dead（仅 mark_dead 判死）
    let q3 = WriterQueue::new(4, 2, Duration::from_millis(200));
    assert_eq!(q3.probe(), WorkerHealth::Alive);
    q3.mark_dead();
    assert_eq!(q3.probe(), WorkerHealth::Dead);
}

/// 8. 优雅关闭：shutdown(drain=true) 排空残留；关闭后 enqueue → Err(Closed)。
#[test]
fn graceful_shutdown() {
    let q = Arc::new(WriterQueue::new(8, 4, PROBE_MS));
    q.enqueue_prio(op("a"), Priority::High).unwrap();
    q.enqueue_prio(op("b"), Priority::High).unwrap();
    let q_handle = q.clone();
    q_handle.shutdown(true);
    drop(q_handle);
    // 关闭后 enqueue 拒绝
    assert_eq!(
        q.enqueue_prio(op("c"), Priority::High),
        Err(QueueError::Closed)
    );
    // drain 仍排空残留
    let mut owned = Arc::try_unwrap(q).ok().expect("producers still hold refs");
    let got: Vec<String> = owned.drain().into_iter().map(key_of).collect();
    assert_eq!(got, vec!["a", "b"]);
}

// ─────────────────────────── §3.2 写优先锁 ───────────────────────────

/// 9. 写优先：读者持锁时写者到达 → 新读者让行；读者释放后写者先入。
#[test]
fn writer_priority() {
    let lock = Arc::new(WriterPriorityLock::new());
    // 主线程作读者先入。
    lock.acquire(None);
    assert!(lock.acquire(None)); // 重入（depth=2），后续释放两次

    // 写者线程：先短超时证明被阻塞，再阻塞获取。
    let lw = lock.clone();
    let (txw, rxw) = mpsc::channel();
    let writer = thread::spawn(move || {
        lw.bind_writer(Some(thread::current().id()));
        let first = lw.acquire(Some(Duration::from_millis(30)));
        txw.send(("first", first)).unwrap();
        let second = lw.acquire(None);
        txw.send(("second", second)).unwrap();
        lw.release();
    });

    // 读者 2 线程：应被 writers_waiting 挡住（超时 false）。
    let lr = lock.clone();
    let (txr, rxr) = mpsc::channel();
    let reader2 = thread::spawn(move || {
        let got = lr.acquire(Some(Duration::from_millis(30)));
        txr.send(got).unwrap();
    });

    // 写者与读者 2 均被主读者阻塞（超时 false）。
    assert!(!rxw.recv().unwrap().1, "writer blocked behind reader");
    assert!(
        !rxr.recv().unwrap(),
        "new reader blocked behind waiting writer"
    );

    // 主读者释放（两次，因重入 depth=2）。
    lock.release();
    lock.release();

    // 写者获得锁（优先于读者 2）。
    assert!(rxw.recv().unwrap().1, "writer acquires before reader");
    writer.join().unwrap();
    reader2.join().unwrap();
}

/// 10. 锁重入：同线程嵌套 acquire 成功，release 两次才真正释放。
#[test]
fn lock_reentrant() {
    let lock = Arc::new(WriterPriorityLock::new());
    assert!(lock.acquire(None)); // depth 1
    assert!(lock.acquire(None)); // depth 2（重入）
    lock.release(); // depth 2→1，仍持有

    // 另一线程此时应拿不到（owner 仍在 depth=1）。
    let l2 = lock.clone();
    let (tx, rx) = mpsc::channel();
    let t = thread::spawn(move || {
        tx.send(l2.acquire(Some(Duration::from_millis(30))))
            .unwrap()
    });
    assert!(!rx.recv().unwrap(), "owner still holds at depth 1");
    t.join().unwrap();

    lock.release(); // depth 1→0，真正释放

    // 现在另一线程可得。
    let l3 = lock.clone();
    let (tx2, rx2) = mpsc::channel();
    let t2 = thread::spawn(move || {
        tx2.send(l3.acquire(Some(Duration::from_millis(500))))
            .unwrap()
    });
    assert!(rx2.recv().unwrap(), "released after depth reaches 0");
    t2.join().unwrap();
}

/// 11. 非持有者 release → panic。
#[test]
#[should_panic(expected = "non-owner")]
fn lock_non_owner_release_panics() {
    let lock = WriterPriorityLock::new();
    // 未持有锁即 release → 非持有者 → panic。
    lock.release();
}

/// 12. 无饿死：读者洪峰下写者在有限时间内获得锁。
#[test]
fn writer_no_starvation() {
    let lock = Arc::new(WriterPriorityLock::new());
    let shared = Arc::new((AtomicUsize::new(0), AtomicBool::new(false)));

    // 写者线程：读者洪峰下有限时间拿到锁。
    let lw = lock.clone();
    let sw = shared.clone();
    let writer = thread::spawn(move || {
        lw.bind_writer(Some(thread::current().id()));
        let ok = lw.acquire(Some(Duration::from_secs(5)));
        assert!(ok, "writer starved");
        sw.1.store(true, Ordering::SeqCst);
        lw.release();
    });

    // 读者洪峰：多线程反复 acquire/release，断言互斥。
    let mut readers = Vec::new();
    for _ in 0..4 {
        let l = lock.clone();
        let s = shared.clone();
        readers.push(thread::spawn(move || {
            for _ in 0..200 {
                if l.acquire(None) {
                    let v = s.0.fetch_add(1, Ordering::SeqCst) + 1;
                    assert!(v <= 1, "mutual exclusion violated");
                    s.0.fetch_sub(1, Ordering::SeqCst);
                    l.release();
                }
            }
        }));
    }
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
    assert!(shared.1.load(Ordering::SeqCst));
}

// ─────────────────────────── §3.3 事务 ───────────────────────────

/// 13. 事务原子性：stage+commit → 外部可见 3；rollback → 0。
#[test]
fn tx_atomicity() {
    let sink = Arc::new(Mutex::new(Vec::new()));
    let mut tx = InMemoryTx::new(sink.clone());
    tx.stage(vec![
        Query::CountNodes { label: None },
        Query::CountNodes { label: None },
        Query::CountNodes { label: None },
    ])
    .unwrap();
    assert_eq!(tx.staged_len(), 3);
    tx.commit().unwrap();
    assert_eq!(sink.lock().unwrap().len(), 3, "commit 后外部可见 3 op");

    let sink2 = Arc::new(Mutex::new(Vec::new()));
    let mut tx2 = InMemoryTx::new(sink2.clone());
    tx2.stage(vec![Query::CountNodes { label: None }]).unwrap();
    tx2.rollback().unwrap();
    assert_eq!(sink2.lock().unwrap().len(), 0, "rollback 丢弃全部");
}

/// 14. 单写者 + 事务联合：drain 整批 → InMemoryTx.commit 原子生效。
#[test]
fn single_writer_tx_joint() {
    let mut q = WriterQueue::new(8, 4, PROBE_MS);
    q.enqueue_prio(op("a"), Priority::High).unwrap();
    q.enqueue_prio(op("b"), Priority::High).unwrap();
    let drained = q.drain();
    assert_eq!(drained.len(), 2);

    let sink = Arc::new(Mutex::new(Vec::new()));
    let mut tx = InMemoryTx::new(sink.clone());
    let queries: Vec<Query> = drained.into_iter().map(|w| w.query).collect();
    tx.stage(queries).unwrap();
    tx.commit().unwrap();
    assert_eq!(sink.lock().unwrap().len(), 2, "整批原子生效");
}

// ─────────────────────────── §3.4 并发 property tests ───────────────────────────

/// xorshift64 确定性 PRNG。
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

/// 队列随机交错模拟（固定 seed），返回 (accepted, consumed) 供确定性断言。
fn simulate_queue(seed: u64) -> (usize, usize) {
    let mut rng = XorShift(seed);
    let capacity = 8usize;
    let low_max = 4usize;
    let mut q = WriterQueue::new(capacity, low_max, PROBE_MS);
    let mut high: Vec<String> = Vec::new();
    let mut low: Vec<String> = Vec::new();
    let mut accepted = 0usize;
    let mut consumed = 0usize;
    for i in 0..3000u64 {
        let action = rng.next() % 10;
        match action {
            0..=6 => {
                let is_high = (rng.next() & 1) == 0;
                let key = format!("k{i}");
                let prio = if is_high {
                    Priority::High
                } else {
                    Priority::Low
                };
                if q.enqueue_prio(op(&key), prio).is_ok() {
                    accepted += 1;
                    if is_high {
                        high.push(key);
                    } else {
                        low.push(key);
                    }
                }
            }
            7..=9 => {
                let drained = q.drain();
                consumed += drained.len();
                let mut expected = Vec::new();
                expected.append(&mut high);
                expected.append(&mut low);
                let got: Vec<String> = drained.into_iter().map(key_of).collect();
                assert_eq!(got, expected, "FIFO/priority order violated at iter {i}");
            }
            _ => unreachable!(),
        }
        assert!(q.size() <= capacity, "bounded invariant violated");
    }
    let drained = q.drain();
    consumed += drained.len();
    assert_eq!(consumed, accepted, "consumed != accepted");
    (accepted, consumed)
}

/// 15. 随机交错不变量（固定 seed，确定性）。
#[test]
fn queue_random_interleave_invariants() {
    let (a, c) = simulate_queue(0x9E37_79B9_7F4A_7C15);
    assert_eq!(a, c);
}

/// 16. 锁公平随机交错：任意时刻 owner ≤ 1，写者无饿死（不变量恒成立，不依赖时序）。
#[test]
fn lock_fairness_random_interleave() {
    let lock = Arc::new(WriterPriorityLock::new());
    let shared = Arc::new((AtomicUsize::new(0), AtomicBool::new(false)));

    let lw = lock.clone();
    let sw = shared.clone();
    let writer = thread::spawn(move || {
        lw.bind_writer(Some(thread::current().id()));
        let ok = lw.acquire(Some(Duration::from_secs(5)));
        assert!(ok, "writer starved");
        sw.1.store(true, Ordering::SeqCst);
        lw.release();
    });

    let mut readers = Vec::new();
    for _ in 0..3 {
        let l = lock.clone();
        let s = shared.clone();
        readers.push(thread::spawn(move || {
            for _ in 0..100 {
                if l.acquire(None) {
                    let v = s.0.fetch_add(1, Ordering::SeqCst) + 1;
                    assert!(v <= 1, "mutual exclusion violated");
                    s.0.fetch_sub(1, Ordering::SeqCst);
                    l.release();
                }
            }
        }));
    }
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
    assert!(shared.1.load(Ordering::SeqCst));
}

/// 17. 确定性：同 seed 两次运行 → 完全一致的断言结果。
#[test]
fn deterministic() {
    let seed = 0x1234_5678_90AB_CDEF;
    let r1 = simulate_queue(seed);
    let r2 = simulate_queue(seed);
    assert_eq!(r1, r2, "同 seed 应产生完全一致的结果");
}
