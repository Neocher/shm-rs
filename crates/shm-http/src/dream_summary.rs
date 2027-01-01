//! dream 分组的 LLM 摘要：8 步跑完、合并结果确定之后逐组生成，只进候选，apply 时才落库。
//!
//! 会把记忆内容发给外部服务，所以：含凭证、被隔离、已被取代的记忆不送；默认不启用。
//! 某组失败就没有摘要，不影响候选的其他内容。

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

use shm_engine::{MemberNode, scan_credentials};

use crate::dream_candidate::CommunityText;
use crate::dream_run::DreamRun;

/// 给一组记忆写摘要；`Err` 是可进日志的原因（不得含记忆内容或密钥）。
pub trait CommunitySummarizer: Send + Sync {
    fn summarize(&self, contents: &[String]) -> Result<CommunityText, String>;
}

/// 同时进行的请求数。
const WORKERS: usize = 4;
/// 连续失败这么多次就不再请求（服务不可用时不必每组都等到超时）。
const MAX_CONSECUTIVE_FAILURES: u32 = 3;

/// 给 `run` 的每个分组生成摘要，写入 `run.texts`。`cancelled` 为真后不再发新请求。
pub fn summarize_communities(
    run: &mut DreamRun,
    summarizer: &dyn CommunitySummarizer,
    cancelled: &(dyn Fn() -> bool + Sync),
) {
    let jobs = jobs(run);
    let next = AtomicUsize::new(0);
    let failures = AtomicU32::new(0);
    let texts = Mutex::new(BTreeMap::new());
    let last_error = Mutex::new(None);
    std::thread::scope(|s| {
        for _ in 0..WORKERS.min(jobs.len()) {
            s.spawn(|| {
                while failures.load(Ordering::SeqCst) < MAX_CONSECUTIVE_FAILURES && !cancelled() {
                    let Some((id, contents)) = jobs.get(next.fetch_add(1, Ordering::SeqCst)) else {
                        break;
                    };
                    match summarizer.summarize(contents) {
                        Ok(text) => {
                            failures.store(0, Ordering::SeqCst);
                            lock(&texts).insert(id.clone(), text);
                        }
                        Err(e) => {
                            failures.fetch_add(1, Ordering::SeqCst);
                            *lock(&last_error) = Some(e);
                        }
                    }
                }
            });
        }
    });
    run.texts = texts.into_inner().unwrap_or_else(|e| e.into_inner());
    eprintln!(
        "dream summaries: {} of {} groups, {} skipped (fewer than 2 usable members){}",
        run.texts.len(),
        run.ctx.communities.len(),
        run.ctx.communities.len() - jobs.len(),
        match &*lock(&last_error) {
            Some(e) => format!(" (last error: {e})"),
            None => String::new(),
        }
    );
}

/// 每组可外送的内容，新的在前；不足 2 条的组没什么可概括的，跳过。
fn jobs(run: &DreamRun) -> Vec<(String, Vec<String>)> {
    let by_id: BTreeMap<&str, &MemberNode> =
        run.ctx.nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    run.ctx
        .communities
        .iter()
        .filter_map(|c| {
            let mut members: Vec<&MemberNode> = c
                .members
                .iter()
                .filter_map(|id| by_id.get(id.as_str()).copied())
                .filter(|n| {
                    !n.quarantine && !n.superseded && scan_credentials(&n.content).is_empty()
                })
                .collect();
            members.sort_by(|a, b| b.created_at.total_cmp(&a.created_at));
            (members.len() > 1).then(|| {
                let contents = members.iter().map(|n| n.content.clone()).collect();
                (c.id.clone(), contents)
            })
        })
        .collect()
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}
