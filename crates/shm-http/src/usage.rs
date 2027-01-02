//! 使用记录：谁问了什么、给了哪些记忆、有没有用。只追加到本机文件，不影响检索和排序。
//!
//! 只记带 `caller` 的请求，评测和压测不带，就不会混进来。不存记忆正文，只存 node_id。

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

/// 单个文件的上限；写满后改名为 `.1`（覆盖更早的一份），故最多占两倍。
const MAX_BYTES: u64 = 20 * 1024 * 1024;
/// 问题和「没查到」说明最多记这么多字符。
const MAX_TEXT_CHARS: usize = 2000;

/// 一次检索的记录内容。
pub struct Retrieval<'a> {
    /// `retrieve` / `passages`。
    pub kind: &'a str,
    pub caller: &'a str,
    pub query: &'a str,
    pub namespace: Option<&'a str>,
    /// 按返回顺序的 (node_id, 分数)。
    pub hits: Vec<(&'a str, f64)>,
    pub degraded: bool,
}

pub struct UsageLog {
    path: PathBuf,
    max_bytes: u64,
    /// 已打开的文件和当前大小；`None` = 下次写时再打开。
    file: Mutex<Option<(File, u64)>>,
    seq: AtomicU64,
    /// 上次写入是否失败：只在状态变化时写日志。
    failing: AtomicBool,
}

impl UsageLog {
    pub fn new(path: PathBuf) -> Self {
        Self::with_max_bytes(path, MAX_BYTES)
    }

    pub fn with_max_bytes(path: PathBuf, max_bytes: u64) -> Self {
        Self {
            path,
            max_bytes,
            file: Mutex::new(None),
            seq: AtomicU64::new(0),
            failing: AtomicBool::new(false),
        }
    }

    /// 记一次检索，返回供反馈引用的 id；写不进去 → `None`，检索照常。
    pub fn retrieval(&self, r: &Retrieval<'_>) -> Option<String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let id = format!("r:{:x}:{seq}", now.as_nanos());
        let entry = json!({
            "t": now.as_secs_f64(),
            "kind": r.kind,
            "id": id,
            "caller": r.caller,
            "query": loggable(r.query),
            "namespace": r.namespace,
            "hits": r.hits,
            "degraded": r.degraded,
        });
        self.append(&entry).then_some(id)
    }

    /// 记一次反馈；`fields` 是已校验的反馈内容。
    pub fn feedback(&self, retrieval_id: &str, mut fields: serde_json::Map<String, Value>) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        if let Some(Value::String(s)) = fields.get("missing") {
            let text = loggable(s);
            fields.insert("missing".to_string(), json!(text));
        }
        fields.insert("t".to_string(), json!(now.as_secs_f64()));
        fields.insert("kind".to_string(), json!("feedback"));
        fields.insert("id".to_string(), json!(retrieval_id));
        self.append(&Value::Object(fields))
    }

    fn append(&self, entry: &Value) -> bool {
        let line = format!("{entry}\n");
        let mut slot = self.file.lock().unwrap_or_else(|p| p.into_inner());
        let result = self.write(&mut slot, line.as_bytes());
        if result.is_err() {
            // 可能只写进了半行：重新打开时会补换行。
            *slot = None;
        }
        let failed = result.is_err();
        if self.failing.swap(failed, Ordering::Relaxed) != failed {
            match result {
                Ok(()) => eprintln!("usage log: writing again"),
                Err(e) => eprintln!("usage log: write failed, not recording: {e}"),
            }
        }
        !failed
    }

    fn write(&self, slot: &mut Option<(File, u64)>, line: &[u8]) -> io::Result<()> {
        if slot
            .as_ref()
            .is_some_and(|(_, size)| *size > 0 && size + line.len() as u64 > self.max_bytes)
        {
            *slot = None;
            std::fs::rename(&self.path, self.path.with_extension("jsonl.1"))?;
        }
        let (file, size) = match slot {
            Some(open) => open,
            None => {
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .mode(0o600)
                    .open(&self.path)?;
                let mut size = file.metadata()?.len();
                if size > 0 {
                    // 上次可能断在半行；多出的空行读取时跳过即可。
                    file.write_all(b"\n")?;
                    size += 1;
                }
                slot.insert((file, size))
            }
        };
        file.write_all(line)?;
        *size += line.len() as u64;
        Ok(())
    }
}

/// 含疑似密钥的文字不落盘（`None`），其余截到上限。
fn loggable(text: &str) -> Option<String> {
    shm_engine::scan_credentials(text)
        .is_empty()
        .then(|| text.chars().take(MAX_TEXT_CHARS).collect())
}
