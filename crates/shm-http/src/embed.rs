//! query 文本 → f32 向量的 `Embed` trait（M8 前置：真实 bge-m3 留 sidecar）。
//!
//! - `FixedEmbedder`：hermetic 确定性映射（`BTreeMap<String, Vec<f32>>`），key = qid
//!   字符串（`"q0".."q7"`），HTTP 请求 `{"query":"q0"}` 经 `embed("q0")` 命中对应向量。
//! - `HttpEmbed`：生产实现，走 HTTP 调 `shm-embed` sidecar（默认 `127.0.0.1:18091`），
//!   零新 HTTP 客户端依赖（`std::net::TcpStream` 手写最小 HTTP/1.1 POST，loopback 无 TLS）。
//! - 只负责「找 query 向量」；`FixedEmbedder` **不做**维度/有限性校验——那是
//!   `FlatVectorIndex::search` 的职责（`DimensionMismatch` / `InvalidVector` 在索引层显式报错）。
//!   `HttpEmbed` 会校验 sidecar 返回的 512 维/有限性（契约被破坏 = 硬错误，非降级）。
//!
//! 降级语义（调用方消费，不在本模块落地）：
//! - `Unavailable`（连接拒绝/超时/HTTP 503）→ 软降级信号（检索丢向量通道 / 写入无向量）；
//! - `InvalidResponse` / `InvalidVector` → 硬错误（契约被破坏）。
//!
//! 调用方区分依据 = error variant，不解析 sidecar 的 `detail` 文本。

use std::collections::BTreeMap;
use std::fmt;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

/// sidecar 单条文本上限（字符；`scripts/shm_embed.py::DEFAULT_MAX_TEXT_CHARS`）。
pub const MAX_TEXT_CHARS: usize = 8192;

/// sidecar 默认 endpoint（`scripts/shm_embed.py` 监听地址）。
pub const DEFAULT_EMBED_ENDPOINT: &str = "127.0.0.1:18091";
/// `bge-m3` 向量维度（与冻结 `Query::VectorSearch` / `FlatVectorIndex` 对齐）。
pub const EMBED_DIM: usize = 512;
/// 默认连接超时。
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
/// 默认读超时（sidecar 首句需要加载模型，留 5s）。
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// 响应解析上限：header 字节数。
const MAX_HEADER_BYTES: usize = 64 * 1024;
/// 响应解析上限：body 字节数（512 维 × 单条 ≈ 8KB 文本；留足宽裕）。
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

/// query 向量来源错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmbedError {
    /// query 文本不在映射内（找不到对应向量）。
    UnknownKey(String),
    /// sidecar 不可用（连接拒绝 / 超时 / HTTP 503）→ 软降级信号。
    Unavailable(String),
    /// sidecar 响应不符合契约（非 200 / 非 JSON / 缺 `vectors` / 长度不符 / 解析失败）。
    InvalidResponse(String),
    /// sidecar 返回的向量非法（维度 ≠ 512 / 非有限）。
    InvalidVector(String),
}

impl fmt::Display for EmbedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EmbedError::UnknownKey(k) => write!(f, "unknown query key: {k}"),
            EmbedError::Unavailable(why) => write!(f, "embed sidecar unavailable: {why}"),
            EmbedError::InvalidResponse(why) => write!(f, "embed sidecar invalid response: {why}"),
            EmbedError::InvalidVector(why) => write!(f, "embed sidecar invalid vector: {why}"),
        }
    }
}

impl std::error::Error for EmbedError {}

/// query 文本 → 向量（真实 embedding 模型是独立 future，本任务仅落 hermetic 实现）。
pub trait Embed: Send + Sync {
    /// 查询 key → f32 向量；未知 key → `Err(EmbedError::UnknownKey)`。
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError>;

    /// 批量版本，与 `texts` 按位置对齐；默认逐条回落 [`Self::embed`]，`HttpEmbed` 覆写为一次请求。
    fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, EmbedError> {
        texts.iter().map(|t| self.embed(t)).collect()
    }
}

/// 确定性查询向量映射（hermetic，无网络/无模型/无时钟）。
#[derive(Debug, Default)]
pub struct FixedEmbedder {
    map: BTreeMap<String, Vec<f32>>,
}

impl FixedEmbedder {
    /// 从显式映射构造（可测、可注入任意向量以触发索引层错误）。
    pub fn from_pairs(map: BTreeMap<String, Vec<f32>>) -> Self {
        Self { map }
    }

    /// 已注册 query key 数量。
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// 是否无任何 query key。
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

impl Embed for FixedEmbedder {
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError> {
        self.map
            .get(key)
            .cloned()
            .ok_or_else(|| EmbedError::UnknownKey(key.to_string()))
    }
}

/// 生产 `Embed`：HTTP 调 Rust sidecar `shm-embed`（`POST /embed {"texts":[...]}`）。
///
/// 纯叶子客户端：不监听 socket、不起服务、无异步运行时、零新外部 crate。
#[derive(Debug, Clone)]
pub struct HttpEmbed {
    endpoint: String,
    connect_timeout: Duration,
    read_timeout: Duration,
}

impl Default for HttpEmbed {
    fn default() -> Self {
        Self::new(DEFAULT_EMBED_ENDPOINT)
    }
}

impl HttpEmbed {
    /// 用默认超时连到给定 endpoint（`"host:port"`，生产 `127.0.0.1:18091`）。
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_timeout: DEFAULT_READ_TIMEOUT,
        }
    }

    /// 覆写 connect 超时（测试/调优）。
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// 覆写 read 超时（测试/调优）。
    pub fn with_read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// 当前 endpoint。
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// 批量 embedding（主路径，对齐 sidecar 契约）。
    ///
    /// 空 `texts` 直接返回 `Ok(vec![])`，**不发 HTTP**。
    pub fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, EmbedError> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let body = serde_json::json!({ "texts": texts }).to_string();
        let (status, raw) = self.post("/embed", &body)?;
        if status == 503 {
            return Err(EmbedError::Unavailable(format!(
                "sidecar returned HTTP {status}"
            )));
        }
        if status != 200 {
            return Err(EmbedError::InvalidResponse(format!(
                "sidecar returned HTTP {status}"
            )));
        }
        let parsed: serde_json::Value = serde_json::from_slice(&raw)
            .map_err(|e| EmbedError::InvalidResponse(format!("body is not valid JSON: {e}")))?;
        let vectors_json = parsed
            .get("vectors")
            .and_then(|v| v.as_array())
            .ok_or_else(|| {
                EmbedError::InvalidResponse("missing `vectors` array in response".to_string())
            })?;
        if vectors_json.len() != texts.len() {
            return Err(EmbedError::InvalidResponse(format!(
                "vectors length {} != texts length {}",
                vectors_json.len(),
                texts.len()
            )));
        }
        let mut out = Vec::with_capacity(vectors_json.len());
        for (i, item) in vectors_json.iter().enumerate() {
            let arr = item.as_array().ok_or_else(|| {
                EmbedError::InvalidResponse(format!("vectors[{i}] is not an array"))
            })?;
            if arr.len() != EMBED_DIM {
                return Err(EmbedError::InvalidVector(format!(
                    "vectors[{i}] dimension {} != {EMBED_DIM}",
                    arr.len()
                )));
            }
            let mut vec = Vec::with_capacity(EMBED_DIM);
            for (j, n) in arr.iter().enumerate() {
                let v = n.as_f64().ok_or_else(|| {
                    EmbedError::InvalidVector(format!("vectors[{i}][{j}] is not a number"))
                })?;
                let f = v as f32;
                if !f.is_finite() {
                    return Err(EmbedError::InvalidVector(format!(
                        "vectors[{i}][{j}] is not finite"
                    )));
                }
                vec.push(f);
            }
            out.push(vec);
        }
        Ok(out)
    }

    /// 给每条 `documents` 打与 `query` 的相关性分（`POST /rerank`），顺序与输入一致。
    pub fn rerank(&self, query: &str, documents: &[String]) -> Result<Vec<f64>, EmbedError> {
        let body = serde_json::json!({ "query": query, "documents": documents }).to_string();
        let (status, raw) = self.post("/rerank", &body)?;
        if status != 200 {
            return Err(EmbedError::Unavailable(format!(
                "sidecar returned HTTP {status}"
            )));
        }
        let parsed: serde_json::Value = serde_json::from_slice(&raw)
            .map_err(|e| EmbedError::InvalidResponse(format!("body is not valid JSON: {e}")))?;
        let scores: Option<Vec<f64>> = parsed
            .get("scores")
            .and_then(|v| v.as_array())
            .and_then(|a| a.iter().map(|n| n.as_f64()).collect());
        match scores {
            Some(s) if s.len() == documents.len() && s.iter().all(|x| x.is_finite()) => Ok(s),
            _ => Err(EmbedError::InvalidResponse(
                "`scores` missing, malformed or of wrong length".to_string(),
            )),
        }
    }

    /// 发一次 `POST {path}`，返回 (HTTP 状态码, body 字节)。
    fn post(&self, path: &str, body: &str) -> Result<(u16, Vec<u8>), EmbedError> {
        let addr = self.resolve_addr()?;
        let mut stream = TcpStream::connect_timeout(&addr, self.connect_timeout)
            .map_err(|e| EmbedError::Unavailable(format!("connect {}: {e}", self.endpoint)))?;
        stream
            .set_read_timeout(Some(self.read_timeout))
            .map_err(|e| EmbedError::Unavailable(format!("set read timeout: {e}")))?;
        stream
            .set_write_timeout(Some(self.read_timeout))
            .map_err(|e| EmbedError::Unavailable(format!("set write timeout: {e}")))?;

        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            self.endpoint,
            body.len(),
            body
        );
        stream
            .write_all(request.as_bytes())
            .map_err(|e| EmbedError::Unavailable(format!("write request: {e}")))?;
        stream
            .flush()
            .map_err(|e| EmbedError::Unavailable(format!("flush request: {e}")))?;

        let head = read_head(&mut stream)?;
        let content_length = parse_content_length(&head.headers)?;
        let raw = read_body(&mut stream, content_length, head.leftover)?;
        Ok((head.status, raw))
    }

    fn resolve_addr(&self) -> Result<SocketAddr, EmbedError> {
        self.endpoint
            .to_socket_addrs()
            .map_err(|e| EmbedError::Unavailable(format!("resolve {}: {e}", self.endpoint)))?
            .next()
            .ok_or_else(|| EmbedError::Unavailable(format!("no address for {}", self.endpoint)))
    }
}

impl Embed for HttpEmbed {
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError> {
        // 超长文本只用开头部分算向量，否则 sidecar 返回 413，整条记忆就没有向量。
        let text: String = key.chars().take(MAX_TEXT_CHARS).collect();
        let mut out = self.embed_batch(&[text])?;
        out.pop()
            .ok_or_else(|| EmbedError::InvalidResponse("empty vectors for single text".to_string()))
    }

    fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, EmbedError> {
        HttpEmbed::embed_batch(self, texts)
    }
}

/// 响应头解析结果。
struct ResponseHead {
    status: u16,
    /// 小写 header 键值对。
    headers: Vec<(String, String)>,
    /// 已随头部一起读到的 body 头部字节。
    leftover: Vec<u8>,
}

/// 读响应头。
fn read_head(stream: &mut TcpStream) -> Result<ResponseHead, EmbedError> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
        if buf.len() > MAX_HEADER_BYTES {
            return Err(EmbedError::InvalidResponse(
                "response header exceeds size limit".to_string(),
            ));
        }
        let n = stream.read(&mut tmp).map_err(classify_io)?;
        if n == 0 {
            return Err(EmbedError::InvalidResponse(
                "connection closed before response headers".to_string(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let header_bytes = &buf[..head_end];
    let header_text = std::str::from_utf8(header_bytes)
        .map_err(|_| EmbedError::InvalidResponse("headers are not valid UTF-8".to_string()))?;
    let mut lines = header_text.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status = parse_status_line(status_line)?;
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (k, v) = line.split_once(':').ok_or_else(|| {
            EmbedError::InvalidResponse(format!("malformed header line: {line:?}"))
        })?;
        headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
    }
    let leftover = buf[head_end + 4..].to_vec();
    Ok(ResponseHead {
        status,
        headers,
        leftover,
    })
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_status_line(line: &str) -> Result<u16, EmbedError> {
    let mut parts = line.split_whitespace();
    let version = parts.next().unwrap_or("");
    if !version.starts_with("HTTP/") {
        return Err(EmbedError::InvalidResponse(format!(
            "malformed status line: {line:?}"
        )));
    }
    let code = parts
        .next()
        .ok_or_else(|| EmbedError::InvalidResponse(format!("missing status code in {line:?}")))?;
    code.parse::<u16>()
        .map_err(|_| EmbedError::InvalidResponse(format!("invalid status code in {line:?}")))
}

fn parse_content_length(headers: &[(String, String)]) -> Result<Option<usize>, EmbedError> {
    for (k, v) in headers {
        if k == "content-length" {
            return v.parse::<usize>().map(Some).map_err(|_| {
                EmbedError::InvalidResponse(format!("invalid Content-Length: {v:?}"))
            });
        }
    }
    Ok(None)
}

/// 读 body：有 `Content-Length` 读到该长度；无则读到 EOF（均有上限）。
fn read_body(
    stream: &mut TcpStream,
    content_length: Option<usize>,
    mut leftover: Vec<u8>,
) -> Result<Vec<u8>, EmbedError> {
    if let Some(len) = content_length {
        if len > MAX_BODY_BYTES {
            return Err(EmbedError::InvalidResponse(
                "response body exceeds size limit".to_string(),
            ));
        }
        while leftover.len() < len {
            let mut tmp = [0u8; 4096];
            let n = stream.read(&mut tmp).map_err(classify_io)?;
            if n == 0 {
                return Err(EmbedError::InvalidResponse(format!(
                    "body truncated: got {} of {len} bytes",
                    leftover.len()
                )));
            }
            leftover.extend_from_slice(&tmp[..n]);
        }
        leftover.truncate(len);
        Ok(leftover)
    } else {
        loop {
            if leftover.len() > MAX_BODY_BYTES {
                return Err(EmbedError::InvalidResponse(
                    "response body exceeds size limit".to_string(),
                ));
            }
            let mut tmp = [0u8; 4096];
            let n = stream.read(&mut tmp).map_err(classify_io)?;
            if n == 0 {
                return Ok(leftover);
            }
            leftover.extend_from_slice(&tmp[..n]);
        }
    }
}

fn classify_io(e: std::io::Error) -> EmbedError {
    match e.kind() {
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
            EmbedError::Unavailable(format!("read timeout: {e}"))
        }
        _ => EmbedError::Unavailable(format!("io: {e}")),
    }
}
