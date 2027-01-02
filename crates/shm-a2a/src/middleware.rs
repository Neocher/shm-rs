//! A2A 认证 + 体限中间件（纯函数）。
//!
//! 中间件顺序：`verify_auth` → `body_size_limit` → route（`create_app` 注册顺序）。
//! A2A 错误体形状为 `{"detail":...}`（非主 :8000 的 `{"error":...}`）。

use crate::request::A2aRequest;
use crate::response::{A2aResponse, json_escape};

/// 体限上限：10 MB（`a2a_server.py:44`，主 :8000 是 8 MB）。
pub const MAX_UPLOAD_SIZE: i64 = 10 * 1024 * 1024;

/// 401 body 逐字节对齐 `a2a_server.py:149`。
pub const AUTH_401_BODY: &str = "{\"detail\":\"Invalid or missing API key. Set A2A_API_KEY env var or provide Authorization: Bearer <key> header.\"}";

/// 认证：`A2A_API_KEY` 设了才启用；`Authorization: Bearer <k>` / `Authorization: ApiKey <k>` /
/// `X-API-Key` 任一命中即放行，否则 401。返回 `Some` 表示拦截，`None` 表示放行。
///
/// 与 Python 的差异：Python 只看 Authorization 或 X-API-Key 其中一个。挂在主端口后，
/// `Authorization: Bearer` 已被主鉴权占用（放主 token），A2A key 只能走 `X-API-Key`，
/// 所以三处都看。
pub fn verify_auth(req: &A2aRequest, api_key: &str) -> Option<A2aResponse> {
    let auth = req.get_header("authorization").unwrap_or("");
    let candidates = [
        auth.strip_prefix("Bearer ").unwrap_or(""),
        auth.strip_prefix("ApiKey ").unwrap_or(""),
        req.get_header("x-api-key").unwrap_or(""),
    ];
    // 不用短路：每个候选都比较，耗时与命中位置无关。
    let hit = candidates
        .iter()
        .fold(false, |acc, c| acc | constant_time_eq(c, api_key));
    if hit {
        None
    } else {
        Some(A2aResponse::json(401, AUTH_401_BODY))
    }
}

/// 定长比较（长度不同直接不等；长度本身不算秘密）。
fn constant_time_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

/// 体限：非法/负 Content-Length → 400；超 10 MB → 413。返回 `Some` 表示拦截。
pub fn body_size_limit(req: &A2aRequest) -> Option<A2aResponse> {
    let cl = req.get_header("content-length")?;
    let len = match cl.parse::<i64>() {
        Ok(n) => n,
        Err(_) => {
            return Some(A2aResponse::json(
                400,
                format!(
                    r#"{{"detail":"Invalid Content-Length: {}"}}"#,
                    json_escape(&py_repr(cl))
                ),
            ));
        }
    };
    if len < 0 {
        return Some(A2aResponse::json(
            400,
            format!(
                r#"{{"detail":"Invalid Content-Length: {}"}}"#,
                json_escape(&py_repr(cl))
            ),
        ));
    }
    if len > MAX_UPLOAD_SIZE {
        return Some(A2aResponse::json(
            413,
            r#"{"detail":"Request body too large (max 10 MB)"}"#,
        ));
    }
    None
}

/// Python `repr(str)`：单引号包裹 + 转义（对齐 `f"Invalid Content-Length: {content_length!r}"`）。
fn py_repr(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}
