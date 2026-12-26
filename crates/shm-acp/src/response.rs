//! ACP 纯函数响应表示（零 socket、零 async、零 IO）。

/// ACP 出站响应（hermetic，不起 server）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpResponse {
    pub status: u16,
    pub body: String,
}

impl AcpResponse {
    /// JSON 响应（`status` + 原样 body）。
    pub fn json(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            body: body.into(),
        }
    }
}

/// 最小 JSON 字符串转义（`"` `\` 与 C0 控制字符）。
pub fn json_escape(s: &str) -> String {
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

/// Python `repr(float)` 等价序列化：整数浮点补 `.0`。
pub fn fmt_f64(v: f64) -> String {
    if v.fract() == 0.0 {
        format!("{v:.1}")
    } else {
        format!("{v}")
    }
}
