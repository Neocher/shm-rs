//! 写入前的凭证扫描（对应 Python `gateway_api.py::_scan_credentials`；手写匹配，不引入 regex）。
//!
//! 与 Python 有意不同：
//! - 多识别 `sk-proj-…` / `sk-ant-…`、`github_pat_…`、`ASIA…`、`AIza…`，以及 JSON 形式的
//!   `"api_key":"…"`；
//! - 多识别 `APP_SECRET：…`、`password=…`、`token: …`、`密码是 …` 这类赋值；
//! - 多识别单独的 `key: …`（如 `exa key:…`）；
//! - 除私钥头外都要求值里含数字：`api_key=YOUR_API_KEY_PLACEHOLDER` 之类的占位符、变量名不拦。

/// 规则名 + 「从位置 `i` 起是否命中」。
type Rule = (&'static str, fn(&[u8], usize) -> bool);

/// 返回命中的规则名（去重，按固定顺序）；空 = 未发现。只返回规则名，不返回原文，可以进日志。
pub fn scan_credentials(text: &str) -> Vec<&'static str> {
    let b = text.as_bytes();
    let rules: [Rule; 10] = [
        ("api_key", key_assignment),
        ("secret_assignment", secret_assignment),
        ("named_key", named_key),
        ("sk_token", sk_token),
        ("bearer_token", bearer),
        ("private_key", private_key),
        ("github_token", github),
        ("slack_token", slack),
        ("aws_access_key", aws),
        ("google_api_key", google),
    ];
    rules
        .iter()
        .filter(|(_, hit)| (0..b.len()).any(|i| hit(b, i)))
        .map(|(name, _)| *name)
        .collect()
}

fn word(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

fn word_dash(c: u8) -> bool {
    word(c) || c == b'-'
}

/// `i` 处是否为词首（前一字节不是字母数字），避免 `task-…` 命中 `sk-`。
fn at_start(b: &[u8], i: usize) -> bool {
    i == 0 || !b[i - 1].is_ascii_alphanumeric()
}

/// 从 `i` 起满足 `ok` 的最长一段。
fn run(b: &[u8], i: usize, ok: fn(u8) -> bool) -> &[u8] {
    let rest = &b[i.min(b.len())..];
    &rest[..rest.iter().position(|c| !ok(*c)).unwrap_or(rest.len())]
}

fn has_digit(s: &[u8]) -> bool {
    s.iter().any(u8::is_ascii_digit)
}

fn starts_ci(b: &[u8], i: usize, prefix: &[u8]) -> bool {
    b.get(i..i + prefix.len())
        .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
}

fn skip_ws(b: &[u8], i: usize) -> usize {
    i + run(b, i, |c| c.is_ascii_whitespace()).len()
}

/// 跳过至多一个引号（JSON 套 JSON 时引号前会有反斜杠）。
fn skip_quote(b: &[u8], i: usize) -> usize {
    let i = i + run(b, i, |c| c == b'\\').len();
    i + usize::from(matches!(b.get(i), Some(b'"' | b'\'')))
}

/// `api_key` / `secret-key` / `accesskey` … `[:=]` 值（≥16 位）。
fn key_assignment(b: &[u8], i: usize) -> bool {
    let Some(head) = [&b"api"[..], b"secret", b"access"]
        .into_iter()
        .find(|p| starts_ci(b, i, p))
    else {
        return false;
    };
    let mut j = i + head.len();
    j += usize::from(matches!(b.get(j), Some(b'_' | b'-')));
    if !starts_ci(b, j, b"key") {
        return false;
    }
    j = skip_ws(b, skip_quote(b, j + 3));
    if !matches!(b.get(j), Some(b':' | b'=')) {
        return false;
    }
    let value = run(b, skip_quote(b, skip_ws(b, j + 1)), word_dash);
    value.len() >= 16 && has_digit(value)
}

/// 赋值号：`:` `=` `：` `＝` `是` `为`；返回其后的位置。
fn skip_assign(b: &[u8], i: usize) -> Option<usize> {
    [":", "=", "：", "＝", "是", "为"]
        .iter()
        .find(|s| b[i.min(b.len())..].starts_with(s.as_bytes()))
        .map(|s| i + s.len())
}

/// `APP_SECRET：…` / `password=…` / `token: …` / `密码是 …`。
///
/// 值须同时含字母和数字：`max_token=4096`、`password=os.environ[…]` 之类不拦。
/// 口令可短（≥8 位）且可带符号；secret / token 要求 ≥16 位。
fn secret_assignment(b: &[u8], i: usize) -> bool {
    const NAMES: [(&str, bool); 8] = [
        ("password", true),
        ("passwd", true),
        ("密码", true),
        ("口令", true),
        ("secret", false),
        ("token", false),
        ("密钥", false),
        ("凭证", false),
    ];
    let Some((name, is_password)) = NAMES.iter().find(|(n, _)| starts_ci(b, i, n.as_bytes()))
    else {
        return false;
    };
    let Some(j) = skip_assign(b, skip_ws(b, skip_quote(b, i + name.len()))) else {
        return false;
    };
    let j = skip_quote(b, skip_ws(b, j));
    let (value, min) = if *is_password {
        // `~/x`、`/etc/x`、`$VAR` 是引用位置，不是口令本身。
        if matches!(b.get(j), Some(b'~' | b'/' | b'$' | b'.')) {
            return false;
        }
        (run(b, j, password_char), 8)
    } else {
        (run(b, j, word_dash), 16)
    };
    value.len() >= min && has_digit(value) && value.iter().any(u8::is_ascii_alphabetic)
}

/// 单独的 `key: …`（`exa key:…`）。「key」也常指缓存键、字段名，所以值要 ≥20 位且像随机串
/// （含字母和至少 4 个数字）。
fn named_key(b: &[u8], i: usize) -> bool {
    if !starts_ci(b, i, b"key") || (i > 0 && word_dash(b[i - 1])) {
        return false;
    }
    let Some(j) = skip_assign(b, skip_ws(b, skip_quote(b, i + 3))) else {
        return false;
    };
    let value = run(b, skip_quote(b, skip_ws(b, j)), word_dash);
    value.len() >= 20
        && value.iter().filter(|c| c.is_ascii_digit()).count() >= 4
        && value.iter().any(u8::is_ascii_alphabetic)
}

fn password_char(c: u8) -> bool {
    c.is_ascii_graphic() && !b"\"'`,;()[]{}<>\\".contains(&c)
}

/// `sk-…`：够长、含数字，且像随机串（大小写混用，或有 ≥16 位不间断的字母数字）。
/// 后一条用来放过 `sk-learn-based-pipeline-v2` 这类普通连字符短语。
fn sk_token(b: &[u8], i: usize) -> bool {
    if !b[i..].starts_with(b"sk-") || !at_start(b, i) {
        return false;
    }
    let v = run(b, i + 3, word_dash);
    let mixed = v.iter().any(u8::is_ascii_uppercase) && v.iter().any(u8::is_ascii_lowercase);
    v.len() >= 20
        && has_digit(v)
        && (mixed
            || v.split(|c| !c.is_ascii_alphanumeric())
                .any(|s| s.len() >= 16))
}

fn bearer(b: &[u8], i: usize) -> bool {
    if !starts_ci(b, i, b"bearer") || !at_start(b, i) {
        return false;
    }
    let j = skip_ws(b, i + 6);
    let v = run(b, j, |c| word_dash(c) || c == b'.');
    j > i + 6 && v.len() >= 20 && has_digit(v)
}

/// `-----BEGIN [RSA|EC|OPENSSH|ENCRYPTED …] PRIVATE KEY-----`
fn private_key(b: &[u8], i: usize) -> bool {
    if !b[i..].starts_with(b"-----BEGIN ") {
        return false;
    }
    let j = i + 11;
    let label = run(b, j, |c| c.is_ascii_uppercase() || c == b' ');
    label.ends_with(b"PRIVATE KEY") && b[j + label.len()..].starts_with(b"-----")
}

fn github(b: &[u8], i: usize) -> bool {
    if !at_start(b, i) {
        return false;
    }
    let (skip, min) = if b[i..].starts_with(b"github_pat_") {
        (11, 20)
    } else if b[i..].starts_with(b"gh")
        && matches!(b.get(i + 2), Some(b'p' | b'o' | b'u' | b's' | b'r'))
        && b.get(i + 3) == Some(&b'_')
    {
        (4, 36)
    } else {
        return false;
    };
    let v = run(b, i + skip, word);
    v.len() >= min && has_digit(v)
}

fn slack(b: &[u8], i: usize) -> bool {
    if !b[i..].starts_with(b"xox")
        || !matches!(b.get(i + 3), Some(b'b' | b'p' | b's' | b'a' | b'r'))
        || b.get(i + 4) != Some(&b'-')
    {
        return false;
    }
    let v = run(b, i + 5, word_dash);
    v.len() >= 10 && has_digit(v)
}

fn aws(b: &[u8], i: usize) -> bool {
    (b[i..].starts_with(b"AKIA") || b[i..].starts_with(b"ASIA")) && at_start(b, i) && {
        let v = run(b, i + 4, |c| c.is_ascii_uppercase() || c.is_ascii_digit());
        v.len() >= 16 && has_digit(v)
    }
}

fn google(b: &[u8], i: usize) -> bool {
    b[i..].starts_with(b"AIza") && at_start(b, i) && {
        let v = run(b, i + 4, word_dash);
        v.len() >= 35 && has_digit(v)
    }
}

#[cfg(test)]
mod tests {
    use super::scan_credentials;

    /// 样例在运行时拼接，源码里不出现完整的「密钥」，免得触发仓库侧的密钥扫描。
    fn body(n: usize) -> String {
        "a1B2c3D4e5".chars().cycle().take(n).collect()
    }

    #[test]
    fn detects_each_kind() {
        let up: String = "A1B2C3D4E5".chars().cycle().take(16).collect();
        let cases = [
            ("api_key", format!("配置 api_key = '{}'", body(16))),
            ("api_key", format!("APIKEY:{}", body(20))),
            ("api_key", format!("{{\"secret_key\": \"{}\"}}", body(16))),
            (
                "api_key",
                format!("{{\\\"api-key\\\":\\\"{}\\\"}}", body(16)),
            ),
            (
                "secret_assignment",
                format!("FEISHU_APP_ID / FEISHU_APP_SECRET：cli_{}/x", body(16)),
            ),
            (
                "secret_assignment",
                format!("{{\"app_secret\": \"{}\"}}", body(32)),
            ),
            ("secret_assignment", format!("password={}", body(8))),
            ("secret_assignment", format!("登录密码是 {}!@", body(8))),
            ("secret_assignment", format!("x.md?token={}", body(24))),
            ("named_key", format!("exa       key:{0}-a1b2-{0}", body(8))),
            ("named_key", format!("搜索 Key 是 {}", body(24))),
            ("sk_token", format!("密钥sk-{}", body(20))),
            ("sk_token", format!("sk-proj-{}", body(40))),
            ("sk_token", format!("sk-or-v1-{}", body(40).to_lowercase())),
            (
                "bearer_token",
                format!("authorization: bearer {}.x", body(20)),
            ),
            ("private_key", "-----BEGIN PRIVATE KEY-----".to_string()),
            (
                "private_key",
                "-----BEGIN OPENSSH PRIVATE KEY-----".to_string(),
            ),
            ("github_token", format!("ghp_{}", body(36))),
            ("github_token", format!("github_pat_{}", body(30))),
            ("slack_token", format!("xoxb-{}", body(12))),
            ("aws_access_key", format!("AKIA{up}")),
            ("google_api_key", format!("AIza{}", body(35))),
        ];
        for (rule, text) in cases {
            assert_eq!(scan_credentials(&text), vec![rule], "{text}");
        }
    }

    #[test]
    fn ignores_ordinary_text() {
        for text in [
            "",
            "api_key 存在 ~/.config 里，不要写进记忆",
            "API_KEY=YOUR_API_KEY_PLACEHOLDER",
            "api_key: ${OPENAI_API_KEY}",
            "sk-xxxxxxxxxxxxxxxxxxxxxxxx",
            "sk-learn-based-pipeline-v2-final",
            "task-20261228a1b2c3d4e5f6a7b8",
            "cache key: shm-memory-retrieve-v2",
            "key: value, primary key = 20261231160000000000",
            "max_token=4096, token: 20261231160000000",
            "password=os.environ['DB_PASSWORD_1']",
            "password: ~/.config/app1/secret2.txt",
            "APP_SECRET=${FEISHU_APP_SECRET_V2_FROM_ENV}",
            "密码：见 vault2024 里的条目",
            "密钥是放在 .env 里的，凭证为空时返回 503",
            "Bearer token 要放在 Authorization 头里",
            "Bearer SHM_AUTH_TOKENS_PLACEHOLDER",
            "-----BEGIN PUBLIC KEY-----",
            "提交 066d0b0，二进制 md5 f37994e8c9637a520931d4df2f8d3f69",
            "ep:pi:18b5f3c2a1d4e5f6-12345:7",
        ] {
            assert!(scan_credentials(text).is_empty(), "{text}");
        }
    }

    /// 任意截断位置都不越界。
    #[test]
    fn never_panics_on_truncated_input() {
        let text = format!(
            "api_key=\"{0}\" 密码是 {0} app_secret：{0} token= sk- bearer -----BEGIN RSA PRIVATE KEY----- ghp_ xoxb- AKIA AIza github_pat_",
            body(16)
        );
        for i in (0..=text.len()).filter(|i| text.is_char_boundary(*i)) {
            scan_credentials(&text[..i]);
            scan_credentials(&text[i..]);
        }
    }
}
