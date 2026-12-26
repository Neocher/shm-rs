//! `/query` 只读白名单（手写，零 regex），逐字节对齐 `api/routes/system.py:341-376`。
//!
//! 三步：(1) 剥离字符串字面量（`"..."`/`'...'`/`` `...` ``）与注释（`//`/`/* */`/`--`，
//! `/* */` 跨行，等价 Python `re.DOTALL`）；(2) 要求剥离后以只读子句
//! `OPTIONAL MATCH` / `MATCH` 开头（大小写不敏感，词边界）；(3) 拒绝写关键字表
//! （大小写不敏感，词边界）。

/// 白名单拒绝原因。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryBlock {
    /// 非只读入口（非 `MATCH`/`OPTIONAL MATCH` 开头）。
    NotReadOnly,
    /// 命中写关键字（大写关键字名）。
    WriteKeyword(String),
}

/// 只读白名单校验。
pub fn validate_readonly_query(query: &str) -> Result<(), QueryBlock> {
    let stripped = strip(query);
    if !leading_ok(&stripped) {
        return Err(QueryBlock::NotReadOnly);
    }
    if let Some(kw) = find_write_keyword(&stripped) {
        return Err(QueryBlock::WriteKeyword(kw));
    }
    Ok(())
}

/// 剥离字符串字面量与注释（等价 Python
/// `re.sub(r'"[^"]*"|\'[^\']*\'|`[^`]*`|//[^\n]*|/\*.*?\*/|--[^\n]*', '', q, flags=re.DOTALL)`）。
///
/// 各模式按顺序在当前位置尝试，命中即整体移除；未闭合的引号/注释按「非匹配」保留原字符。
fn strip(query: &str) -> String {
    let chars: Vec<char> = query.chars().collect();
    let mut out = String::with_capacity(query.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '"' {
            if let Some(end) = find_char(&chars, i + 1, '"') {
                i = end + 1;
                continue;
            }
        } else if c == '\'' {
            if let Some(end) = find_char(&chars, i + 1, '\'') {
                i = end + 1;
                continue;
            }
        } else if c == '`' {
            if let Some(end) = find_char(&chars, i + 1, '`') {
                i = end + 1;
                continue;
            }
        } else if c == '/' && chars.get(i + 1) == Some(&'/') {
            // `//[^\n]*`（不含换行）
            let mut j = i + 2;
            while j < chars.len() && chars[j] != '\n' {
                j += 1;
            }
            i = j;
            continue;
        } else if c == '/' && chars.get(i + 1) == Some(&'*') {
            // `/\*.*?\*/`（非贪婪，DOTALL）
            let mut j = i + 2;
            while j + 1 < chars.len() && !(chars[j] == '*' && chars[j + 1] == '/') {
                j += 1;
            }
            if j + 1 < chars.len() {
                i = j + 2;
                continue;
            }
        } else if c == '-' && chars.get(i + 1) == Some(&'-') {
            // `--[^\n]*`（不含换行）
            let mut j = i + 2;
            while j < chars.len() && chars[j] != '\n' {
                j += 1;
            }
            i = j;
            continue;
        }
        out.push(c);
        i += 1;
    }
    out
}

/// 从 `start` 起找下一个 `target` 字符的下标；找不到 → `None`。
fn find_char(chars: &[char], start: usize, target: char) -> Option<usize> {
    (start..chars.len()).find(|&i| chars[i] == target)
}

/// `^\s*(?:OPTIONAL\s+MATCH|MATCH)\b`（大小写不敏感）。
fn leading_ok(stripped: &str) -> bool {
    let s = stripped.trim_start();
    let lower = s.to_ascii_lowercase();
    if let Some(after_opt) = lower.strip_prefix("optional") {
        let trimmed = after_opt.trim_start_matches(char::is_whitespace);
        // `\s+`：OPTIONAL 与 MATCH 之间至少一个空白。
        if trimmed.len() < after_opt.len()
            && let Some(after_match) = trimmed.strip_prefix("match")
        {
            return word_boundary_after(after_match);
        }
        return false;
    }
    if let Some(after_match) = lower.strip_prefix("match") {
        return word_boundary_after(after_match);
    }
    false
}

/// `\b` 词边界：rest 为空或首字符非词字符（字母/数字/下划线）。
fn word_boundary_after(rest: &str) -> bool {
    rest.chars().next().is_none_or(|c| !is_word_char(c))
}

/// 写关键字表（含 `LOAD CSV` 多词，`\s+` 分隔）。
const WRITE_KEYWORDS: &[&str] = &[
    "CREATE", "DELETE", "SET", "DROP", "MERGE", "REMOVE", "DETACH", "INSERT", "CALL", "COPY",
    "ALTER", "TRUNCATE",
];

/// `\b` 词字符（等价 Python `re.UNICODE` 的 `\w`）。
fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// 在剥离后的串上找第一个（最左）写关键字命中（词边界，大小写不敏感）。
fn find_write_keyword(stripped: &str) -> Option<String> {
    let lower = stripped.to_ascii_lowercase();
    let chars: Vec<(usize, char)> = lower.char_indices().collect();
    let mut i = 0;
    while i < chars.len() {
        let (pos, c) = chars[i];
        let at_word_start = is_word_char(c) && (i == 0 || !is_word_char(chars[i - 1].1));
        if at_word_start {
            for kw in WRITE_KEYWORDS {
                if lower[pos..].starts_with(&kw.to_ascii_lowercase()) {
                    let end = pos + kw.len();
                    if word_boundary_after(&lower[end..]) {
                        return Some(kw.to_string());
                    }
                }
            }
            // `LOAD\s+CSV\b`
            if lower[pos..].starts_with("load") {
                let after_load = &lower[pos + 4..];
                let ws =
                    after_load.len() - after_load.trim_start_matches(char::is_whitespace).len();
                if ws > 0 {
                    let after_ws = after_load.trim_start_matches(char::is_whitespace);
                    if after_ws.starts_with("csv") {
                        let end = pos + 4 + ws + 3;
                        if word_boundary_after(&lower[end..]) {
                            return Some("LOAD CSV".to_string());
                        }
                    }
                }
            }
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_strings_and_comments() {
        assert_eq!(
            strip(r#"MATCH (n) RETURN "DELETE""#),
            r#"MATCH (n) RETURN "#
        );
        assert_eq!(strip("MATCH (n) /* x */ DELETE n"), "MATCH (n)  DELETE n");
        assert_eq!(strip("MATCH (n) // c\nDELETE n"), "MATCH (n) \nDELETE n");
        assert_eq!(strip("MATCH (n) -- c\nDELETE n"), "MATCH (n) \nDELETE n");
        assert_eq!(strip("MATCH 'a' (n)"), "MATCH  (n)");
        assert_eq!(strip("MATCH `b` (n)"), "MATCH  (n)");
        // 未闭合引号：保留原字符
        assert_eq!(strip("MATCH \"unterminated"), "MATCH \"unterminated");
    }

    #[test]
    fn leading_matches() {
        assert!(leading_ok("MATCH (n) RETURN n"));
        assert!(leading_ok("  match (n)"));
        assert!(leading_ok("OPTIONAL MATCH (n)"));
        assert!(leading_ok("\toptional\nmatch (n)"));
        assert!(!leading_ok("MATCHES (n)"));
        assert!(!leading_ok("RETURN 1"));
        assert!(!leading_ok(""));
    }

    #[test]
    fn write_keyword_detection() {
        assert_eq!(
            find_write_keyword("MATCH (n) DELETE n"),
            Some("DELETE".to_string())
        );
        assert_eq!(
            find_write_keyword("MATCH (n) delete n"),
            Some("DELETE".to_string())
        );
        assert_eq!(
            find_write_keyword("LOAD CSV FROM x"),
            Some("LOAD CSV".to_string())
        );
        assert_eq!(find_write_keyword("MATCH (n) RETURN n"), None);
        // 词边界：XDROP 不命中
        assert_eq!(find_write_keyword("MATCH (n) XDROP n"), None);
    }
}
