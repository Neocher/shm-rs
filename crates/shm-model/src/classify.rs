//! SHM-RS M1 modality 文本分类器（TASK-20261225-01）。
//!
//! 真值唯一来源：`core/modality_rules.py::classify`（L40-69），五值闭域
//! `{actual, planned, wish, inferred, in_talks}`，序贯匹配 ①~⑦。本实现为 test-backed
//! 手写等价（P1：不 Verus 证明），返回类型 `Modality` 编译期保证恒合法（5 变体之一），
//! 无 `Err`、不 panic、零 IO、零系统时钟、零外部 crate。
//!
//! 漂移备案（P6）：任务单措辞「plan/offer/did」中的 `offer`/`did` 在真值中不存在，
//! 以 Python L40-69 为权威，不实现这两个标记。

use crate::modality::Modality;

/// `\w` 近似（P2）：Python `\w` ≈ Unicode 字母/数字/下划线，此处用
/// `is_alphanumeric() || '_'` 近似。golden 全 ASCII，非 ASCII 仅 smoke。
#[inline]
fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// 词边界 `\b`：前一字符非 word 或串首，且当前字符为 word。
#[inline]
fn boundary_before(t: &[char], i: usize) -> bool {
    i == 0 || !is_word_char(t[i - 1])
}

/// `\b` 尾边界：当前位置为串尾，或当前字符非 word。
#[inline]
fn boundary_after(t: &[char], i: usize) -> bool {
    i == t.len() || !is_word_char(t[i])
}

/// 判断 `t[i..]` 是否以 ASCII 词 `s` 开头（关键词全 ASCII，逐字节等价逐 char）。
fn starts_with(t: &[char], i: usize, s: &str) -> bool {
    let bytes = s.as_bytes();
    if i + bytes.len() > t.len() {
        return false;
    }
    bytes
        .iter()
        .enumerate()
        .all(|(k, &b)| t[i + k] == b as char)
}

/// ① `\bhad\s+planned\b` —— 过去完成时已执行 → actual。
fn has_had_planned(t: &[char]) -> bool {
    let mut i = 0;
    while i < t.len() {
        if boundary_before(t, i) && starts_with(t, i, "had") {
            let mut j = i + 3;
            // `\s+`：至少一个空白
            if j < t.len() && t[j].is_whitespace() {
                while j < t.len() && t[j].is_whitespace() {
                    j += 1;
                }
                if starts_with(t, j, "planned") && boundary_after(t, j + 7) {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

/// ③ `\bif\s+(?:you|they|we|anyone)\s+want\w*\b.*$` —— 返回首匹配起点（`.`*$` 删到串尾）。
fn rhetorical_start(t: &[char]) -> Option<usize> {
    let pronouns: [&str; 4] = ["you", "they", "we", "anyone"];
    let mut i = 0;
    while i < t.len() {
        if boundary_before(t, i) && starts_with(t, i, "if") {
            let mut j = i + 2;
            if j < t.len() && t[j].is_whitespace() {
                while j < t.len() && t[j].is_whitespace() {
                    j += 1;
                }
                for pro in pronouns.iter() {
                    if starts_with(t, j, pro) {
                        let mut k = j + pro.len();
                        if k < t.len() && t[k].is_whitespace() {
                            while k < t.len() && t[k].is_whitespace() {
                                k += 1;
                            }
                            if starts_with(t, k, "want") {
                                // `want\w*` 后必为串尾或非 word，`\b` 恒成立，无需再查。
                                return Some(i);
                            }
                        }
                        break; // 同一位置至多一个代词可匹配
                    }
                }
            }
        }
        i += 1;
    }
    None
}

/// ④ `\b(?:going to|plan\w*\s+to)\b` —— 计划。
fn has_plan(t: &[char]) -> bool {
    let mut i = 0;
    while i < t.len() {
        if boundary_before(t, i) {
            // `going to`：字面单空格
            if starts_with(t, i, "going") {
                let j = i + 5;
                if j < t.len()
                    && t[j] == ' '
                    && starts_with(t, j + 1, "to")
                    && boundary_after(t, j + 1 + 2)
                {
                    return true;
                }
            }
            // `plan\w*\s+to`
            if starts_with(t, i, "plan") {
                let mut j = i + 4;
                while j < t.len() && is_word_char(t[j]) {
                    j += 1; // `\w*`
                }
                if j < t.len() && t[j].is_whitespace() {
                    let mut k = j;
                    while k < t.len() && t[k].is_whitespace() {
                        k += 1; // `\s+`
                    }
                    if starts_with(t, k, "to") && boundary_after(t, k + 2) {
                        return true;
                    }
                }
            }
        }
        i += 1;
    }
    false
}

/// ⑤ `\b(?:wish\w*|hope\w*|aspire\w*|would)\b` —— 愿望。
fn has_wish(t: &[char]) -> bool {
    let mut i = 0;
    while i < t.len() {
        if boundary_before(t, i) {
            for stem in ["wish", "hope", "aspire"].iter() {
                if starts_with(t, i, stem) {
                    let mut j = i + stem.len();
                    while j < t.len() && is_word_char(t[j]) {
                        j += 1; // `\w*`
                    }
                    if boundary_after(t, j) {
                        return true;
                    }
                }
            }
            if starts_with(t, i, "would") && boundary_after(t, i + 5) {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// ⑥ `\b(?:i think|i believe|i guess|i suppose|maybe|probably|seems?|appears?|likely|could be)\b`
/// —— 推断标记。`i think`/`could be` 中间为字面单空格（与 Python 1:1）。
fn has_inferred(t: &[char]) -> bool {
    let i_verbs: [&str; 4] = ["think", "believe", "guess", "suppose"];
    let mut i = 0;
    while i < t.len() {
        if boundary_before(t, i) {
            // `i ` + 动词：字面单空格
            if t[i] == 'i' && i + 1 < t.len() && t[i + 1] == ' ' {
                let j = i + 2;
                for verb in i_verbs.iter() {
                    if starts_with(t, j, verb) && boundary_after(t, j + verb.len()) {
                        return true;
                    }
                }
            }
            if starts_with(t, i, "maybe") && boundary_after(t, i + 5) {
                return true;
            }
            if starts_with(t, i, "probably") && boundary_after(t, i + 8) {
                return true;
            }
            if starts_with(t, i, "likely") && boundary_after(t, i + 6) {
                return true;
            }
            if starts_with(t, i, "seem") {
                let mut j = i + 4;
                if j < t.len() && t[j] == 's' {
                    j += 1; // `seems?`
                }
                if boundary_after(t, j) {
                    return true;
                }
            }
            if starts_with(t, i, "appear") {
                let mut j = i + 6;
                if j < t.len() && t[j] == 's' {
                    j += 1; // `appears?`
                }
                if boundary_after(t, j) {
                    return true;
                }
            }
            if starts_with(t, i, "could") {
                let j = i + 5;
                if j < t.len()
                    && t[j] == ' '
                    && starts_with(t, j + 1, "be")
                    && boundary_after(t, j + 1 + 2)
                {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

/// 文本 → 五值闭域模态（确定性规则，恒返回合法 `Modality`，无 Err、不 panic）。
///
/// 序贯匹配：①`\bhad\s+planned\b`→actual；②`"in talks"`→in_talks；③剥离修辞
/// `if (you|they|we|anyone) want...` 尾从句；④计划；⑤愿望；⑥推断；⑦默认 actual。
pub fn classify(text: &str) -> Modality {
    let lower = text.to_lowercase();
    let t: Vec<char> = lower.chars().collect();

    // 空 / 仅空白（Python `not t.strip()`）
    if lower.trim().is_empty() {
        return Modality::Actual;
    }
    // ① 完成时已执行
    if has_had_planned(&t) {
        return Modality::Actual;
    }
    // ② 洽谈态（无边界子串）
    if lower.contains("in talks") {
        return Modality::InTalks;
    }
    // ③ 剥离修辞条件
    let core: Vec<char> = match rhetorical_start(&t) {
        Some(start) => t[..start].to_vec(),
        None => t.clone(),
    };
    // ④ 计划
    if has_plan(&core) {
        return Modality::Planned;
    }
    // ⑤ 愿望
    if has_wish(&core) {
        return Modality::Wish;
    }
    // ⑥ 推断
    if has_inferred(&core) {
        return Modality::Inferred;
    }
    // ⑦ 默认
    Modality::Actual
}
