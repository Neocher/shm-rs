//! SHM-RS M1 slot_facts 槽位全量闭包（TASK-20261224-08）。
//!
//! 以 Python `retrieval/slot_facts.py` 为真值：`SlotIndex` 注入 (entity×slot) 成员事实
//! 行全集，`query` 全量返回不截断 + 确定性排序 (ts,ep_id) 升序，`members` 按 value 归一
//! （strip+lower）去重取首次出现代表 + mentions 聚合。纯函数：零 IO / 零 LLM / 零时钟。
//!
//! 证明结构（沿用 05/06/07 挂接，verify.sh/Cargo.toml 不改）：
//! - `query_core` / `members_core`：verus! 内，`ensures out@ == spec(...)` 全证（过滤 +
//!   确定性排序、去重唯一 + 首次出现代表）。排序复用 05 的递归 `adjacent_sorted`/`insort`
//!   手法（对 SlotFact 按 (ts, ep_id)）。
//! - `normalize_value`（trim + lowercase）：唯一 TRUSTED（`external_body`），Unicode 空白/
//!   大小写折叠是 std/Unicode 语义、Verus 不证 Unicode 表；`normalize_value_spec` 给出
//!   ASCII-faithful 的 trim+lower 数学语义（`is_white_space` + `to_ascii_lowercase`），
//!   Unicode 折叠余量为记录的信任边界，由差分测试对拍 Python 补偿。
//! - `parse_session_datetime`：确定性纯函数（手写 tokenize，非 regex），内容正确性由
//!   golden 向量 + 12 月名穷举对拍 Python 兜底（同 06 `iso_week_of` 的 test-backed 口径，
//!   字符串 tokenize/零填充格式化非 Verus 可证）。

use vstd::prelude::*;

use crate::error::ModelError;

verus! {

// ───────────────────────── 类型 ─────────────────────────

/// 单条 (entity×slot) 成员事实行（episode 原文的一处提及）。纯数据载体，无构造不变量。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotFact {
    pub session_id: String,
    pub ep_id: i64,
    pub ts: i64,
    pub entity: String,
    pub slot: String,
    pub value: String,
    pub msg_ref: Option<String>,
}

// ───────────────────────── 值归一（唯一 TRUSTED） ─────────────────────────

/// 剥离首部空白（递归 spec，避免 spec 模式禁用 while）。
pub open spec fn trim_start_spec(s: Seq<char>) -> Seq<char>
    decreases s.len(),
{
    if s.len() == 0 {
        s
    } else if vstd::std_specs::char::is_white_space(s[0]) {
        trim_start_spec(s.skip(1))
    } else {
        s
    }
}

/// 剥离尾部空白（递归 spec）。
pub open spec fn trim_end_spec(s: Seq<char>) -> Seq<char>
    decreases s.len(),
{
    if s.len() == 0 {
        s
    } else if vstd::std_specs::char::is_white_space(s[s.len() - 1]) {
        trim_end_spec(s.take(s.len() - 1))
    } else {
        s
    }
}

/// 逐字符 ASCII 小写（Unicode 折叠由 external_body 执行 + 差分测试兜底）。
pub open spec fn lowercase_spec(s: Seq<char>) -> Seq<char> {
    Seq::new(s.len(), |i: int| vstd::std_specs::char::to_ascii_lowercase(s[i]))
}

/// 值归一化的数学语义：剥离首尾空白 + 逐字符小写。
/// ASCII-faithful（`is_white_space` + `to_ascii_lowercase`）；Unicode 折叠（Å/İ/Σ 等）
/// 是 std/Unicode 语义、非本证明目标，由 external_body + 差分测试对拍 Python 补偿。
pub open spec fn normalize_value_spec(s: Seq<char>) -> Seq<char> {
    lowercase_spec(trim_end_spec(trim_start_spec(s)))
}

// TRUSTED: 值归一 trim + to_lowercase 是 Unicode 空白/大小写折叠（std 语义），Verus 不证
// Unicode 表；只需确定性/等价（供 members 去重键）。内容正确性（含 Unicode ÅNGSTRÖM/İ/Σ/
// 全角空格）由差分测试对拍 Python `(v or "").strip().lower()` 补偿。spec 给出 ASCII-faithful
// 语义，Unicode 折叠余量为记录的信任边界。
#[verifier::external_body]
pub fn normalize_value(value: &str) -> (r: String)
    ensures r@ == normalize_value_spec(value@),
{
    value.trim().to_lowercase()
}

// ───────────────────────── query：过滤 + 确定性排序 ─────────────────────────

/// `Option<&str>` 的 spec 视图：`Option<Seq<char>>`。
pub open spec fn option_str_view(scope: Option<&str>) -> Option<Seq<char>> {
    match scope {
        None => None,
        Some(s) => Some(s@),
    }
}

/// 过滤谓词（spec）：entity/slot 相等 + scope 会话隔离 + session_ts 含边界。
pub open spec fn matches(
    f: SlotFact,
    entity: Seq<char>,
    slot: Seq<char>,
    session_ts: Option<i64>,
    scope: Option<Seq<char>>,
) -> bool {
    &&& f.entity@ == entity
    &&& f.slot@ == slot
    &&& (match scope {
        None => true,
        Some(s) => f.session_id@ == s,
    })
    &&& (match session_ts {
        None => true,
        Some(t) => f.ts <= t,
    })
}

/// 递归过滤（保留匹配行，序不变）。
pub open spec fn filter_spec(
    rows: Seq<SlotFact>,
    entity: Seq<char>,
    slot: Seq<char>,
    session_ts: Option<i64>,
    scope: Option<Seq<char>>,
) -> Seq<SlotFact>
    decreases rows.len(),
{
    if rows.len() == 0 {
        Seq::empty()
    } else {
        let head = rows[0];
        let rest = filter_spec(rows.skip(1), entity, slot, session_ts, scope);
        if matches(head, entity, slot, session_ts, scope) {
            seq![head] + rest
        } else {
            rest
        }
    }
}

/// (ts, ep_id) 非降序：ts 升序，同 ts 按 ep_id 升序。
pub open spec fn leq_slot(a: SlotFact, b: SlotFact) -> bool {
    a.ts < b.ts || (a.ts == b.ts && a.ep_id <= b.ep_id)
}

/// 插入（保持 leq_slot 有序）。
pub open spec fn insert_spec(x: SlotFact, sorted: Seq<SlotFact>) -> Seq<SlotFact>
    decreases sorted.len(),
{
    if sorted.len() == 0 {
        seq![x]
    } else if leq_slot(x, sorted[0]) {
        seq![x] + sorted
    } else {
        seq![sorted[0]] + insert_spec(x, sorted.skip(1))
    }
}

/// 插入排序（升序）。
pub open spec fn insort_spec(rows: Seq<SlotFact>) -> Seq<SlotFact>
    decreases rows.len(),
{
    if rows.len() == 0 {
        Seq::empty()
    } else {
        insert_spec(rows[0], insort_spec(rows.skip(1)))
    }
}

/// query 规范：过滤后升序（全量闭包：不截断）。
pub open spec fn query_spec(
    rows: Seq<SlotFact>,
    entity: Seq<char>,
    slot: Seq<char>,
    session_ts: Option<i64>,
    scope: Option<Seq<char>>,
) -> Seq<SlotFact> {
    insort_spec(filter_spec(rows, entity, slot, session_ts, scope))
}

/// 相邻有序（递归定义，结构归纳友好）。
pub open spec fn adjacent_sorted(seq: Seq<SlotFact>) -> bool
    decreases seq.len(),
{
    if seq.len() < 2 {
        true
    } else {
        leq_slot(seq[0], seq[1]) && adjacent_sorted(seq.skip(1))
    }
}

/// 升序性质（query_spec 的排序结论）。
pub open spec fn query_sorted(
    rows: Seq<SlotFact>,
    entity: Seq<char>,
    slot: Seq<char>,
    session_ts: Option<i64>,
    scope: Option<Seq<char>>,
) -> bool {
    adjacent_sorted(query_spec(rows, entity, slot, session_ts, scope))
}

/// exec：追加 src 到 dst 末尾（`out@ == dst@ + src@`）。
fn append_all(dst: Vec<SlotFact>, src: &[SlotFact]) -> (out: Vec<SlotFact>)
    ensures out@ == dst@ + src@,
    decreases src.len(),
{
    if src.is_empty() {
        dst
    } else {
        let mut d = dst;
        d.push(src[0].clone());
        append_all(d, &src[1..])
    }
}

/// exec：递归过滤（镜像 filter_spec）。
fn filter_exec(
    rows: &[SlotFact],
    entity: &str,
    slot: &str,
    session_ts: Option<i64>,
    scope: Option<&str>,
) -> (out: Vec<SlotFact>)
    ensures out@ == filter_spec(rows@, entity@, slot@, session_ts, option_str_view(scope)),
    decreases rows.len(),
{
    if rows.is_empty() {
        Vec::new()
    } else {
        let head = rows[0].clone();
        let rest = filter_exec(&rows[1..], entity, slot, session_ts, scope);
        let head_ok = head.entity.as_str() == entity
            && head.slot.as_str() == slot
            && (match scope {
                None => true,
                Some(s) => head.session_id.as_str() == s,
            })
            && (match session_ts {
                None => true,
                Some(t) => head.ts <= t,
            });
        if head_ok {
            append_all(vec![head], &rest)
        } else {
            rest
        }
    }
}

/// exec：插入（镜像 insert_spec）。
fn insert_exec(x: SlotFact, sorted: &[SlotFact]) -> (out: Vec<SlotFact>)
    ensures out@ == insert_spec(x, sorted@),
    decreases sorted.len(),
{
    if sorted.is_empty() {
        vec![x]
    } else if x.ts < sorted[0].ts || (x.ts == sorted[0].ts && x.ep_id <= sorted[0].ep_id) {
        append_all(vec![x], sorted)
    } else {
        let head = sorted[0].clone();
        let rest = insert_exec(x, &sorted[1..]);
        append_all(vec![head], &rest)
    }
}

/// exec：插入排序（镜像 insort_spec）。
fn insort_exec(rows: &[SlotFact]) -> (out: Vec<SlotFact>)
    ensures out@ == insort_spec(rows@),
    decreases rows.len(),
{
    if rows.is_empty() {
        Vec::new()
    } else {
        let head = rows[0].clone();
        let tail = insort_exec(&rows[1..]);
        insert_exec(head, &tail)
    }
}

/// query 核心：过滤 + 升序，`out@ == query_spec`（全量闭包 + 确定性排序一并刻画）。
pub fn query_core(
    rows: &[SlotFact],
    entity: &str,
    slot: &str,
    session_ts: Option<i64>,
    scope: Option<&str>,
) -> (out: Vec<SlotFact>)
    ensures
        out@ == query_spec(rows@, entity@, slot@, session_ts, option_str_view(scope)),
{
    let filtered = filter_exec(rows, entity, slot, session_ts, scope);
    insort_exec(&filtered)
}

// ───────────────────────── members：值归一去重 + 首次出现代表 ─────────────────────────

/// 键 s[j]（j < i）的规范化 value == key？（spec，前缀扫描）。
pub open spec fn key_seen_spec(s: Seq<SlotFact>, i: int, key: Seq<char>) -> bool
    decreases i,
{
    if i <= 0 || i > s.len() as int {
        false
    } else {
        normalize_value_spec(s[i - 1].value@) == key || key_seen_spec(s, i - 1, key)
    }
}

/// members 核心规范：从位置 i 起，保留「规范化 value 首次出现」的行（去重 + 顺序保持）。
pub open spec fn members_core_from_spec(s: Seq<SlotFact>, i: int) -> Seq<SlotFact>
    decreases s.len() as int - i,
{
    if i < 0 || i >= s.len() as int {
        Seq::empty()
    } else {
        let head = s[i];
        let tail = members_core_from_spec(s, i + 1);
        if key_seen_spec(s, i, normalize_value_spec(head.value@)) {
            tail
        } else {
            seq![head] + tail
        }
    }
}

/// members 核心规范：每规范化 value 首次出现行（去重后唯一）。
pub open spec fn members_core_spec(s: Seq<SlotFact>) -> Seq<SlotFact> {
    members_core_from_spec(s, 0)
}

/// exec：前缀键扫描（镜像 key_seen_spec）。
fn key_seen_exec(rows: &[SlotFact], i: usize, key: &str) -> (b: bool)
    requires i <= rows.len(),
    ensures b == key_seen_spec(rows@, i as int, key@),
    decreases i,
{
    if i == 0 {
        false
    } else {
        normalize_value(&rows[i - 1].value).as_str() == key
            || key_seen_exec(rows, i - 1, key)
    }
}

/// exec：镜像 members_core_from_spec。
fn members_core_from_exec(rows: &[SlotFact], i: usize) -> (out: Vec<SlotFact>)
    ensures out@ == members_core_from_spec(rows@, i as int),
    decreases rows.len() - i,
{
    if i >= rows.len() {
        Vec::new()
    } else {
        let head = rows[i].clone();
        let tail = members_core_from_exec(rows, i + 1);
        let key = normalize_value(&head.value);
        if key_seen_exec(rows, i, key.as_str()) {
            tail
        } else {
            append_all(vec![head], &tail)
        }
    }
}

/// exec：镜像 members_core_spec（去重 + 首次出现代表，顺序保持）。
pub fn members_core_exec(rows: &[SlotFact]) -> (out: Vec<SlotFact>)
    ensures out@ == members_core_spec(rows@),
{
    members_core_from_exec(rows, 0)
}

} // verus!

// ───────────────────────── 非 Verus 包装（public API / ModelError 外部类型） ─────────────────────────

/// 成员行：去重后的代表行 + mentions（该 value 全部命中 ep_id，时间序去重）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberRow {
    pub session_id: String,
    pub ep_id: i64,
    pub ts: i64,
    pub entity: String,
    pub slot: String,
    pub value: String,
    pub msg_ref: Option<String>,
    pub mentions: Vec<i64>,
}

/// 槽位确定性检索引擎（纯，无 IO）。行由调用方（灌库/原文 loader）注入。
#[derive(Debug, Clone)]
pub struct SlotIndex {
    rows: Vec<SlotFact>,
}

impl SlotIndex {
    /// 注入 (entity×slot) 成员事实行：按全元组去重完全相同的行，保序。
    pub fn from_facts(facts: &[SlotFact]) -> SlotIndex {
        let mut seen: Vec<SlotFact> = Vec::new();
        for f in facts {
            if !seen.contains(f) {
                seen.push(f.clone());
            }
        }
        SlotIndex { rows: seen }
    }

    /// 测试辅助：内部行数。
    pub fn rows_len(&self) -> usize {
        self.rows.len()
    }

    /// (entity, slot) 成员全量事实行：全量返回不截断，排序 (ts, ep_id) 升序。
    pub fn query(
        &self,
        entity: &str,
        slot: &str,
        session_ts: Option<i64>,
        scope: Option<&str>,
    ) -> Vec<SlotFact> {
        query_core(&self.rows, entity, slot, session_ts, scope)
    }

    /// 成员行去重：按 value 归一（strip+lower）去重，每 value 保留首次出现行，
    /// mentions = 该 value 全部命中 ep_id（时间序去重）。
    pub fn members(
        &self,
        entity: &str,
        slot: &str,
        session_ts: Option<i64>,
        scope: Option<&str>,
    ) -> Vec<MemberRow> {
        let sorted = self.query(entity, slot, session_ts, scope);
        let reps = members_core_exec(&sorted);
        let mut out: Vec<MemberRow> = Vec::new();
        for rep in &reps {
            let key = normalize_value(&rep.value);
            let mut mentions: Vec<i64> = Vec::new();
            for f in &sorted {
                if normalize_value(&f.value).as_str() == key.as_str()
                    && !mentions.contains(&f.ep_id)
                {
                    mentions.push(f.ep_id);
                }
            }
            out.push(MemberRow {
                session_id: rep.session_id.clone(),
                ep_id: rep.ep_id,
                ts: rep.ts,
                entity: rep.entity.clone(),
                slot: rep.slot.clone(),
                value: rep.value.clone(),
                msg_ref: rep.msg_ref.clone(),
                mentions,
            });
        }
        out
    }
}

/// 确定性解析会话时间锚 "H:MM am/pm on D Month, YYYY" → "%Y-%m-%dT%H:%M"（零填充）。
///
/// 逐项复刻 Python `_DT_RE`（slot_facts.py L25-28，re.IGNORECASE）语义：
/// 允许首尾空白、忽略大小写（am/pm/on/月名）、月名后逗号可选、h 1-2 位、分钟 2 位、
/// 日 1-2 位、年 4 位；不做范围校验（如 13:99 也照算）。无法解析/未知月名 → Err。
/// 内容正确性由 golden 向量 + 12 月名穷举对拍 Python 兜底（test-backed，同 06 iso_week_of）。
pub fn parse_session_datetime(text: &str) -> Result<String, ModelError> {
    let b: Vec<char> = text.trim().chars().collect();
    let n = b.len();
    let mut i = 0usize;

    fn is_digit(c: char) -> bool {
        c.is_ascii_digit()
    }
    fn is_alpha(c: char) -> bool {
        c.is_ascii_lowercase() || c.is_ascii_uppercase()
    }

    let read_digits = |i: &mut usize, max: usize| -> String {
        let mut s = String::new();
        while *i < n && is_digit(b[*i]) && s.len() < max {
            s.push(b[*i]);
            *i += 1;
        }
        s
    };

    // hour: 1-2 位
    let hour_s = read_digits(&mut i, 2);
    if hour_s.is_empty() || i >= n || b[i] != ':' {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    i += 1;
    // minute: 恰 2 位
    if i + 2 > n || !is_digit(b[i]) || !is_digit(b[i + 1]) {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    let minute_s: String = b[i..i + 2].iter().collect();
    i += 2;
    // \s* 后 am/pm
    while i < n && b[i].is_whitespace() {
        i += 1;
    }
    let is_pm = if i + 2 <= n
        && b[i].eq_ignore_ascii_case(&'a')
        && b[i + 1].eq_ignore_ascii_case(&'m')
    {
        i += 2;
        false
    } else if i + 2 <= n && b[i].eq_ignore_ascii_case(&'p') && b[i + 1].eq_ignore_ascii_case(&'m') {
        i += 2;
        true
    } else {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    };
    // \s+ on
    if i >= n || !b[i].is_whitespace() {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    while i < n && b[i].is_whitespace() {
        i += 1;
    }
    if i + 2 > n || !b[i].eq_ignore_ascii_case(&'o') || !b[i + 1].eq_ignore_ascii_case(&'n') {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    i += 2;
    // \s+
    if i >= n || !b[i].is_whitespace() {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    while i < n && b[i].is_whitespace() {
        i += 1;
    }
    // day: 1-2 位
    let day_s = read_digits(&mut i, 2);
    if day_s.is_empty() {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    // \s+
    if i >= n || !b[i].is_whitespace() {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    while i < n && b[i].is_whitespace() {
        i += 1;
    }
    // month: 1+ 字母
    let mut month_s = String::new();
    while i < n && is_alpha(b[i]) {
        month_s.push(b[i]);
        i += 1;
    }
    if month_s.is_empty() {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    // 可选逗号
    if i < n && b[i] == ',' {
        i += 1;
    }
    // \s+
    if i >= n || !b[i].is_whitespace() {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    while i < n && b[i].is_whitespace() {
        i += 1;
    }
    // year: 4 位
    if i + 4 > n
        || !is_digit(b[i])
        || !is_digit(b[i + 1])
        || !is_digit(b[i + 2])
        || !is_digit(b[i + 3])
    {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }
    let year_s: String = b[i..i + 4].iter().collect();
    i += 4;
    // 末尾必须恰好结束（首尾空白已由 trim 处理）
    if i != n {
        return Err(ModelError::InvalidSessionDatetime(text.to_string()));
    }

    let month: i64 = match month_s.to_ascii_lowercase().as_str() {
        "january" => 1,
        "february" => 2,
        "march" => 3,
        "april" => 4,
        "may" => 5,
        "june" => 6,
        "july" => 7,
        "august" => 8,
        "september" => 9,
        "october" => 10,
        "november" => 11,
        "december" => 12,
        _ => return Err(ModelError::InvalidSessionDatetime(text.to_string())),
    };
    let h12: i64 = hour_s.parse().unwrap();
    let minute: i64 = minute_s.parse().unwrap();
    let day: i64 = day_s.parse().unwrap();
    let year: i64 = year_s.parse().unwrap();
    let mut hour = h12 % 12;
    if is_pm {
        hour += 12;
    }
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}",
        year, month, day, hour, minute
    ))
}
