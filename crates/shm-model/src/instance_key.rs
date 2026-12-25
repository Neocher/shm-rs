//! SHM-RS M1 instance_key 实例键（TASK-20261224-06）。
//!
//! `instance_key(entity, entity_type, week, obj, obj_desc)` =
//! `sha1(normalize_alias(entity) | entity_type | iso_week | obj | obj_desc)[:12]`
//! —— 以 Python `core/instance_key.py` 为真值（含 `normalize_alias` 默认词典
//! `{"colleague":"Rob"}` 与 `[:12]` 截断；SDD §2.2 省略此二者，属已记录的漂移）。
//!
//! 纯函数：零 IO、零系统时钟（周由调用方经 `iso_week_of` 或 `IsoWeek` 传入）。
//! `InstanceKey` 是独立实例 key 空间（12 hex 无前缀），不复用 04 的节点 id。

use vstd::prelude::*;

// ───────────────────────── 纯日历（regular Rust，测试对拍 Python isocalendar 兜底） ─────────────────────────

fn is_leap_year(y: i64) -> bool {
    y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
}

/// 民用日 → 距 1970-01-01 的天数（Howard Hinnant 算法）。
fn days_from_civil(y: i64, m: u8, d: u8) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = y - era * 400;
    let mp = ((m as i64) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + (d as i64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// 1-based 年内天数。
fn day_of_year(y: i64, m: u8, d: u8) -> i64 {
    let cum = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let mut doy = cum[(m - 1) as usize] + (d as i64);
    if is_leap_year(y) && m > 2 {
        doy += 1;
    }
    doy
}

/// ISO 年 y 的周数（52 或 53）：Jan1 是周四、或闰年 Jan1 是周三 → 53。
fn weeks_in_year(y: i64) -> i64 {
    let jan1_mon0 = ((days_from_civil(y, 1, 1) + 3) % 7 + 7) % 7; // Monday=0
    if jan1_mon0 == 3 || (is_leap_year(y) && jan1_mon0 == 2) {
        53
    } else {
        52
    }
}

/// 纯日历：日期 → ISO-8601 周 `(iso_year, iso_week_no)`（周四定周算法）。
/// 正确性由测试对拍 Python `isocalendar()` 兜底（含跨年/闰年），不 Verus 证。
pub fn iso_week_of(year: i64, month: u8, day: u8) -> (i64, u8) {
    let days = days_from_civil(year, month, day);
    let mon0 = ((days + 3) % 7 + 7) % 7;
    let wd = mon0 + 1; // Monday=1..Sunday=7
    let mut week = (day_of_year(year, month, day) - wd + 10) / 7;
    let mut iso_year = year;
    if week == 0 {
        iso_year = year - 1;
        week = weeks_in_year(iso_year);
    } else if week == 53 && weeks_in_year(year) == 52 {
        iso_year = year + 1;
        week = 1;
    }
    (iso_year, week as u8)
}

verus! {

/// 实例身份 key（12 hex，无前缀）。
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct InstanceKey(pub String);

/// ISO-8601 周（调用方传入；纯函数不取系统时钟）。
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum IsoWeek {
    /// 已算好的 ISO 周（`iso_year: 1..=9999`，`iso_week_no: 1..=53`）。
    Week { iso_year: i64, iso_week_no: u8 },
    /// "YYYY-Www" 或任意原始串（透传）。
    Raw(String),
}

// ───────────────────────── spec ─────────────────────────

/// `normalize_alias` 的 spec：默认词典 `{"colleague":"Rob"}`，仅字典替换，无 lower/strip。
pub open spec fn normalize_alias_spec(name: Seq<char>) -> Seq<char> {
    if name == "colleague"@ {
        "Rob"@
    } else {
        name
    }
}

/// hex 编码长度 `hex_len(n) = 2n`（design §2.1 支撑引理）。
/// 本任务该「长度翻倍」由 `sha1_hex` 的 ensures（`len == hex_len(20)`）引用，
/// 见 `sha1_hex` 的 TRUSTED 理由（vstd 无法证字符串字面量长度，见模块注释）。
pub open spec fn hex_len(n: int) -> int {
    2 * n
}

// ───────────────────────── 原语 ─────────────────────────

/// **唯一 TRUSTED**：sha1 原语 + 其 hex 编码，返回 40 字符小写 hex 串。
///
/// 理由：sha1 是外部加密原语（`sha1` crate），输出 20 字节；hex 编码后为 40 字符。
/// 抗碰撞性（不同输入→不同 key）是密码学假设，非 Verus 可证，不在此假设内。
/// hex 的**内容**（逐字节→逐字符）与字符集本就不证（design §2.2「hex 字符集不 Verus
/// 证」，测试兜底）；本任务仅把「hex 长度 = 2n」一并假设在此（vstd 无法证字符串字面量
/// 长度，`"0"@.len()==1` 不可证，见实测），替代 design §2.1 的独立 `hex_encode` 证明。
// TRUSTED: sha1 是外部加密原语（sha1 crate），输出 20 字节、hex 后 40 字符；抗碰撞性
// 是密码学假设非 Verus 可证，不在此假设内；hex 字符集不证（design §2.2，测试兜底）。
#[verifier::external_body]
fn sha1_hex(data: &[u8]) -> (r: String)
    ensures r@.len() == hex_len(20),
{
    use sha1::{Digest, Sha1};
    let digest = Sha1::digest(data);
    let mut s = String::new();
    for b in digest.iter() {
        s.push_str(&format!("{:02x}", b));
    }
    s
}

/// 单个十进制位 → 字符；越界（<0 或 >=10）收敛到 "0"（ISO 年/周域内不触发）。
/// 无 ensures：内容正确性由 golden 向量测试兜底（见 tests/instance_key.rs）。
fn digit_str(n: i64) -> (ret: &'static str) {
    match n {
        0 => "0", 1 => "1", 2 => "2", 3 => "3", 4 => "4",
        5 => "5", 6 => "6", 7 => "7", 8 => "8", 9 => "9",
        _ => "0",
    }
}

/// 4 位零填充年份。正确于 ISO 年域 `[0, 9999]`（`format!("{:04}")` 语义）；
/// 越界（负年/年>=10000）确定性收敛（ISO 年恒在域内，不触发）。
fn year_str(y: i64) -> (s: String) {
    let d0 = (y / 1000) % 10;
    let d1 = (y / 100) % 10;
    let d2 = (y / 10) % 10;
    let d3 = y % 10;
    String::from_str(digit_str(d0))
        .concat(digit_str(d1))
        .concat(digit_str(d2))
        .concat(digit_str(d3))
}

/// 2 位零填充周。正确于 `[0, 99]`（ISO 周 1..=53 恒在域内）。
fn week_str(w: u8) -> (s: String) {
    let d0 = (w / 10) as i64;
    let d1 = (w % 10) as i64;
    String::from_str(digit_str(d0)).concat(digit_str(d1))
}

/// 别名归一到 canonical（默认词典 `{"colleague":"Rob"}`，仅字典替换，无 lower/strip）。
pub fn normalize_alias(name: &str) -> (res: String)
    ensures res@ == normalize_alias_spec(name@),
{
    if name == "colleague" {
        String::from_str("Rob")
    } else {
        String::from_str(name)
    }
}

/// `_to_iso_week`：None→""；Week→"YYYY-Www"；Raw→原样。
fn week_to_str(week: Option<IsoWeek>) -> (s: String) {
    match week {
        None => String::from_str(""),
        Some(IsoWeek::Week { iso_year, iso_week_no }) => {
            let y = year_str(iso_year);
            let mut s = y;
            s = s.concat("-W");
            s = s.concat(week_str(iso_week_no).as_str());
            s
        }
        Some(IsoWeek::Raw(s)) => s,
    }
}

/// payload = normalize_alias(entity) | entity_type | iso_week | obj | obj_desc。
/// 无 ensures：内容正确性由 golden 向量 + 差分 fuzz 测试兜底。
#[allow(clippy::manual_unwrap_or_default)]
fn build_payload(entity: &str, entity_type: &str, week: Option<IsoWeek>,
                 obj: Option<&str>, obj_desc: Option<&str>) -> (payload: String) {
    let canon = normalize_alias(entity);
    let mut s = canon;
    s = s.concat("|");
    s = s.concat(entity_type);
    s = s.concat("|");
    let wk = week_to_str(week);
    s = s.concat(wk.as_str());
    s = s.concat("|");
    s = s.concat(match obj { None => "", Some(o) => o });
    s = s.concat("|");
    s = s.concat(match obj_desc { None => "", Some(o) => o });
    s
}

/// 截断前 12 字符（design §2.1 `truncate_12`）；前置 `len >= 12` 由 hex 40 ≥ 12 保证。
fn first12(s: String) -> (r: String)
    requires s@.len() >= 12,
    ensures r@.len() == 12,
{
    let sl = s.as_str();
    let sub = sl.substring_char(0, 12);
    String::from_str(sub)
}

// ───────────────────────── 核心（证明对象） ─────────────────────────

/// (entity, type, iso_week, obj, obj_desc) → sha1 前 12 位 hex 确定性实例 key。
///
/// `requires true`（全定义）；`ensures` 证明输出恒 12 字符（经 `truncate_12` 完全证明）。
/// 内容正确性（与 Python 逐字节一致）由 golden 向量 + 差分 fuzz 测试兜底。
#[allow(clippy::redundant_as_str)]
pub fn instance_key(entity: &str, entity_type: &str, week: Option<IsoWeek>,
                    obj: Option<&str>, obj_desc: Option<&str>) -> (key: InstanceKey)
    ensures key.0@.len() == 12,
{
    let payload = build_payload(entity, entity_type, week, obj, obj_desc);
    let hex = sha1_hex(payload.as_str().as_bytes());
    let s = first12(hex);
    InstanceKey(s)
}

// ───────────────────────── 归一化等价 ─────────────────────────
//
// `normalize_alias` 的别名等价（`normalize_alias("colleague") == "Rob"`）已由其
// `ensures res@ == normalize_alias_spec(name@)` 完全证明（spec 在 §spec）。
// 确定性（同入参同输出）、None≡空串、以及 `instance_key(a) == instance_key(b)`
// 级别的等价，需以 exec `instance_key`（含 opaque external_body sha1）为对象的
// 全量 spec 才能证明；本任务按 design §2.2 口径列为**测试覆盖**（见
// tests/instance_key.rs：别名/None≡空/确定性/幂等），不在此伪证。

} // verus!
