//! 纯规则的关系 / 属性抽取（对齐 Python `relation_extractor` 正则路径与 `attribute_extractor`）。
//! 不含 LLM 与动态关系缓存。

use std::collections::HashSet;
use std::sync::LazyLock;

use regex::Regex;
use serde_json::{Map, Value};

/// 英文名词组（大写开头词，可多词）。
const EN: &str = r"([A-Z][a-zA-Z]+(?:\s[A-Z][a-zA-Z]+)*)";
/// 中文组织名/人名后缀集合。
const CN_SFX: &str = "(?:公司|集团|科技|有限)?";

/// 句尾 `$`（Python 允许在末尾换行前匹配）。
const END: &str = r"(?:\n?\z)";

#[derive(Debug, Clone, PartialEq)]
pub struct Triple {
    pub subject: String,
    pub relation: &'static str,
    pub object: String,
    pub confidence: f64,
    pub attributes: Map<String, Value>,
}

struct Pattern {
    relation: &'static str,
    re: Regex,
    attr: Option<Regex>,
}

fn pat(relation: &'static str, re: String, attr: Option<&str>) -> Pattern {
    Pattern {
        relation,
        re: Regex::new(&re).expect("内置关系正则"),
        attr: attr.map(|a| Regex::new(a).expect("内置属性正则")),
    }
}

static PATTERNS: LazyLock<Vec<Pattern>> = LazyLock::new(|| {
    let en = |verb: &str| format!(r"\b{EN}\s+{verb}\s+{EN}\b");
    let cn = |mid: &str, tail: &str| {
        format!(
            "([\u{4e00}-\u{9fff}]{{2,10}}{CN_SFX}){mid}([\u{4e00}-\u{9fff}]{{2,10}}{CN_SFX}){tail}"
        )
    };
    vec![
        pat("FOUNDED", en("founded"), None),
        pat(
            "LEADS",
            format!(
                r"\b{EN}\s+is\s+(?:the\s+)?(?:CEO|president|chairman|chairwoman|head|leader|founder|director|manager)(?:\s+and\s+(?:CEO|president|chairman|CEO|CTO|CFO))?\s+of\s+{EN}\b"
            ),
            None,
        ),
        pat(
            "ACQUIRED",
            en("(?:acquired|bought|purchased)"),
            Some(r"for\s+[$]?([0-9,.]+[BMK]?)"),
        ),
        pat(
            "RELEASED",
            format!(
                r"\b{EN}\s+(?:released|launched|published|announced|introduced)\s+([A-Z][a-zA-Z][a-zA-Z0-9]+(?:\s[A-Za-z0-9]+)*)\b"
            ),
            None,
        ),
        pat(
            "LOCATED_IN",
            format!(
                r"\b{EN}\s+is\s+(?:located|based|headquartered)(?:\s+in)\s+([A-Za-z][A-Za-z\s,]+?)(?:\.|,|\s+and|\s*{END}|\.)"
            ),
            None,
        ),
        pat(
            "WORKS_AT",
            en(r"(?:works\s+at|is\s+employed\s+by|joined)"),
            None,
        ),
        pat(
            "CREATED",
            format!(
                r"\b{EN}\s+(?:created|authored|built|developed|designed|wrote)\s+([A-Za-z0-9][A-Za-z0-9\s]{{1,30}}?)(?:\.|,|;|{END})"
            ),
            None,
        ),
        pat(
            "INVESTED_IN",
            en(r"(?:invested\s+in|funded)"),
            Some(r"invested\s+[$]?([0-9,.]+[BMK]?)"),
        ),
        pat(
            "PARTNERED_WITH",
            en(r"(?:partnered\s+with|collaborated\s+with|teamed\s+up\s+with)"),
            None,
        ),
        pat(
            "FOUNDED",
            "([\u{4e00}-\u{9fff}]{2,8}(?:公司|集团|科技|有限|先生|女士|博士)?)(?:创立了|创建了|成立了|创办了|建立了)([\u{4e00}-\u{9fff}]{2,10}(?:公司|集团|大学|银行|科技|有限|研究院)?)".into(),
            None,
        ),
        pat(
            "LEADS",
            "([\u{4e00}-\u{9fff}]{2,6}(?:先生|女士|博士|教授|老师)?)(?:担任|出任|就任)([\u{4e00}-\u{9fff}]{2,10}(?:公司|集团|科技|有限|大学|研究院|银行)?)的(?:CEO|总裁|董事长|总经理|主席|董事|校长|院长|主任)".into(),
            None,
        ),
        pat(
            "ACQUIRED",
            cn("(?:收购了|并购了|收购)", ""),
            Some(r"花费\s*([0-9,.]+[亿万元美元]*)"),
        ),
        pat(
            "RELEASED",
            format!(
                "([\u{4e00}-\u{9fff}]{{2,10}}{CN_SFX})(?:发布了|推出了|公布了|宣布了)([\\w\u{4e00}-\u{9fff}]{{2,30}}?)(?:[,，。.、]|{END})"
            ),
            None,
        ),
        pat(
            "LOCATED_IN",
            "([\u{4e00}-\u{9fff}]{2,10}(?:公司|集团|大学|科技|有限)?)(?:位于|地处|坐落于)([\u{4e00}-\u{9fff}]{2,8}(?:省|市|区|县|路|街道|大厦|广场)?)".into(),
            None,
        ),
        pat("PARTNER_WITH", en("(?:partners? with|has partnered with)"), None),
        pat("SUBSIDIARY_OF", en(r"is\s+a\s+subsidiary\s+of"), None),
        pat("MEMBER_OF", en(r"is\s+a\s+member\s+of"), None),
        pat("COMPETES_WITH", en("(?:competes? with|is competing with)"), None),
        pat(
            "PARTNER_WITH",
            cn("(?:与|和)", "(?:达成|建立|开展)(?:战略)?合作"),
            None,
        ),
        pat("SUBSIDIARY_OF", cn("(?:旗下|全资子公司|控股子公司)(?:有|拥有)?", ""), None),
        pat(
            "MEMBER_OF",
            format!(
                "([\u{4e00}-\u{9fff}]{{2,10}}{CN_SFX})(?:加入|是)([\u{4e00}-\u{9fff}]{{2,10}}?(?:公司|集团|科技|有限|协会|联盟)?)(?:的成员|成员)"
            ),
            None,
        ),
        pat(
            "COMPETES_WITH",
            format!(
                "([\u{4e00}-\u{9fff}]{{2,10}}{CN_SFX})(?:与|和)([\u{4e00}-\u{9fff}]{{2,10}}?)(?:展开)?(?:竞争|抗衡)"
            ),
            None,
        ),
    ]
});

const SENTENCE_BOUNDARY: [char; 6] = ['.', '!', '?', '。', '！', '？'];

fn is_boundary(c: char) -> bool {
    c == '\n' || SENTENCE_BOUNDARY.contains(&c)
}

/// 匹配片段所在的单句窗口（字节偏移须落在字符边界）。
fn sentence_window(text: &str, start: usize, end: usize) -> &str {
    let left = text[..start]
        .char_indices()
        .rfind(|(_, c)| is_boundary(*c))
        .map_or(0, |(i, c)| i + c.len_utf8());
    let right = text[end..]
        .find(is_boundary)
        .map_or(text.len(), |i| end + i);
    &text[left..right]
}

/// 窗口内第一个 4 位年份（19xx / 20xx，前后不能是数字）。
fn year_in(window: &str) -> Option<&str> {
    let chars: Vec<(usize, char)> = window.char_indices().collect();
    for w in 0..chars.len() {
        let Some(slice) = chars.get(w..w + 4) else {
            break;
        };
        let digits = slice.iter().all(|(_, c)| c.is_ascii_digit());
        let century = matches!((slice[0].1, slice[1].1), ('1', '9') | ('2', '0'));
        let before_ok = w == 0 || !chars[w - 1].1.is_ascii_digit();
        let after_ok = chars.get(w + 4).is_none_or(|(_, c)| !c.is_ascii_digit());
        if digits && century && before_ok && after_ok {
            let end = chars.get(w + 4).map_or(window.len(), |(i, _)| *i);
            return Some(&window[slice[0].0..end]);
        }
    }
    None
}

/// 正则抽取关系三元组（按关系类型稳定排序）。
pub fn extract_relations(text: &str) -> Vec<Triple> {
    let mut triples = Vec::new();
    let mut seen: HashSet<(&str, String, String)> = HashSet::new();
    for p in PATTERNS.iter() {
        for caps in p.re.captures_iter(text) {
            let whole = caps.get(0).expect("整体匹配");
            let subject = caps[1].trim();
            let object = caps[2].trim();
            if subject.chars().count() < 2 || object.chars().count() < 2 {
                continue;
            }
            if subject.to_lowercase() == object.to_lowercase() {
                continue;
            }
            let mut attributes = Map::new();
            let window = sentence_window(text, whole.start(), whole.end());
            if let Some(value) = p
                .attr
                .as_ref()
                .and_then(|a| a.captures(window))
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().trim())
                .filter(|v| !v.is_empty())
            {
                attributes.insert("value".into(), Value::String(value.to_string()));
            }
            if let Some(year) = year_in(window) {
                attributes.insert("attr_year".into(), Value::String(year.to_string()));
            }
            if !seen.insert((p.relation, subject.to_lowercase(), object.to_lowercase())) {
                continue;
            }
            triples.push(Triple {
                subject: subject.to_string(),
                relation: p.relation,
                object: object.to_string(),
                confidence: 0.85,
                attributes,
            });
        }
    }
    triples.sort_by_key(|t| t.relation);
    triples
}

/// 实体锚点视图（`EntityNode` props 的子集）。
#[derive(Debug, Clone)]
pub struct EntityView {
    pub id: String,
    pub name: String,
    pub entity_type: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExtractedAttribute {
    pub entity_id: String,
    pub attr_name: &'static str,
    pub attr_value: String,
    pub partition: &'static str,
    pub local_conf: f64,
}

struct AttrSpec {
    entity_type: &'static str,
    attr_name: &'static str,
    re: Regex,
    partition: &'static str,
    local_conf: f64,
}

static ATTR_SPECS: LazyLock<Vec<AttrSpec>> = LazyLock::new(|| {
    let spec = |entity_type, attr_name, re: String, partition, local_conf| AttrSpec {
        entity_type,
        attr_name,
        re: Regex::new(&re).expect("内置属性正则"),
        partition,
        local_conf,
    };
    vec![
        spec(
            "Person",
            "title",
            format!("(?:现任|担任|出任)([^，。]+?)(?:[，。]|{END})"),
            "pattern_title_cn",
            0.5,
        ),
        spec(
            "Person",
            "title",
            "(?:is|as) the (CEO|CTO|COO|CFO)".into(),
            "pattern_title_en",
            0.5,
        ),
        spec(
            "Person",
            "company",
            "(?:就职于|加入|任职于)(.+?公司)".into(),
            "pattern_company_cn",
            0.5,
        ),
        spec(
            "Person",
            "company",
            "(?:joined|works at) (.+?(?:Inc|Corp|Ltd|公司))".into(),
            "pattern_company_en",
            0.5,
        ),
        spec(
            "Organization",
            "industry",
            "(?:专注|深耕)(.+?领域)".into(),
            "pattern_industry_cn",
            0.5,
        ),
        spec(
            "Organization",
            "industry",
            "(?:focuses on|specializes in) (.+?)".into(),
            "pattern_industry_en",
            0.5,
        ),
        spec(
            "Organization",
            "founded",
            r"成立于(\d{4})年".into(),
            "pattern_founded_cn",
            0.8,
        ),
        spec(
            "Organization",
            "founded",
            r"founded in (\d{4})".into(),
            "pattern_founded_en",
            0.8,
        ),
        spec(
            "Organization",
            "location",
            "总部位于(.+?)[，。]".into(),
            "pattern_location_cn",
            0.6,
        ),
        spec(
            "Organization",
            "location",
            "headquartered in (.+?)[,.]".into(),
            "pattern_location_en",
            0.6,
        ),
    ]
});

const ATTR_WINDOW: usize = 80;

/// 在实体名锚点 ±80 字符窗口内匹配属性模式；按 (实体, 属性, 值) 去重。
pub fn extract_attributes(content: &str, entities: &[EntityView]) -> Vec<ExtractedAttribute> {
    let offsets: Vec<usize> = content
        .char_indices()
        .map(|(i, _)| i)
        .chain(std::iter::once(content.len()))
        .collect();
    let char_count = offsets.len() - 1;
    let mut out = Vec::new();
    let mut seen: HashSet<(String, &str, String)> = HashSet::new();
    for ent in entities {
        if ent.id.is_empty() || ent.name.chars().count() < 2 {
            continue;
        }
        let specs: Vec<&AttrSpec> = ATTR_SPECS
            .iter()
            .filter(|s| s.entity_type == ent.entity_type)
            .collect();
        if specs.is_empty() {
            continue;
        }
        for (start, matched) in content.match_indices(ent.name.as_str()) {
            let cs = offsets.partition_point(|&o| o < start);
            let ce = offsets.partition_point(|&o| o < start + matched.len());
            let win = &content[offsets[cs.saturating_sub(ATTR_WINDOW)]
                ..offsets[(ce + ATTR_WINDOW).min(char_count)]];
            for spec in &specs {
                for caps in spec.re.captures_iter(win) {
                    let value = caps.get(1).map_or(&caps[0], |m| m.as_str()).trim();
                    if value.is_empty() || value.chars().count() > 40 {
                        continue;
                    }
                    if !seen.insert((ent.id.clone(), spec.attr_name, value.to_string())) {
                        continue;
                    }
                    out.push(ExtractedAttribute {
                        entity_id: ent.id.clone(),
                        attr_name: spec.attr_name,
                        attr_value: value.to_string(),
                        partition: spec.partition,
                        local_conf: spec.local_conf,
                    });
                }
            }
        }
    }
    out
}
