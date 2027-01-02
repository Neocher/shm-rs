//! 规则式实体/类型发现（对齐 Python `EntityDiscoveryEngine.scan` 与 `apply_to_ontology`）。

use std::collections::{BTreeSet, HashMap};
use std::sync::LazyLock;

use regex::Regex;

use crate::ontology::{EntityTypeDef, OntologyRegistry};

#[derive(Debug, Clone, PartialEq)]
pub struct EntityProposal {
    pub canonical_name: String,
    pub aliases: Vec<String>,
    pub occurrences: usize,
    pub confidence: f64,
    pub inferred_type: &'static str,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypeProposal {
    pub name: String,
    pub description: String,
    pub parent: Option<String>,
    pub entity_count: usize,
    pub sample_entities: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveryResult {
    pub total_nodes_scanned: usize,
    pub candidates: Vec<EntityProposal>,
    pub proposed_types: Vec<TypeProposal>,
}

fn re(p: &str) -> Regex {
    Regex::new(p).expect("内置发现正则")
}

static EN_PERSON: LazyLock<Regex> = LazyLock::new(|| re(r"\b[A-Z][a-z]+\s+[A-Z][a-z]+\b"));
static EN_ORG: LazyLock<Regex> =
    LazyLock::new(|| re(r"(?i)\b[A-Z][a-zA-Z]+(?:Inc|Corp|Ltd|LLC|Co)\b"));
static EN_TECH: LazyLock<Regex> =
    LazyLock::new(|| re(r"\b(?:GPT-\d+|BERT|CLIP|ViT|ResNet|DALL.E|T5|LLaMA)\b"));
static EN_PROGRAMMING: LazyLock<Regex> =
    LazyLock::new(|| re(r"(?i)\b(?:Python|JavaScript|TypeScript|Rust|Go|Java|Swift|Kotlin)\b"));
static EN_HASHTAG: LazyLock<Regex> = LazyLock::new(|| re(r"#\w+"));
static ACRONYM: LazyLock<Regex> = LazyLock::new(|| re(r"\b(?:[A-Z][a-z]?[A-Z][a-z]?|[A-Z]{3,})\b"));
static CN_ORG: LazyLock<Regex> =
    LazyLock::new(|| re("[\u{4e00}-\u{9fff}]{2,8}(?:公司|集团|大学|银行|科技|有限|研究院|中心)"));
static CN_PERSON: LazyLock<Regex> =
    LazyLock::new(|| re("[\u{4e00}-\u{9fff}]{2,4}(?:先生|女士|博士|教授|同学|经理|老师|同志)"));
static CN_LOCATION: LazyLock<Regex> =
    LazyLock::new(|| re("[\u{4e00}-\u{9fff}]{2,4}(?:省|市|区|县|路|街道|大厦|广场|桥)"));
static CN_REPORTED: LazyLock<Regex> = LazyLock::new(|| {
    re("[\u{4e00}-\u{9fff}]{2,4}表示|[\u{4e00}-\u{9fff}]{2,4}指出|[\u{4e00}-\u{9fff}]{2,4}认为")
});
static CN_PERSON_SUFFIX: LazyLock<Regex> =
    LazyLock::new(|| re("(?:先生|女士|博士|教授|同学|经理|老师|同志)$"));
static CN_REPORTED_SUFFIX: LazyLock<Regex> = LazyLock::new(|| re("(?:表示|指出|认为)$"));
static NORM_STRIP: LazyLock<Regex> = LazyLock::new(|| re(r"[^\w\x{4e00}-\x{9fff}]"));
static CN_CITY3: LazyLock<Regex> = LazyLock::new(|| re("[\u{4e00}-\u{9fff}]{3,6}市"));
static ALL_CAPS_DIGIT: LazyLock<Regex> = LazyLock::new(|| re(r"^[A-Z][A-Z\d]+$"));
static ORG_SUFFIX_NAME: LazyLock<Regex> =
    LazyLock::new(|| re(r"(?i)^[A-Z][a-zA-Z\d]+(?:Inc|Corp|Ltd|Co)$"));
static ALL_CAPS: LazyLock<Regex> = LazyLock::new(|| re(r"^[A-Z]{2,}$"));
static TWO_WORD: LazyLock<Regex> = LazyLock::new(|| re(r"^[A-Z][a-z]+\s+[A-Z][a-z]+$"));

const TYPE_HINTS: &[(&str, &[&str])] = &[
    (
        "Person",
        &[
            "founded",
            "CEO",
            "president",
            "founder",
            "author",
            "born",
            "出生",
            "担任",
            "毕业于",
            "创始人",
            "董事长",
        ],
    ),
    (
        "Organization",
        &[
            "Inc",
            "Corp",
            "Ltd",
            "company",
            "organization",
            "公司",
            "集团",
            "大学",
            "银行",
            "基金",
            "研究院",
        ],
    ),
    (
        "Product",
        &[
            "released", "launched", "version", "产品", "iPhone", "iPad", "Mac", "model",
        ],
    ),
    (
        "Technology",
        &[
            "framework",
            "library",
            "language",
            "tool",
            "database",
            "platform",
            "engine",
            "技术",
            "框架",
            "引擎",
            "语言",
            "工具",
        ],
    ),
    (
        "Location",
        &[
            "位于",
            "地处",
            "省",
            "Mountain View",
            "California",
            "Beijing",
        ],
    ),
    (
        "Event",
        &[
            "conference",
            "summit",
            "meeting",
            "launch",
            "会议",
            "大会",
            "峰会",
            "发布会",
        ],
    ),
];

const CONTEXT_HINTS: &[(&str, &[&str])] = &[
    (
        "Person",
        &[
            "founded",
            "is the",
            "CEO of",
            "CTO of",
            "CFO of",
            "founder of",
            "president of",
            "chairman of",
            "director of",
            "manager of",
            "born in",
            "said",
            "says",
            "announced",
            "tweeted",
            "posted",
            "works at",
            "joined",
            "left",
            "resigned from",
            "担任",
            "先生",
            "女士",
            "博士",
            "教授",
            "老师",
            "表示",
            "认为",
            "指出",
            "说",
            "宣布",
            "创始人",
            "CEO",
            "总裁",
            "董事长",
            "总经理",
            "毕业于",
            "出生于",
        ],
    ),
    (
        "Organization",
        &[
            "Inc",
            "Corp",
            "Ltd",
            "LLC",
            "Company",
            "company",
            "headquartered",
            "based in",
            "acquired",
            "released",
            "announced",
            "launched",
            "founded",
            "subsidiary of",
            "division of",
            "partnered with",
            "公司",
            "集团",
            "有限",
            "科技",
            "银行",
            "总部",
            "位于",
            "成立于",
            "发布",
            "推出",
            "收购了",
            "投资",
            "合作",
        ],
    ),
    (
        "Product",
        &[
            "released",
            "launched",
            "announced",
            "introduced",
            "model",
            "version",
            "series",
            "edition",
            "priced at",
            "costs",
            "buy",
            "purchase",
            "download",
            "发布",
            "推出",
            "售价",
            "价格",
            "购买",
            "产品",
            "新款",
            "升级",
            "版本",
            "系列",
        ],
    ),
    (
        "Technology",
        &[
            "framework",
            "library",
            "tool",
            "platform",
            "engine",
            "language",
            "database",
            "protocol",
            "standard",
            "open-source",
            "built with",
            "written in",
            "框架",
            "引擎",
            "平台",
            "技术",
            "工具",
            "语言",
            "库",
            "协议",
            "标准",
        ],
    ),
    (
        "Location",
        &[
            "located in",
            "based in",
            "headquartered in",
            "city of",
            "in the",
            "near",
            "visit",
            "位于",
            "地处",
            "坐落",
            "省",
            "市",
            "区",
            "县",
        ],
    ),
    (
        "Event",
        &[
            "conference",
            "summit",
            "meeting",
            "convention",
            "held in",
            "took place",
            "organized",
            "会议",
            "大会",
            "峰会",
            "论坛",
            "展览",
        ],
    ),
];

const STOP_WORDS: &[&str] = &[
    "Hello",
    "World",
    "Hello World",
    "Test",
    "Testing",
    "Note",
    "Notes",
    "Summary",
    "Detail",
    "User",
    "Admin",
    "Guest",
    "System",
    "The",
    "This",
    "That",
    "There",
    "Here",
    "Page",
    "File",
    "Data",
    "Info",
    "Information",
    "Type",
    "Name",
    "Value",
    "Key",
    "Code",
    "Step",
    "Steps",
    "Item",
    "Items",
    "Below",
    "Above",
    "Following",
    "Previous",
    "Example",
    "Sample",
    "Please",
    "Click",
    "Question",
    "Answer",
    "Response",
    "Request",
    "Chapter",
    "Section",
    "Part",
    "Introduction",
    "我们",
    "他们",
    "它们",
    "你们",
    "这个",
    "那个",
    "什么",
    "怎么",
    "如何",
    "哪些",
    "这些",
    "那些",
    "可以",
    "需要",
    "应该",
    "能够",
    "可能",
    "进行",
    "通过",
    "关于",
    "按照",
    "根据",
    "过去",
    "将来",
    "现在",
    "今天",
    "明天",
    "昨天",
    "首先",
    "其次",
    "最后",
    "然后",
    "之后",
];

const COMMON_ACRONYMS: &[&str] = &[
    "AI", "RMB", "USD", "EUR", "GBP", "JPY", "CNY", "HKD", "API", "CPU", "GPU", "TPU", "RAM",
    "ROM", "SSD", "HDD", "URL", "HTML", "CSS", "JSON", "XML", "YAML", "SQL", "PDF", "PNG", "JPEG",
    "GIF", "SVG", "MP3", "MP4", "HTTP", "HTTPS", "FTP", "SSH", "DNS", "DHCP", "TCP", "UDP", "OSA",
    "CAGR", "ECG", "CPAP", "GT", "GTIN", "EAN", "UPC", "GDP", "NLP", "ML", "DL", "RL", "CV", "ASR",
    "TTS", "CEO", "CTO", "CFO", "COO", "CIO", "VP", "SVP", "EVP", "HR", "PR", "QA", "QC", "R&D",
    "ID", "UUID", "GUID", "P0", "P1", "P2", "P3", "P4", "v1", "v2", "v3", "v4", "v5",
];

const PRODUCT_KEYWORDS: &[&str] = &[
    "Band", "Watch", "Phone", "Pro", "Max", "Mini", "Air", "Ultra", "Series", "Edition", "Device",
    "Model", "Version", "一代", "二代", "版", "型", "号", "系列",
];

const NOT_PERSON_TWO_WORD: &[&str] = &[
    "North",
    "South",
    "East",
    "West",
    "Northern",
    "Southern",
    "Eastern",
    "Western",
    "Red",
    "Blue",
    "Green",
    "Yellow",
    "White",
    "Black",
    "Dark",
    "Light",
    "Major",
    "Minor",
    "Large",
    "Small",
    "Mini",
    "Micro",
    "Macro",
    "Ultra",
    "Global",
    "Local",
    "Regional",
    "National",
    "International",
    "Smart",
    "Home",
    "Open",
    "Close",
    "Fast",
    "Slow",
    "High",
    "Low",
    "New",
    "Old",
    "Big",
    "Little",
    "Great",
    "Best",
    "Top",
    "Key",
    "Huawei",
    "Xiaomi",
    "Honor",
    "Redmi",
    "Realme",
    "Vivo",
    "Oppo",
    "V2",
    "V3",
    "V4",
    "V5",
    "X2",
    "X3",
    "Pro",
    "Max",
    "Air",
    "Chinese",
    "Japanese",
    "Korean",
    "European",
    "American",
    "British",
    "Asian",
    "African",
    "Indian",
    "Russian",
];

const CN_FINANCE_CONCEPT: &[&str] = &[
    "刚需", "市场", "需求", "供应", "供给", "消费", "经济", "行业", "产业", "领域", "赛道", "风口",
    "红利", "价值", "价格", "规模", "增速", "增长", "下降", "占比", "份额", "渗透", "装机", "存量",
    "增量",
];

const CONTEXT_WINDOW: usize = 40;

/// 一个文本：字符偏移表，供按字符窗口切上下文。
struct Text<'a> {
    text: &'a str,
    offsets: Vec<usize>,
}

impl<'a> Text<'a> {
    fn new(text: &'a str) -> Self {
        let mut offsets: Vec<usize> = text.char_indices().map(|(i, _)| i).collect();
        offsets.push(text.len());
        Self { text, offsets }
    }

    fn context_chars(&self, cstart: usize, cend: usize) -> String {
        let n = self.offsets.len() - 1;
        let lo = cstart.saturating_sub(CONTEXT_WINDOW);
        let hi = (cend + CONTEXT_WINDOW).min(n);
        self.text[self.offsets[lo]..self.offsets[hi]]
            .trim()
            .to_string()
    }

    fn context(&self, start: usize, end: usize) -> String {
        let cs = self.offsets.partition_point(|&o| o < start);
        let ce = self.offsets.partition_point(|&o| o < end);
        self.context_chars(cs, ce)
    }
}

type Mention = (String, String);

fn extract_all(contents: &[String]) -> Vec<Mention> {
    let mut out: Vec<Mention> = Vec::new();
    for text in contents {
        if text.chars().count() < 4 {
            continue;
        }
        let t = Text::new(text);
        let lower = text.to_lowercase();
        let push = |re: &Regex, ty: &str, out: &mut Vec<Mention>| {
            for m in re.find_iter(text) {
                out.push((m.as_str().trim().to_string(), t.context(m.start(), m.end())));
                let _ = ty;
            }
        };
        push(&EN_PERSON, "Person", &mut out);
        push(&EN_ORG, "Organization", &mut out);
        push(&EN_TECH, "Technology", &mut out);
        push(&EN_PROGRAMMING, "Technology", &mut out);
        for m in ACRONYM.find_iter(text) {
            let ac = m.as_str();
            if ac.chars().count() < 2 || ["The", "This", "That", "With", "From"].contains(&ac) {
                continue;
            }
            let ctx = lower
                .find(&ac.to_lowercase())
                .map(|pos| {
                    let cpos = lower[..pos].chars().count();
                    t.context_chars(cpos, cpos + ac.chars().count())
                })
                .unwrap_or_default();
            out.push((ac.to_string(), ctx));
        }
        push(&CN_ORG, "Organization", &mut out);
        for m in CN_PERSON.find_iter(text) {
            let base = CN_PERSON_SUFFIX.replace(m.as_str().trim(), "").to_string();
            if base.chars().count() >= 2 {
                out.push((base, t.context(m.start(), m.end())));
            }
        }
        push(&CN_LOCATION, "Location", &mut out);
        for m in CN_REPORTED.find_iter(text) {
            let name = CN_REPORTED_SUFFIX.replace(m.as_str(), "").to_string();
            if name.chars().count() >= 2 {
                out.push((name, t.context(m.start(), m.end())));
            }
        }
        for m in EN_HASHTAG.find_iter(text) {
            let tag = m.as_str().trim_matches('#');
            if tag.chars().count() > 2 {
                out.push((tag.to_string(), t.context(m.start(), m.end())));
            }
        }
    }
    out
}

fn normalize_name(name: &str) -> String {
    let n = name.trim().to_lowercase();
    let n = n
        .strip_suffix("'s")
        .or_else(|| n.strip_suffix('\''))
        .unwrap_or(&n)
        .to_string();
    NORM_STRIP.replace_all(&n, "").to_string()
}

/// 归一名的 Levenshtein 距离；长度差 > 3 → 999。
fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = normalize_name(a).chars().collect();
    let b: Vec<char> = normalize_name(b).chars().collect();
    if a == b {
        return 0;
    }
    if a.len().abs_diff(b.len()) > 3 {
        return 999;
    }
    let mut dp: Vec<usize> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut prev = dp[0];
        dp[0] = i;
        for j in 1..=b.len() {
            let temp = dp[j];
            let cost = usize::from(a[i - 1] != b[j - 1]);
            dp[j] = (dp[j] + 1).min(dp[j - 1] + 1).min(prev + cost);
            prev = temp;
        }
    }
    dp[b.len()]
}

struct Cluster {
    canonical: String,
    names: BTreeSet<String>,
    count: usize,
    contexts: Vec<String>,
}

/// 聚类消歧。规范名取频次最高者，同频取先出现者（Python 对集合迭代，同频时不确定）。
fn cluster(mentions: &[Mention]) -> Vec<Cluster> {
    let mut order: Vec<String> = Vec::new();
    let mut groups: HashMap<String, Vec<(String, usize)>> = HashMap::new();
    let mut contexts: HashMap<String, Vec<String>> = HashMap::new();
    for (name, ctx) in mentions {
        let norm = normalize_name(name);
        let g = groups.entry(norm.clone()).or_insert_with(|| {
            order.push(norm.clone());
            Vec::new()
        });
        match g.iter_mut().find(|(n, _)| n == name) {
            Some((_, c)) => *c += 1,
            None => g.push((name.clone(), 1)),
        }
        if !ctx.is_empty() {
            contexts.entry(norm).or_default().push(ctx.clone());
        }
    }
    let mut assigned: BTreeSet<&str> = BTreeSet::new();
    let mut out = Vec::new();
    for (i, n1) in order.iter().enumerate() {
        if !assigned.insert(n1) {
            continue;
        }
        let mut members = vec![n1.as_str()];
        for n2 in &order[i + 1..] {
            if !assigned.contains(n2.as_str()) && edit_distance(n1, n2) <= 2 {
                assigned.insert(n2);
                members.push(n2);
            }
        }
        let mut names = BTreeSet::new();
        let mut freq: Vec<(&str, usize)> = Vec::new();
        let mut ctxs = Vec::new();
        let mut count = 0;
        for m in &members {
            for (raw, c) in &groups[*m] {
                names.insert(raw.clone());
                freq.push((raw, *c));
                count += c;
            }
            ctxs.extend(contexts.get(*m).cloned().unwrap_or_default());
        }
        let canonical = freq
            .iter()
            .fold(None::<(&str, usize)>, |best, &(n, c)| match best {
                Some((_, bc)) if bc >= c => best,
                _ => Some((n, c)),
            })
            .map_or_else(|| members[0].to_string(), |(n, _)| n.to_string());
        ctxs.truncate(20);
        out.push(Cluster {
            canonical,
            names,
            count,
            contexts: ctxs,
        });
    }
    out.sort_by_key(|c| std::cmp::Reverse(c.count));
    out
}

fn infer_type(name: &str, aliases: &BTreeSet<String>, contexts: &[String]) -> &'static str {
    let all: Vec<String> = std::iter::once(name.to_lowercase())
        .chain(aliases.iter().map(|a| a.to_lowercase()))
        .collect();
    if ALL_CAPS_DIGIT.is_match(name) && COMMON_ACRONYMS.contains(&name) {
        return "Concept";
    }
    for (ty, kws) in TYPE_HINTS {
        if all
            .iter()
            .any(|n| kws.iter().any(|k| n.contains(&k.to_lowercase())))
        {
            return ty;
        }
    }
    let has = |words: &[&str]| words.iter().any(|w| name.contains(w));
    if name.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)) {
        if has(&["公司", "集团", "大学", "银行", "科技", "有限"]) {
            return "Organization";
        }
        if has(&["先生", "女士", "博士", "教授", "老师"]) {
            return "Person";
        }
        if has(&["省", "区", "县", "路", "街道"]) {
            return "Location";
        }
        if has(&["市", "大厦", "广场"]) {
            if CN_FINANCE_CONCEPT.iter().any(|k| name.contains(k)) || CN_CITY3.is_match(name) {
                return "Concept";
            }
            return "Location";
        }
        return "Concept";
    }
    if EN_PROGRAMMING.is_match(name) || EN_TECH.is_match(name) {
        return "Technology";
    }
    if ORG_SUFFIX_NAME.is_match(name) {
        return "Organization";
    }
    if ALL_CAPS.is_match(name) {
        return "Concept";
    }
    if !contexts.is_empty() {
        let combined = contexts.join(" ").to_lowercase();
        let mut votes: Vec<(&str, usize)> = Vec::new();
        for (ty, kws) in CONTEXT_HINTS {
            let n = kws
                .iter()
                .filter(|k| combined.contains(&k.to_lowercase()))
                .count();
            if n > 0 {
                votes.push((ty, n));
            }
        }
        let best = votes
            .iter()
            .fold(None::<(&str, usize)>, |b, &(t, n)| match b {
                Some((_, bn)) if bn >= n => b,
                _ => Some((t, n)),
            });
        if let Some((ty, n)) = best
            && (n >= 2 || ty != "Person")
        {
            return ty;
        }
    }
    if TWO_WORD.is_match(name) {
        let parts: Vec<&str> = name.split_whitespace().collect();
        if parts.iter().any(|p| PRODUCT_KEYWORDS.contains(p)) {
            return "Product";
        }
        if parts.iter().any(|p| NOT_PERSON_TWO_WORD.contains(p)) {
            return "Concept";
        }
        return "Person";
    }
    "Concept"
}

fn derive_types(proposals: &[EntityProposal], existing: &BTreeSet<String>) -> Vec<TypeProposal> {
    let mut groups: Vec<(&str, Vec<&EntityProposal>)> = Vec::new();
    for p in proposals {
        match groups.iter_mut().find(|(t, _)| *t == p.inferred_type) {
            Some((_, v)) => v.push(p),
            None => groups.push((p.inferred_type, vec![p])),
        }
    }
    groups
        .into_iter()
        .filter(|(_, ents)| ents.len() >= 2)
        .map(|(ty, ents)| {
            let sample = ents
                .iter()
                .take(10)
                .map(|e| e.canonical_name.clone())
                .collect();
            if existing.contains(ty) {
                TypeProposal {
                    name: format!("{ty}Discovered"),
                    description: format!("自动发现的{ty}类型扩展"),
                    parent: Some(ty.to_string()),
                    entity_count: ents.len(),
                    sample_entities: sample,
                }
            } else {
                TypeProposal {
                    name: ty.to_string(),
                    description: format!("自动发现的{ty}实体类型"),
                    parent: None,
                    entity_count: ents.len(),
                    sample_entities: sample,
                }
            }
        })
        .collect()
}

/// 扫描文本：候选实体（按出现次数降序、最多 `max_candidates`）与类型提案。
pub fn scan(
    contents: &[String],
    reg: &OntologyRegistry,
    min_occurrences: usize,
    max_candidates: usize,
) -> DiscoveryResult {
    let mut proposals: Vec<EntityProposal> = cluster(&extract_all(contents))
        .into_iter()
        .filter(|c| {
            c.count >= min_occurrences
                && !STOP_WORDS.contains(&c.canonical.as_str())
                && c.canonical.chars().count() > 1
        })
        .map(|c| EntityProposal {
            inferred_type: infer_type(&c.canonical, &c.names, &c.contexts),
            aliases: c
                .names
                .iter()
                .filter(|n| **n != c.canonical)
                .cloned()
                .collect(),
            occurrences: c.count,
            confidence: (c.count as f64 / 10.0).min(1.0),
            canonical_name: c.canonical,
        })
        .collect();
    proposals.sort_by_key(|p| std::cmp::Reverse(p.occurrences));
    let existing = reg
        .list_entity_types()
        .into_iter()
        .map(|t| t.name)
        .collect();
    let proposed_types = derive_types(&proposals, &existing);
    proposals.truncate(max_candidates);
    DiscoveryResult {
        total_nodes_scanned: contents.len(),
        candidates: proposals,
        proposed_types,
    }
}

/// 注册提案类型；已存在的跳过。返回 `(registered, skipped_existing)`。
pub fn apply_to_registry(result: &DiscoveryResult, reg: &OntologyRegistry) -> (usize, usize) {
    let (mut registered, mut skipped) = (0, 0);
    for tp in &result.proposed_types {
        if reg.get_entity_type(&tp.name).is_some() {
            skipped += 1;
            continue;
        }
        let def = EntityTypeDef {
            name: tp.name.clone(),
            description: tp.description.clone(),
            parent: tp.parent.clone(),
            attributes: Vec::new(),
        };
        if reg.register_entity_type(def).is_ok() {
            registered += 1;
        }
    }
    (registered, skipped)
}
