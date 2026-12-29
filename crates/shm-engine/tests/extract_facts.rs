//! TASK-20261229-16（R9-9）— `ExtractFacts` 实体抽取纯函数 + 步骤捕获（design §12 #1–#6）。
//!
//! golden 逐字对齐 Python `core/entity_resolver.py::_extract_entities`（含 PM 纠正的 3 条
//! 反例：`华为科技有限公司` 整串 / `王先生到访` → [] / `王小明先生到访` → 王小明先生）。

use shm_engine::{
    EntityCandidate, ExtractFactsStep, PipelineOutcome, PipelineStep, StepOutcome, WriteContext,
    WritePipeline, WriteRequest, WriteStepId, extract_entity_candidates,
};

fn names(content: &str) -> Vec<(String, String)> {
    extract_entity_candidates(content)
        .into_iter()
        .map(|c| (c.name, c.entity_type))
        .collect()
}

fn pair(name: &str, ty: &str) -> (String, String) {
    (name.to_string(), ty.to_string())
}

// ── #1 EN 人名（双大写词） ───────────────────────────────────────────────────

#[test]
fn en_person_double_capitalized() {
    let cs = extract_entity_candidates("Alice Smith went");
    assert_eq!(cs.len(), 1);
    assert_eq!(
        cs[0],
        EntityCandidate {
            name: "Alice Smith".to_string(),
            entity_type: "Person".to_string(),
            position: 0,
        }
    );
    // 单大写词不命中规则 1。
    assert!(extract_entity_candidates("Alice went").is_empty());
    // 全大写不命中规则 1；规则 2 把它们当两个缩写（Organization）。
    assert_eq!(
        names("ALICE SMITH"),
        vec![pair("ALICE", "Organization"), pair("SMITH", "Organization")]
    );
    // `\s+` 原样保留（双空格也进 name）。
    assert_eq!(names("Alice  Smith"), vec![pair("Alice  Smith", "Person")]);
    // 词边界：紧贴 CJK（Python `\w` 含 CJK）不命中。
    assert!(extract_entity_candidates("Alice Smith见").is_empty());
}

// ── #2 EN 缩写（len>=3） ─────────────────────────────────────────────────────

#[test]
fn en_acronym_len_at_least_three() {
    assert_eq!(
        names("IBM and NASA"),
        vec![pair("IBM", "Organization"), pair("NASA", "Organization")]
    );
    // 两位缩写正则成立但 Python 侧丢弃（len<3）。
    assert!(extract_entity_candidates("AB").is_empty());
    // 词边界：`ABC123` 第二个 `\b` 不成立 → 不命中。
    assert!(extract_entity_candidates("ABC123").is_empty());
    // 撇号后是词边界 → `IBM's` 命中 IBM。
    assert_eq!(
        names("IBM's GENEVA office"),
        vec![pair("IBM", "Organization"), pair("GENEVA", "Organization"),]
    );
}

// ── #3 中文称谓（2–4 CJK + 称谓） ────────────────────────────────────────────

#[test]
fn cn_person_title_needs_two_to_four_cjk() {
    // PM 纠正反例 3：`王小明先生到访` → 王小明先生
    assert_eq!(names("王小明先生到访"), vec![pair("王小明先生", "Person")]);
    // PM 纠正反例 2：`王先生到访` → []（称谓前仅 1 字不命中）
    assert!(extract_entity_candidates("王先生到访").is_empty());
    // 贪婪回溯：4 字 + 称谓。
    assert_eq!(
        names("张三丰先生和张三女士"),
        vec![pair("张三丰先生", "Person"), pair("和张三女士", "Person"),]
    );
}

// ── #4 中文组织（2–8 CJK 贪婪 + 后缀） ───────────────────────────────────────

#[test]
fn cn_org_greedy_eight() {
    // PM 纠正反例 1：整串（`{2,8}` 回溯取到 `华为科技有限` + `公司`）
    assert_eq!(
        names("华为科技有限公司"),
        vec![pair("华为科技有限公司", "Organization")]
    );
    assert_eq!(names("华为公司"), vec![pair("华为公司", "Organization")]);
    // 超过 8 字：贪婪停在 8 个 CJK + 后缀（`有限` 先命中）→ 只取前 10 字。
    assert_eq!(
        names("中国联合网络通信有限公司"),
        vec![pair("中国联合网络通信有限", "Organization")]
    );
}

// ── #5 position 排序（规则 1→4 追加后再按 position 稳定排序） ─────────────────

#[test]
fn position_sort_orders_rules_together() {
    let cs = extract_entity_candidates("Alice Smith 见 IBM");
    assert_eq!(
        cs,
        vec![
            EntityCandidate {
                name: "Alice Smith".to_string(),
                entity_type: "Person".to_string(),
                position: 0,
            },
            EntityCandidate {
                name: "IBM".to_string(),
                entity_type: "Organization".to_string(),
                position: 14,
            },
        ]
    );
    assert_eq!(
        names("Bob Jones met 阿里巴巴集团 and Ann Lee at 清华大学"),
        vec![
            pair("Bob Jones", "Person"),
            pair("阿里巴巴集团", "Organization"),
            pair("Ann Lee", "Person"),
            pair("清华大学", "Organization"),
        ]
    );
}

// ── #6 去重（D-dedup：按 name+type 保留首次出现） ─────────────────────────────

#[test]
fn dedup_by_name_and_type_keeps_first() {
    let cs = extract_entity_candidates("Alice Smith and Alice Smith");
    assert_eq!(cs.len(), 1, "D-dedup: same name+type collapses");
    assert_eq!(cs[0].name, "Alice Smith");
    assert_eq!(cs[0].position, 0);
    // CJK 紧贴缩写（Python `\w` 含 CJK）`\b` 不成立 → 仅首个 `ABC` 命中（对齐 Python）。
    assert_eq!(names("ABC 公司ABC"), vec![pair("ABC", "Organization")]);
}

// ── ExtractFacts 步骤：写入 ctx.entities；`run_ctx` 暴露捕获结果 ─────────────

fn build_pipeline() -> WritePipeline {
    let steps: Vec<Box<dyn PipelineStep>> = shm_engine::PIPELINE_ORDER
        .iter()
        .map(|&id| -> Box<dyn PipelineStep> {
            if id == WriteStepId::ExtractFacts {
                Box::new(ExtractFactsStep::new())
            } else {
                Box::new(shm_engine::NoopStep::new(id))
            }
        })
        .collect();
    WritePipeline::new(steps).expect("pipeline order")
}

#[test]
fn extract_facts_step_captures_into_context() {
    let pipeline = build_pipeline();
    let req = WriteRequest {
        content: "Alice Smith 见 IBM".to_string(),
        source: "user".to_string(),
        force_promote: false,
    };
    let (outcome, ctx) = pipeline.run_ctx(&req).expect("pipeline ok");
    assert_eq!(outcome, PipelineOutcome::Created);
    assert_eq!(ctx.entities.len(), 2);
    assert_eq!(ctx.entities[0].name, "Alice Smith");
    assert_eq!(ctx.entities[1].name, "IBM");
    // 管线记录了 ExtractFacts 步。
    assert!(
        pipeline
            .sink()
            .executed
            .contains(&WriteStepId::ExtractFacts)
    );
}

#[test]
fn extract_facts_step_direct_run_sets_entities() {
    let mut ctx = WriteContext {
        episode_id: "ep:x".to_string(),
        tau_initial: 0.0,
        filtered: false,
        content: "王小明先生到访".to_string(),
        source: "s".to_string(),
        force_promote: false,
        entities: Vec::new(),
    };
    let step = ExtractFactsStep::new();
    assert_eq!(step.id(), WriteStepId::ExtractFacts);
    assert_eq!(step.run(&mut ctx).unwrap(), StepOutcome::Continue);
    assert_eq!(ctx.entities.len(), 1);
    assert_eq!(ctx.entities[0].name, "王小明先生");
    assert_eq!(ctx.entities[0].entity_type, "Person");
    // 无实体内容的 write → 空候选。
    let mut ctx2 = WriteContext {
        content: "hello world".to_string(),
        entities: Vec::new(),
        ..ctx
    };
    step.run(&mut ctx2).unwrap();
    assert!(ctx2.entities.is_empty());
}
