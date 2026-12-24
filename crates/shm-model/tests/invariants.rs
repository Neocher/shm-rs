//! shm-model 不变量测试（TASK-20261224-04，TDD）。
//!
//! 覆盖 design §四 8 组断言：超边成员 ≥2 / ent_<sha1> 去重 / fact_<sha1> 去重 /
//! 双时态取代 / 8 版链 / 每 Episode 最大社区 / serde roundtrip / 固定 seed 确定性 fuzz。
//! 全部纯函数、零 IO、确定性（xorshift 固定 seed），秒级无 flaky。

use std::collections::{BTreeMap, BTreeSet};

use shm_model::{
    apply_supersession, retain_largest_community_per_episode, AtomicFact, Community, CommunityId,
    Conflict, ConflictId, Entity, EntityId, Episode, EpisodeId, FactId, FactTrack, Hyperedge,
    HyperedgeType, ModelError, PropertyVersion, PropertyVersionId, SourceType, TauShape,
    VersionChain, PROPERTY_MAX_VERSIONS,
};

// ── 工具 ────────────────────────────────────────────────────────────────

fn ep(id: &str) -> EpisodeId {
    EpisodeId(id.to_string())
}

fn cid(id: &str) -> CommunityId {
    CommunityId(id.to_string())
}

/// xorshift PRNG（固定 seed，确定性）。
struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        XorShift(seed)
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next_u64() % n as u64) as usize
        }
    }
}

// ── 1. 超边成员 ≥2 ─────────────────────────────────────────────────────

#[test]
fn hyperedge_rejects_single_member() {
    let one = Hyperedge::new(vec![ep("e1")], HyperedgeType::Episode, 1.0);
    assert!(matches!(one, Err(ModelError::HyperedgeTooFewMembers(1))));

    let two = Hyperedge::new(vec![ep("e1"), ep("e2")], HyperedgeType::Episode, 1.0);
    assert!(two.is_ok());
    assert_eq!(two.unwrap().member_ids().len(), 2);

    let three = Hyperedge::new(
        vec![ep("e1"), ep("e2"), ep("e3")],
        HyperedgeType::Semantic,
        2.0,
    );
    assert!(three.is_ok());
}

// ── 2. ent_<sha1> 确定性去重 ────────────────────────────────────────────

#[test]
fn entity_id_deterministic_dedup() {
    // 大小写 + 空白归一化后同 id
    let a = EntityId::for_name("Elon Musk").unwrap();
    let b = EntityId::for_name("  elon musk ").unwrap();
    assert_eq!(a, b);
    assert!(a.0.starts_with("ent_"));
    assert_eq!(a.0.len(), 4 + 16);

    assert_ne!(
        EntityId::for_name("A").unwrap(),
        EntityId::for_name("B").unwrap()
    );

    assert_eq!(EntityId::for_name(""), Err(ModelError::EmptyEntityName));
    assert_eq!(EntityId::for_name("   "), Err(ModelError::EmptyEntityName));
}

// ── 3. fact 去重确定性 ─────────────────────────────────────────────────

#[test]
fn fact_id_deterministic_dedup() {
    let a = FactId::for_spov("A", "loves", "B", "").unwrap();
    let b = FactId::for_spov("a", "LOVES", "b", "").unwrap();
    assert_eq!(a, b);
    assert!(a.0.starts_with("fact_"));
    assert_eq!(a.0.len(), 5 + 16);

    assert_eq!(
        FactId::for_spov("", "p", "o", ""),
        Err(ModelError::EmptyFactComponent("subject"))
    );
    assert_eq!(
        FactId::for_spov("s", "", "o", ""),
        Err(ModelError::EmptyFactComponent("predicate"))
    );
    assert_eq!(
        FactId::for_spov("s", "p", " ", ""),
        Err(ModelError::EmptyFactComponent("object"))
    );
}

// ── 4. 双时态取代不矛盾 ────────────────────────────────────────────────

fn fact(subject: &str, predicate: &str, object: &str, created_at: f64) -> AtomicFact {
    AtomicFact::new(subject, predicate, object, "", "", 1.0, created_at).unwrap()
}

#[test]
fn supersession_marks_old_and_points_new() {
    let old = fact("Alice", "age", "30", 1.0);
    let new = fact("Alice", "age", "31", 2.0);
    let outcome = apply_supersession(std::slice::from_ref(&old), &new, 2.0);

    assert_eq!(outcome.to_mark_superseded.len(), 1);
    let (old_id, ts) = &outcome.to_mark_superseded[0];
    assert_eq!(*old_id, *old.id());
    assert_eq!(*ts, 2.0);
    assert_eq!(outcome.new_supersedes, Some(old.id().clone()));
}

#[test]
fn supersession_idempotent_when_same_object() {
    let old = fact("Alice", "age", "30", 1.0);
    let new = fact("Alice", "age", "30", 2.0); // 同 object
    let outcome = apply_supersession(&[old], &new, 2.0);
    assert!(outcome.to_mark_superseded.is_empty());
    assert_eq!(outcome.new_supersedes, None);
}

#[test]
fn supersession_newest_old_goes_into_supersedes() {
    let older = fact("Alice", "age", "30", 1.0);
    let older2 = fact("Alice", "age", "31", 3.0);
    let new = fact("Alice", "age", "32", 4.0);
    let outcome = apply_supersession(&[older.clone(), older2.clone()], &new, 5.0);

    // 全部作废
    assert_eq!(outcome.to_mark_superseded.len(), 2);
    // supersedes 只取 created_at 最大那条（older2, created_at=3.0）
    assert_eq!(outcome.new_supersedes, Some(older2.id().clone()));
}

// ── 5. 8 版链保留 ──────────────────────────────────────────────────────

#[test]
fn version_chain_keeps_latest_eight() {
    let mut chain = VersionChain::empty();
    let entity = EntityId("ent_dummy".to_string());
    for i in 0..10 {
        let pv = PropertyVersion::new(
            PropertyVersionId(format!("pv{i}")),
            entity.clone(),
            "attr".to_string(),
            format!("value{i}"),
            i as f64,
        );
        chain = chain.push(pv);
    }
    assert_eq!(chain.len(), PROPERTY_MAX_VERSIONS); // == 8
                                                    // 保留最新 8 版：valid_from 最大的 8 个 = 2..=9
    let versions = chain.versions();
    assert_eq!(versions[0].valid_from, 2.0);
    assert_eq!(versions[7].valid_from, 9.0);
}

// ── 6. 每 Episode 只留最大社区 ─────────────────────────────────────────

#[test]
fn retain_largest_community_per_episode_prunes() {
    let e1 = ep("e1");
    let e2 = ep("e2");
    let mut input = BTreeMap::new();
    input.insert(cid("A"), BTreeSet::from([e1.clone(), e2.clone()]));
    input.insert(cid("B"), BTreeSet::from([e1.clone()]));

    let out = retain_largest_community_per_episode(&input);

    // e1 只归 A（最大社区），B 失去 e1
    assert!(out[&cid("A")].contains(&e1));
    assert!(out[&cid("A")].contains(&e2));
    assert!(out[&cid("B")].is_empty());
    // e1 只出现在一个社区
    let mut communities_with_e1 = 0;
    for members in out.values() {
        if members.contains(&e1) {
            communities_with_e1 += 1;
        }
    }
    assert_eq!(communities_with_e1, 1);
}

// ── 7. 序列化 roundtrip ────────────────────────────────────────────────

#[test]
fn serde_roundtrip_all_types() {
    let entity = Entity::new("Elon Musk", "Unknown", 1.0).unwrap();
    roundtrip(&entity);

    let fact = AtomicFact::new("Alice", "age", "30", "2026", "ep1", 0.9, 1.0).unwrap();
    roundtrip(&fact);

    let he = Hyperedge::new(vec![ep("e1"), ep("e2")], HyperedgeType::Semantic, 1.0).unwrap();
    roundtrip(&he);

    let ep_node = Episode::new(
        ep("e1"),
        "content".to_string(),
        SourceType::Direct,
        FactTrack::Active,
        false,
        1,
        1.0,
        86400.0,
        TauShape::Exp,
        false,
        false,
        "ns".to_string(),
        "private".to_string(),
        1.0,
    );
    roundtrip(&ep_node);

    let community = Community::new(
        cid("c1"),
        "name".to_string(),
        "summary".to_string(),
        0.0,
        1.0,
        BTreeSet::from([ep("e1")]),
    );
    roundtrip(&community);

    let pv = PropertyVersion::new(
        PropertyVersionId("pv1".to_string()),
        EntityId("ent_x".to_string()),
        "attr".to_string(),
        "value".to_string(),
        1.0,
    );
    roundtrip(&pv);

    let conflict = Conflict::new(
        ConflictId("conf1".to_string()),
        ep("e1"),
        "conf_target".to_string(),
        "rule1".to_string(),
        1.0,
        false,
    );
    roundtrip(&conflict);
}

fn roundtrip<T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug>(
    v: &T,
) {
    let json = serde_json::to_value(v).expect("serialize");
    let back: T = serde_json::from_value(json).expect("deserialize");
    assert_eq!(v, &back, "roundtrip 不相等");
}

// ── 8. 非法构造拒绝（确定性 fuzz） ─────────────────────────────────────

#[test]
fn fuzz_illegal_inputs_rejected() {
    let mut rng = XorShift::new(0xDEADBEEF_CAFEF00D);
    let names = ["", " ", "a", "Elon Musk", "  spaced  ", "αβγ", "name!@#"];

    for _ in 0..500 {
        // 超边：随机成员列表，<2 必 Err，否则 Ok
        let n = rng.below(6); // 0..=5
        let members: Vec<EpisodeId> = (0..n)
            .map(|i| ep(&format!("e{i}_{}", rng.next_u64())))
            .collect();
        let result = Hyperedge::new(members.clone(), HyperedgeType::Episode, 0.0);
        if members.len() < 2 {
            assert!(matches!(result, Err(ModelError::HyperedgeTooFewMembers(_))));
        } else {
            assert!(result.is_ok());
        }

        // 实体名：空 → Err，否则 Ok
        let name = names[rng.below(names.len())];
        let eid = EntityId::for_name(name);
        if name.trim().is_empty() {
            assert!(eid.is_err());
        } else {
            assert!(eid.is_ok());
        }

        // fact 三元组：任一空 → Err
        let s = names[rng.below(names.len())];
        let p = names[rng.below(names.len())];
        let o = names[rng.below(names.len())];
        let fid = FactId::for_spov(s, p, o, "");
        if s.trim().is_empty() || p.trim().is_empty() || o.trim().is_empty() {
            assert!(fid.is_err());
        } else {
            assert!(fid.is_ok());
        }
    }
}

#[test]
fn fuzz_version_chain_never_exceeds_eight() {
    let entity = EntityId("ent_dummy".to_string());
    let mut chain = VersionChain::empty();
    for i in 0..50 {
        let pv = PropertyVersion::new(
            PropertyVersionId(format!("pv{i}")),
            entity.clone(),
            "a".to_string(),
            format!("v{i}"),
            (i * 7 % 20) as f64,
        );
        chain = chain.push(pv);
        assert!(chain.len() <= PROPERTY_MAX_VERSIONS);
    }
}

#[test]
fn fuzz_supersession_never_self_referential() {
    let mut rng = XorShift::new(0xF00D_CAFE_BEEF_0001);
    for _ in 0..200 {
        // 随机 active facts（subject/predicate 固定集合，object 随机）
        let n_active = rng.below(5);
        let mut active = Vec::new();
        for _ in 0..n_active {
            let obj = format!("obj{}", rng.below(10));
            let created = rng.below(100) as f64;
            active.push(AtomicFact::new("S", "P", &obj, "", "", 1.0, created).unwrap());
        }
        let new = AtomicFact::new("S", "P", "new_obj", "", "", 1.0, 50.0).unwrap();
        let outcome = apply_supersession(&active, &new, 51.0);

        let active_ids: BTreeSet<_> = active.iter().map(|f| f.id().clone()).collect();
        // to_mark_superseded 的 id 都在 active 中，且不等于 new.id
        for (id, _) in &outcome.to_mark_superseded {
            assert!(active_ids.contains(id), "superseded id 不在 active");
            assert_ne!(id, new.id(), "superseded id 自指 new");
        }
        // new_supersedes 指向 active 中存在的旧 id，且不等于 new.id
        if let Some(ns) = &outcome.new_supersedes {
            assert!(active_ids.contains(ns), "new_supersedes 不在 active");
            assert_ne!(ns, new.id(), "new_supersedes 自指");
        }
    }
}

// ── 9. 反序列化拒绝非法输入（关闭 derive(Deserialize) 绕过洞，B1 返修） ──

#[test]
fn deserialize_rejects_single_member_hyperedge() {
    let valid = Hyperedge::new(vec![ep("e1"), ep("e2")], HyperedgeType::Episode, 1.0).unwrap();
    let mut json = serde_json::to_value(&valid).unwrap();
    json["member_ids"] = serde_json::json!(["e1"]); // 降到 1 成员
    assert!(serde_json::from_value::<Hyperedge>(json).is_err());
}

#[test]
fn deserialize_rejects_empty_entity_name() {
    let valid = Entity::new("Alice", "Unknown", 1.0).unwrap();
    let mut json = serde_json::to_value(&valid).unwrap();
    json["name"] = serde_json::json!("  "); // trim 后为空
    assert!(serde_json::from_value::<Entity>(json).is_err());
}

#[test]
fn deserialize_rejects_empty_fact_predicate() {
    let valid = AtomicFact::new("Alice", "age", "30", "", "", 1.0, 1.0).unwrap();
    let mut json = serde_json::to_value(&valid).unwrap();
    json["predicate"] = serde_json::json!("  "); // trim 后为空
    assert!(serde_json::from_value::<AtomicFact>(json).is_err());
}

#[test]
fn deserialize_rejects_id_mismatch() {
    // Entity id 与 name 不一致 → Err(IdMismatch)
    let valid = Entity::new("Alice", "Unknown", 1.0).unwrap();
    let mut json = serde_json::to_value(&valid).unwrap();
    json["name"] = serde_json::json!("Bob"); // id 仍是 ent_<sha1("alice")>
    assert!(serde_json::from_value::<Entity>(json).is_err());

    // AtomicFact id 与三元组不一致 → Err(IdMismatch)
    let f = AtomicFact::new("Alice", "age", "30", "", "", 1.0, 1.0).unwrap();
    let mut fj = serde_json::to_value(&f).unwrap();
    fj["object"] = serde_json::json!("31"); // id 仍是 fact_<sha1(...,30,...)>
    assert!(serde_json::from_value::<AtomicFact>(fj).is_err());
}
