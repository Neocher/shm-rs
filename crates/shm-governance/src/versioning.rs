//! TASK-20261224-29 — SHM-RS M6 演化参数集版本化 + 回滚（配置切换）。
//!
//! 每次演化产出参数集版本 + 证据快照 + 门控裁决，整体不可变、以内容哈希
//! （`blake3` hex 64 位小写）标识。回滚 = 激活目标版本、其余 historical，链完整
//! （形态 1:1 借用 `core/schema_versioning.py::SchemaRegistry` 的 predecessor/
//! successor + active + rollback，载荷从 `SchemaState` 换成 `ParamVersion`）。
//!
//! 纯函数（均返回新 `VersionRegistry`，无内部可变态）、零 IO、零时钟（`now`
//! 注入，不进哈希）。审计只落数据形状 [`GovernanceAuditEntry`]，不写 27 真实链。

use std::collections::BTreeMap;

use crate::GovernanceError;
use crate::evolution_guard::{GateConfig, GuardDecision, RollbackConfig};

/// 首条审计条目的 `prev_hash`（全零 64 hex）。
pub const GENESIS_PREV_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// 证据快照（不可变，键集排序后冻结 + seed）。
#[derive(Debug, Clone, PartialEq)]
pub struct EvidenceSnapshot {
    base_keys: Vec<String>,
    cand_keys: Vec<String>,
    seed: i64,
}

impl EvidenceSnapshot {
    pub fn new(base_keys: Vec<String>, cand_keys: Vec<String>, seed: i64) -> Self {
        let mut base = base_keys;
        base.sort();
        base.dedup();
        let mut cand = cand_keys;
        cand.sort();
        cand.dedup();
        Self {
            base_keys: base,
            cand_keys: cand,
            seed,
        }
    }

    pub fn base_keys(&self) -> &[String] {
        &self.base_keys
    }

    pub fn cand_keys(&self) -> &[String] {
        &self.cand_keys
    }

    pub fn seed(&self) -> i64 {
        self.seed
    }
}

/// 演化参数载荷（直接复用 28 的公开类型，不复制）。
#[derive(Debug, Clone, PartialEq)]
pub struct EvolutionParams {
    gate: GateConfig,
    rollback: RollbackConfig,
    schema_version: u32,
}

impl EvolutionParams {
    pub fn new(gate: GateConfig, rollback: RollbackConfig, schema_version: u32) -> Self {
        Self {
            gate,
            rollback,
            schema_version,
        }
    }

    pub fn gate(&self) -> &GateConfig {
        &self.gate
    }

    pub fn rollback(&self) -> &RollbackConfig {
        &self.rollback
    }

    pub fn schema_version(&self) -> u32 {
        self.schema_version
    }
}

/// 参数集版本（不可变 + 内容哈希标识）。
#[derive(Debug, Clone, PartialEq)]
pub struct ParamVersion {
    version: u64,
    param_hash: String,
    params: EvolutionParams,
    evidence: EvidenceSnapshot,
    verdict: GuardDecision,
    created_at: f64,
    predecessor: Option<String>,
    successor: Option<String>,
    active: bool,
}

impl ParamVersion {
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn param_hash(&self) -> &str {
        &self.param_hash
    }

    pub fn params(&self) -> &EvolutionParams {
        &self.params
    }

    pub fn evidence(&self) -> &EvidenceSnapshot {
        &self.evidence
    }

    pub fn verdict(&self) -> &GuardDecision {
        &self.verdict
    }

    pub fn created_at(&self) -> f64 {
        self.created_at
    }

    pub fn predecessor(&self) -> Option<&str> {
        self.predecessor.as_deref()
    }

    pub fn successor(&self) -> Option<&str> {
        self.successor.as_deref()
    }

    pub fn active(&self) -> bool {
        self.active
    }
}

/// 纯函数版本注册表（不可变值，key = param_hash）。
#[derive(Debug, Clone, PartialEq)]
pub struct VersionRegistry {
    versions: BTreeMap<String, ParamVersion>,
    /// 最新版本（successor=None），create/supersede 时更新，rollback 不改。
    head: Option<String>,
}

impl VersionRegistry {
    pub fn versions(&self) -> &BTreeMap<String, ParamVersion> {
        &self.versions
    }

    pub fn head_hash(&self) -> Option<&str> {
        self.head.as_deref()
    }
}

/// 与 28 `round4` 同口径：`(x * 10000.0).round() / 10000.0`。
fn round4(x: f64) -> f64 {
    (x * 10000.0).round() / 10000.0
}

/// 门控裁决 → 稳定字符串（`Accept` / `Reject:<reason>` / `Rollback:<net>:<reason>`）。
/// `net` 先 round4 再 `{:?}`（最短往返表示），避免外部构造未 round4 net 导致哈希漂移；
/// `reason` 用 `GateReason` Display。
fn verdict_str(v: &GuardDecision) -> String {
    match v {
        GuardDecision::Accept => "Accept".to_string(),
        GuardDecision::Reject { reason } => format!("Reject:{reason}"),
        GuardDecision::Rollback { net, reason } => format!("Rollback:{:?}:{reason}", round4(*net)),
    }
}

/// 内容哈希 canonical 拼接串（手写，非 `serde_json::to_string` 的 map 序依赖）。
/// f64 字段一律 `{:?}`（Debug 最短往返表示），不用固定小数位（避免 1.0/1.00 漂移）。
fn canonical(
    params: &EvolutionParams,
    evidence: &EvidenceSnapshot,
    verdict: &GuardDecision,
) -> String {
    let gate = params.gate();
    let rollback = params.rollback();
    let base_keys = evidence.base_keys().join(",");
    let cand_keys = evidence.cand_keys().join(",");
    format!(
        "schema_version={}|alpha={:?}|eps={:?}|reg_cap={}|n_boot={}|material={:?}|rollback_threshold={:?}|base_keys=[{}]|cand_keys=[{}]|seed={}|verdict={}",
        params.schema_version(),
        gate.alpha,
        gate.eps,
        gate.reg_cap,
        gate.n_boot,
        gate.material,
        rollback.rollback_threshold,
        base_keys,
        cand_keys,
        evidence.seed(),
        verdict_str(verdict),
    )
}

/// `blake3_hex(canonical(...))`（64 位小写 hex）。`created_at` 不进哈希。
fn compute_param_hash(
    params: &EvolutionParams,
    evidence: &EvidenceSnapshot,
    verdict: &GuardDecision,
) -> String {
    blake3::hash(canonical(params, evidence, verdict).as_bytes()).to_string()
}

/// 新建版本（version=1，active=true，head=Some(hash)）。
pub fn create(
    params: EvolutionParams,
    evidence: EvidenceSnapshot,
    verdict: GuardDecision,
    now: f64,
) -> (VersionRegistry, ParamVersion) {
    let param_hash = compute_param_hash(&params, &evidence, &verdict);
    let pv = ParamVersion {
        version: 1,
        param_hash: param_hash.clone(),
        params,
        evidence,
        verdict,
        created_at: now,
        predecessor: None,
        successor: None,
        active: true,
    };
    let mut versions = BTreeMap::new();
    versions.insert(param_hash.clone(), pv.clone());
    let registry = VersionRegistry {
        versions,
        head: Some(param_hash),
    };
    (registry, pv)
}

/// 关旧开新（1:1 `SchemaRegistry.supersede`）。非 active 版本 → `Err`。
pub fn supersede(
    registry: &VersionRegistry,
    base_hash: &str,
    params: EvolutionParams,
    evidence: EvidenceSnapshot,
    verdict: GuardDecision,
    now: f64,
) -> Result<(VersionRegistry, ParamVersion), GovernanceError> {
    let base =
        registry
            .versions
            .get(base_hash)
            .ok_or_else(|| GovernanceError::VersionNotFound {
                hash: base_hash.to_string(),
            })?;
    if !base.active {
        return Err(GovernanceError::InvalidState {
            key: base_hash.to_string(),
        });
    }
    let new_hash = compute_param_hash(&params, &evidence, &verdict);
    let mut new_registry = registry.clone();
    if let Some(old) = new_registry.versions.get_mut(base_hash) {
        old.active = false;
        old.successor = Some(new_hash.clone());
    }
    let pv = ParamVersion {
        version: base.version + 1,
        param_hash: new_hash.clone(),
        params,
        evidence,
        verdict,
        created_at: now,
        predecessor: Some(base_hash.to_string()),
        successor: None,
        active: true,
    };
    new_registry.versions.insert(new_hash.clone(), pv.clone());
    new_registry.head = Some(new_hash);
    Ok((new_registry, pv))
}

/// 沿 predecessor 走到根再反序，返回 root→newest 的有序版本链。
pub fn lineage(
    registry: &VersionRegistry,
    hash: &str,
) -> Result<Vec<ParamVersion>, GovernanceError> {
    let mut node = registry
        .versions
        .get(hash)
        .ok_or_else(|| GovernanceError::VersionNotFound {
            hash: hash.to_string(),
        })?;
    let mut chain: Vec<ParamVersion> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    loop {
        if !seen.insert(node.param_hash.clone()) {
            break; // 环保护（防御性）
        }
        chain.push(node.clone());
        match node.predecessor.as_deref() {
            Some(pred) => match registry.versions.get(pred) {
                Some(p) => node = p,
                None => break,
            },
            None => break,
        }
    }
    chain.reverse();
    Ok(chain)
}

/// 沿 successor 走到最新版本（successor=None 的头）。
pub fn head(registry: &VersionRegistry, hash: &str) -> Result<ParamVersion, GovernanceError> {
    let mut node = registry
        .versions
        .get(hash)
        .ok_or_else(|| GovernanceError::VersionNotFound {
            hash: hash.to_string(),
        })?;
    while let Some(succ) = node.successor.clone() {
        match registry.versions.get(&succ) {
            Some(s) => node = s,
            None => break,
        }
    }
    Ok(node.clone())
}

/// 当前生效版本（active==true 的唯一版本，即「配置切换」的取值点）。
pub fn active_version(registry: &VersionRegistry) -> Option<ParamVersion> {
    registry.versions.values().find(|v| v.active).cloned()
}

/// 回滚到历史版本：目标 version active、其余（同 lineage 内）historical，链完整。
/// 幂等：回滚到已 active 版本 → `Ok` 且结果一致。
pub fn rollback_to(
    registry: &VersionRegistry,
    hash: &str,
    to_version: u64,
) -> Result<VersionRegistry, GovernanceError> {
    let chain = lineage(registry, hash)?;
    let target = chain.iter().find(|v| v.version == to_version);
    match target {
        None => Err(GovernanceError::VersionNotInLineage {
            hash: hash.to_string(),
            to_version,
            lineage: chain.iter().map(|v| v.version).collect(),
        }),
        Some(target) => {
            let mut new_registry = registry.clone();
            // 唯一 active 不变量：整库反激活、仅目标版本 active。
            // 用 `param_hash` 而非 `version` 作 identity：免疫 D4「回滚后再 supersede」
            // 产生的孤儿版本号碰撞；`lineage(hash)` 只是定位 target 的前缀链，反激活
            // 必须覆盖整个 registry（含 successor 侧更新版本），否则中间 hash 会留两个
            // active（破坏唯一 active）。
            for entry in new_registry.versions.values_mut() {
                entry.active = entry.param_hash == target.param_hash;
            }
            Ok(new_registry)
        }
    }
}

/// 治理审计条目（数据形状，不写真实链；append 留 M6/M8 接线）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GovernanceAuditEntry {
    pub event: String,
    pub version: u64,
    pub prev_hash: String,
    pub hash: String,
}

/// 产出审计条目：`hash = blake3(event | prev_hash | version | payload)`。
/// `payload` = 涉及版本的 `param_hash`。
pub fn audit_entry(
    event: &str,
    version: u64,
    prev_hash: &str,
    param_hash: &str,
) -> GovernanceAuditEntry {
    let hash =
        blake3::hash(format!("{event}|{prev_hash}|{version}|{param_hash}").as_bytes()).to_string();
    GovernanceAuditEntry {
        event: event.to_string(),
        version,
        prev_hash: prev_hash.to_string(),
        hash,
    }
}
