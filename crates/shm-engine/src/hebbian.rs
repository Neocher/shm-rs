//! Hebbian 共激活边权更新纯函数（TASK-20261224-23）。
//!
//! 对齐 `core/hebbian.py::SparseHebbianUpdater` 的纯计算部分：成对共激活 Δw 更新 +
//! 双向对称写 + top-K 剪枝 + τ-Hebbian 联动衰减。零 IO/零时钟、零外部依赖。
//!
//! 漂移（显式，均已批准）：
//! - D1：`max_connections_per_node` 死配置不移植（Rust 只留 4 个生效字段）。
//! - D2：`top_k_map` 死代码不移植（更新循环本就遍历全对 i<j）。
//! - D3：`compute_connection_strength` 不含 d_ij（照 Python 与 update 的不一致原样复刻）。
//! - D4：`d_ij` docstring 域声明未强制，Rust 不 clamp。
//! - 任务单公式的「τ_decay」实为 `decay_constant`（Hebbian 权重衰减常数）。

use std::collections::BTreeMap;

/// Hebbian 学习配置（只含 Python 实际生效字段；`max_connections_per_node` 死配置不移植）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HebbianConfig {
    /// 每节点保留的最强连接数 K（默认 8）。
    pub k_sparsity: usize,
    /// 学习率 η（默认 0.1）。
    pub learning_rate: f64,
    /// 权重衰减常数（默认 0.01；任务单公式的「τ_decay」实指此项）。
    pub decay_constant: f64,
    /// 激活度阈值（默认 0.3，低于此不更新，严格 `<` 跳过）。
    pub activation_threshold: f64,
}

impl Default for HebbianConfig {
    fn default() -> Self {
        Self {
            k_sparsity: 8,
            learning_rate: 0.1,
            decay_constant: 0.01,
            activation_threshold: 0.3,
        }
    }
}

/// Hebbian 配置校验错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HebbianError {
    /// `k_sparsity == 0`。
    KsparsityZero,
    /// `learning_rate < 0`。
    LearningRateNegative,
    /// `decay_constant < 0`。
    DecayConstantNegative,
    /// `activation_threshold < 0` 或 `> 1`。
    ActivationThresholdOutOfRange,
}

impl HebbianConfig {
    /// 校验构造；非法值显式 `Err`，不 panic。
    pub fn new(
        k_sparsity: usize,
        learning_rate: f64,
        decay_constant: f64,
        activation_threshold: f64,
    ) -> Result<HebbianConfig, HebbianError> {
        if k_sparsity == 0 {
            return Err(HebbianError::KsparsityZero);
        }
        if learning_rate < 0.0 {
            return Err(HebbianError::LearningRateNegative);
        }
        if decay_constant < 0.0 {
            return Err(HebbianError::DecayConstantNegative);
        }
        if !(0.0..=1.0).contains(&activation_threshold) {
            return Err(HebbianError::ActivationThresholdOutOfRange);
        }
        Ok(HebbianConfig {
            k_sparsity,
            learning_rate,
            decay_constant,
            activation_threshold,
        })
    }
}

/// 本体距离因子查表：先 `(ni,nj)` 再 `(nj,ni)`，缺省 1.0（对齐 `_get_ont_dist`）。
fn ont_dist(ont: Option<&BTreeMap<(String, String), f64>>, ni: &str, nj: &str) -> f64 {
    let Some(map) = ont else {
        return 1.0;
    };
    if let Some(d) = map.get(&(ni.to_string(), nj.to_string())) {
        return *d;
    }
    if let Some(d) = map.get(&(nj.to_string(), ni.to_string())) {
        return *d;
    }
    1.0
}

/// 执行一次稀疏 Hebbian 更新（纯计算，原地改 `all_connections`）。
///
/// `active_nodes` / `all_connections` / `ont_dist` 均用 `BTreeMap`（键序确定），
/// 消除 Python `dict`/`heapq` 插入序不确定性。返回更新日志
/// `Vec<(src, dst, new_weight)>`（供后续持久化接线用，本任务不写库）。
pub fn hebbian_update(
    active_nodes: &BTreeMap<String, f64>,
    all_connections: &mut BTreeMap<String, BTreeMap<String, f64>>,
    ont_map: Option<&BTreeMap<(String, String), f64>>,
    cfg: &HebbianConfig,
) -> Vec<(String, String, f64)> {
    let threshold = cfg.activation_threshold;
    let eta = cfg.learning_rate;
    let decay = cfg.decay_constant;

    // active_ids 按键升序（BTreeMap 确定性），对齐 Python `list(keys())` 但消除插入序不确定性。
    let active_ids: Vec<&String> = active_nodes.keys().collect();
    let mut updates: Vec<(String, String, f64)> = Vec::new();

    for i in 0..active_ids.len() {
        let ni = active_ids[i];
        let ai = *active_nodes.get(ni).unwrap_or(&0.0);
        if ai < threshold {
            continue;
        }
        for &nj in &active_ids[i + 1..] {
            let aj = *active_nodes.get(nj).unwrap_or(&0.0);
            if aj < threshold {
                continue;
            }
            let d_ij = ont_dist(ont_map, ni, nj);
            // 读 [ni][nj]（与 Python `all_connections.get(ni, {}).get(nj, 0)` 一致）。
            let current_w = all_connections
                .get(ni)
                .and_then(|m| m.get(nj))
                .copied()
                .unwrap_or(0.0);
            let delta = eta * (ai * aj * d_ij - current_w * decay);
            let new_weight = current_w + delta;
            // 双向对称写。
            all_connections
                .entry(ni.clone())
                .or_default()
                .insert(nj.clone(), new_weight);
            all_connections
                .entry(nj.clone())
                .or_default()
                .insert(ni.clone(), new_weight);
            updates.push((ni.clone(), nj.clone(), new_weight));
        }
    }

    // 剪枝：每个 active node 的连接数 > K 才剪（==K 不剪，对齐 Python 严格 `>K`）。
    for nid in active_ids {
        let pruned_opt = {
            let conns = all_connections.get(nid);
            conns.and_then(|c| {
                if c.len() > cfg.k_sparsity {
                    Some(prune_connections(c, cfg))
                } else {
                    None
                }
            })
        };
        if let Some(pruned) = pruned_opt {
            all_connections.insert(nid.clone(), pruned);
        }
    }

    updates
}

/// 单连接 Hebbian 更新量（**无 d_ij**，对齐 `compute_connection_strength`）。
pub fn compute_connection_strength(
    node_i_activation: f64,
    node_j_activation: f64,
    current_weight: f64,
    cfg: &HebbianConfig,
) -> f64 {
    cfg.learning_rate
        * (node_i_activation * node_j_activation - current_weight * cfg.decay_constant)
}

/// top-K 剪枝（`len<=K` 原样返回；`>K` 保留「权重降序 + node_id 升序」top-K）。
pub fn prune_connections(
    conns: &BTreeMap<String, f64>,
    cfg: &HebbianConfig,
) -> BTreeMap<String, f64> {
    if conns.len() <= cfg.k_sparsity {
        return conns.clone();
    }
    let mut items: Vec<(&String, &f64)> = conns.iter().collect();
    items.sort_by(|a, b| {
        // 权重降序；tie 时 node_id 升序（确定性，替换 Python nlargest 插入序 tie）。
        b.1.partial_cmp(a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.0.cmp(b.0))
    });
    items
        .into_iter()
        .take(cfg.k_sparsity)
        .map(|(k, v)| (k.clone(), *v))
        .collect()
}

/// τ-Hebbian 联动：低 τ 节点（`tau < decay_threshold`）连接权重 `×(tau/decay_threshold)`。
///
/// `tau_map` 缺省 0.5（对齐 Python）。**不重算 τ**（调用方先用 22 的 `tau_value` 生成
/// `tau_map` 再传入）。原地改 `all_connections`。
pub fn tau_decay_connections(
    all_connections: &mut BTreeMap<String, BTreeMap<String, f64>>,
    tau_map: &BTreeMap<String, f64>,
    decay_threshold: f64,
) {
    if tau_map.is_empty() {
        return;
    }
    for (nid, conns) in all_connections.iter_mut() {
        let tau = tau_map.get(nid).copied().unwrap_or(0.5);
        if tau < decay_threshold {
            let factor = tau / decay_threshold;
            for w in conns.values_mut() {
                *w *= factor;
            }
        }
    }
}
