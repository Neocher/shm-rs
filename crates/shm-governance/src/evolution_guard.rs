//! TASK-20261224-28 — SHM-RS M6 演化门 EvolutionGuard。
//!
//! 两件事：
//! 1. bootstrap CI 门：1:1 对齐 CPython `core/validation_gate.py::held_out_paired_gate`
//!    （配对 held-out 显著性检验，纯函数）。
//! 2. 0.15 回滚阈值：SDD §2.6 规格性新增，经 [`evaluate`] 控制流裁决。
//!
//! 零外部依赖：PRNG 手写 MT19937（逐字节对齐 CPython `random.Random`）。
//! 无 Verus、零 TRUSTED、无 assume/admit（test-backed，见 tests/evolution_guard.rs）。

use std::collections::BTreeMap;

/// 门控配置（对齐 CPython `held_out_paired_gate` 默认参数）。
#[derive(Debug, Clone, PartialEq)]
pub struct GateConfig {
    pub alpha: f64,
    pub reg_cap: usize,
    pub eps: f64,
    pub n_boot: usize,
    pub material: f64,
}

impl Default for GateConfig {
    fn default() -> Self {
        Self {
            alpha: 0.05,
            reg_cap: 0,
            eps: 1e-9,
            n_boot: 3000,
            material: 0.0,
        }
    }
}

/// 回滚阈值配置（SDD §2.6 规格性新增，默认 0.15）。
#[derive(Debug, Clone, PartialEq)]
pub struct RollbackConfig {
    pub rollback_threshold: f64,
}

impl Default for RollbackConfig {
    fn default() -> Self {
        Self {
            rollback_threshold: 0.15,
        }
    }
}

/// 门控裁决理由（字符串与 CPython 真值源逐字对齐）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateReason {
    NoComparableItems,
    NetImprovement,
    CiIncludesZero,
    RegressedExceedsCap { n_dn: usize, reg_cap: usize },
}

impl std::fmt::Display for GateReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GateReason::NoComparableItems => f.write_str("no comparable items"),
            GateReason::NetImprovement => f.write_str("net improvement, CI excludes 0"),
            GateReason::CiIncludesZero => f.write_str("CI includes 0: not significant"),
            GateReason::RegressedExceedsCap { n_dn, reg_cap } => {
                write!(f, "{n_dn} regressed items exceeds the cap of {reg_cap}")
            }
        }
    }
}

/// 配对 held-out 显著性检验裁决。
#[derive(Debug, Clone, PartialEq)]
pub struct PairedVerdict {
    pub accept: bool,
    pub net: f64,
    pub ci: (f64, f64),
    pub n_improved: usize,
    pub n_regressed: usize,
    pub reason: GateReason,
}

/// 演化门最终裁决。
#[derive(Debug, Clone, PartialEq)]
pub enum GuardDecision {
    Accept,
    Reject { reason: GateReason },
    Rollback { net: f64, reason: GateReason },
}

/// PRNG 抽象（确定性、可注入），对齐 Python `random.Random.randrange`。
pub trait BootstrapRng {
    /// 返回 `[0, n)` 内随机整数，对齐 CPython `_randbelow_with_getrandbits`
    /// 的拒绝采样语义。
    fn randrange(&mut self, n: usize) -> usize;
}

/// 手写 MT19937，逐字节匹配 CPython `random.Random(seed)`。
#[derive(Debug, Clone)]
pub struct Mt19937 {
    mt: [u32; 624],
    index: usize,
}

const MT_N: usize = 624;
const MT_M: usize = 397;
const MATRIX_A: u32 = 0x9908_b0df;
const UPPER_MASK: u32 = 0x8000_0000;
const LOWER_MASK: u32 = 0x7fff_ffff;

impl Mt19937 {
    /// `random.Random(seed)`：把 `abs(seed) & 0xffffffff` 作为单个 32-bit
    /// 小端 word 喂 `init_by_array`。
    pub fn new(seed: i64) -> Self {
        let key = [(seed.unsigned_abs() & 0xffff_ffff) as u32];
        let mut mt = [0u32; MT_N];
        init_genrand(&mut mt, 19650218);
        init_by_array(&mut mt, &key);
        mt[0] = 0x8000_0000;
        Self { mt, index: MT_N }
    }

    /// `getrandbits(k)`，k ∈ 1..=32（本任务 n≤20，k≤5，足矣）。
    pub fn getrandbits(&mut self, k: u32) -> u32 {
        debug_assert!((1..=32).contains(&k));
        self.genrand_uint32() >> (32 - k)
    }

    fn genrand_uint32(&mut self) -> u32 {
        let mag01 = [0u32, MATRIX_A];
        let mt = &mut self.mt;
        if self.index >= MT_N {
            let mut kk = 0;
            while kk < MT_N - MT_M {
                let y = (mt[kk] & UPPER_MASK) | (mt[kk + 1] & LOWER_MASK);
                mt[kk] = mt[kk + MT_M] ^ (y >> 1) ^ mag01[(y & 1) as usize];
                kk += 1;
            }
            while kk < MT_N - 1 {
                let y = (mt[kk] & UPPER_MASK) | (mt[kk + 1] & LOWER_MASK);
                mt[kk] = mt[kk + MT_M - MT_N] ^ (y >> 1) ^ mag01[(y & 1) as usize];
                kk += 1;
            }
            let y = (mt[MT_N - 1] & UPPER_MASK) | (mt[0] & LOWER_MASK);
            mt[MT_N - 1] = mt[MT_M - 1] ^ (y >> 1) ^ mag01[(y & 1) as usize];
            self.index = 0;
        }
        let mut y = mt[self.index];
        self.index += 1;
        y ^= y >> 11;
        y ^= (y << 7) & 0x9d2c_5680;
        y ^= (y << 15) & 0xefc6_0000;
        y ^= y >> 18;
        y
    }
}

impl BootstrapRng for Mt19937 {
    fn randrange(&mut self, n: usize) -> usize {
        debug_assert!(n > 0);
        let k = usize::BITS - n.leading_zeros();
        loop {
            let r = self.getrandbits(k) as usize;
            if r < n {
                return r;
            }
        }
    }
}

fn init_genrand(mt: &mut [u32; MT_N], s: u32) {
    mt[0] = s;
    for i in 1..MT_N {
        mt[i] = (1812433253u32.wrapping_mul(mt[i - 1] ^ (mt[i - 1] >> 30))).wrapping_add(i as u32);
    }
}

fn init_by_array(mt: &mut [u32; MT_N], key: &[u32]) {
    let key_len = key.len();
    let mut i = 1usize;
    let mut j = 0usize;
    let mut k = MT_N.max(key_len);
    while k > 0 {
        k -= 1;
        mt[i] = (mt[i] ^ ((mt[i - 1] ^ (mt[i - 1] >> 30)).wrapping_mul(1664525)))
            .wrapping_add(key[j])
            .wrapping_add(j as u32);
        i += 1;
        j += 1;
        if i >= MT_N {
            mt[0] = mt[MT_N - 1];
            i = 1;
        }
        if j >= key_len {
            j = 0;
        }
    }
    let mut k = MT_N - 1;
    while k > 0 {
        k -= 1;
        mt[i] = (mt[i] ^ ((mt[i - 1] ^ (mt[i - 1] >> 30)).wrapping_mul(1566083941)))
            .wrapping_sub(i as u32);
        i += 1;
        if i >= MT_N {
            mt[0] = mt[MT_N - 1];
            i = 1;
        }
    }
}

/// `statistics.mean` 逐位对齐：朴素 f64 求和（§4 golden 已验等价于 Fraction
/// 精确求和在 round(4) 下的结果；bootstrap 均值相距 ≥0.01 ≫ 1e-16，排序稳定）。
fn mean(v: &[f64]) -> f64 {
    let s: f64 = v.iter().sum();
    s / v.len() as f64
}

/// `round(x, 4)`：本任务 golden 值均不在 .xxxx5 中点，`f64::round` 半远离零
/// 与 CPython 半偶一致。
fn round4(x: f64) -> f64 {
    (x * 10000.0).round() / 10000.0
}

/// 配对 held-out 显著性检验（1:1 对齐 `core/validation_gate.py::held_out_paired_gate`）。
pub fn held_out_paired_gate(
    base: &BTreeMap<String, Vec<f64>>,
    cand: &BTreeMap<String, Vec<f64>>,
    cfg: &GateConfig,
    rng: &mut impl BootstrapRng,
) -> PairedVerdict {
    let items: Vec<&String> = base.keys().filter(|k| cand.contains_key(*k)).collect();
    let diffs: Vec<f64> = items
        .iter()
        .map(|k| mean(&cand[*k]) - mean(&base[*k]))
        .collect();

    if diffs.is_empty() {
        return PairedVerdict {
            accept: false,
            net: 0.0,
            ci: (0.0, 0.0),
            n_improved: 0,
            n_regressed: 0,
            reason: GateReason::NoComparableItems,
        };
    }

    let net = mean(&diffs);
    let floor = cfg.eps.max(cfg.material);
    let n_up = diffs.iter().filter(|&&x| x > floor).count();
    let n_dn = diffs.iter().filter(|&&x| x < -floor).count();

    let n = diffs.len();
    let mut boots: Vec<f64> = (0..cfg.n_boot)
        .map(|_| {
            let sample: Vec<f64> = (0..n).map(|_| diffs[rng.randrange(n)]).collect();
            mean(&sample)
        })
        .collect();
    boots.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let lo = boots[((cfg.alpha / 2.0) * cfg.n_boot as f64) as usize];
    let hi = boots[(((1.0 - cfg.alpha / 2.0) * cfg.n_boot as f64) as usize) - 1];

    let accept = (lo > 0.0) && (n_dn <= cfg.reg_cap);
    let reason = if accept {
        GateReason::NetImprovement
    } else if lo <= 0.0 {
        GateReason::CiIncludesZero
    } else {
        GateReason::RegressedExceedsCap {
            n_dn,
            reg_cap: cfg.reg_cap,
        }
    };

    PairedVerdict {
        accept,
        net: round4(net),
        ci: (round4(lo), round4(hi)),
        n_improved: n_up,
        n_regressed: n_dn,
        reason,
    }
}

/// 演化门裁决：0.15 回滚阈值控制流。
///
/// - `gate.accept == true` → [`GuardDecision::Accept`]
/// - `gate.accept == false && net < -threshold` → [`GuardDecision::Rollback`]（带原 gate reason）
/// - 否则 → [`GuardDecision::Reject`]
pub fn evaluate(
    base: &BTreeMap<String, Vec<f64>>,
    cand: &BTreeMap<String, Vec<f64>>,
    gate_cfg: &GateConfig,
    rollback_cfg: &RollbackConfig,
    rng: &mut impl BootstrapRng,
) -> GuardDecision {
    let v = held_out_paired_gate(base, cand, gate_cfg, rng);
    if v.accept {
        GuardDecision::Accept
    } else if v.net < -rollback_cfg.rollback_threshold {
        GuardDecision::Rollback {
            net: v.net,
            reason: v.reason,
        }
    } else {
        GuardDecision::Reject { reason: v.reason }
    }
}
