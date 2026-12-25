//! τ 衰减纯函数（TASK-20261224-22）。
//!
//! 对齐 `core/tau_decay.py::compute_tau` / `_frac_decay` 的三种衰减形态
//! （exp|pow|frac，默认 exp）。零 IO、零时钟（时间由入参注入）、零外部依赖。
//!
//! 漂移（显式）：
//! - D1：Python `validate()` 用 `assert` 硬崩 → Rust `TauConfig::new` 显式 `Err`。
//! - D2：不含 `_get_effective_tau_decay` 自适应 importance 调制（留后续状态机任务）。
//! - D3：exp underflow 哨兵 `-700.0` 严格 `<`：`exponent == -700.0` 不触发。

/// 衰减形态（默认 Exp）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TauForm {
    Exp,
    Pow,
    Frac,
}

impl TauForm {
    /// 字符串 → 形态（对齐 Python `tau_form ∈ {exp,pow,frac}`）。未知 → `UnknownForm`。
    pub fn parse(s: &str) -> Result<TauForm, TauError> {
        match s {
            "exp" => Ok(TauForm::Exp),
            "pow" => Ok(TauForm::Pow),
            "frac" => Ok(TauForm::Frac),
            _ => Err(TauError::UnknownForm),
        }
    }
}

/// τ 衰减配置（经 `TauConfig::new` 校验后不可非法）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TauConfig {
    /// 初始 τ（0,1]。
    pub tau_initial: f64,
    /// 衰减时间常数（秒），>0。
    pub tau_decay_seconds: f64,
    /// 衰减形态（默认 Exp）。
    pub form: TauForm,
    /// pow 专用指数 α ∈(0,1]；exp/frac 忽略。
    pub alpha: f64,
    /// frac 专用 K >=1（对数间隔指数模式数）。
    pub frac_k: usize,
    /// frac 专用尺度因子 >1.0。
    pub frac_scale_factor: f64,
}

impl Default for TauConfig {
    fn default() -> Self {
        Self {
            tau_initial: 1.0,
            tau_decay_seconds: 1800.0,
            form: TauForm::Exp,
            alpha: 0.5,
            frac_k: 8,
            frac_scale_factor: 10.0,
        }
    }
}

/// τ 配置校验错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TauError {
    /// `tau_initial` 不在 (0,1]。
    TauInitialOutOfRange,
    /// `tau_decay_seconds` <= 0。
    DecaySecondsNonPositive,
    /// 未知 form 串。
    UnknownForm,
    /// `alpha` 不在 (0,1]。
    AlphaOutOfRange,
    /// `frac_k == 0`。
    FracKZero,
    /// `frac_scale_factor` <= 1.0。
    FracScaleFactorTooSmall,
}

impl TauConfig {
    /// 校验构造；非法值显式 `Err`，不 panic。
    pub fn new(
        tau_initial: f64,
        tau_decay_seconds: f64,
        form: TauForm,
        alpha: f64,
        frac_k: usize,
        frac_scale_factor: f64,
    ) -> Result<TauConfig, TauError> {
        if !(tau_initial > 0.0 && tau_initial <= 1.0) {
            return Err(TauError::TauInitialOutOfRange);
        }
        if tau_decay_seconds <= 0.0 {
            return Err(TauError::DecaySecondsNonPositive);
        }
        // alpha 仅 pow 分支消费，但统一前置校验（对齐 Python validate 全字段校验）。
        if !(alpha > 0.0 && alpha <= 1.0) {
            return Err(TauError::AlphaOutOfRange);
        }
        if frac_k == 0 {
            return Err(TauError::FracKZero);
        }
        if frac_scale_factor <= 1.0 {
            return Err(TauError::FracScaleFactorTooSmall);
        }
        Ok(TauConfig {
            tau_initial,
            tau_decay_seconds,
            form,
            alpha,
            frac_k,
            frac_scale_factor,
        })
    }
}

/// 纯衰减函数：`now`/`created_at` 由调用方注入，不取系统时钟。
///
/// `dt = max(0, now - created_at)`；返回值 ∈ `[0.0, tau_initial]`
/// （exp 大 dt 下溢可至 0.0；pow/frac 恒 >0）。零 panic（配置已前置校验）。
pub fn tau_value(now: f64, created_at: f64, cfg: &TauConfig) -> f64 {
    let dt = (now - created_at).max(0.0);
    match cfg.form {
        TauForm::Pow => {
            // τ₀·(1 + dt/τc)^(-α)：α∈(0,1] 越小 → 长记忆越强。
            cfg.tau_initial * (1.0 + dt / cfg.tau_decay_seconds).powf(-cfg.alpha)
        }
        TauForm::Frac => frac_decay(dt, cfg),
        TauForm::Exp => {
            let exponent = -dt / cfg.tau_decay_seconds;
            // underflow 哨兵：严格 < -700 才归零（exponent == -700 保留 exp(-700) denormal）。
            if exponent < -700.0 {
                0.0
            } else {
                cfg.tau_initial * exponent.exp()
            }
        }
    }
}

/// Frac 近似：K 个对数间隔指数模式加权求和（重尾核近似）。
///
/// `s_k = τc·sf^k`、`w_k = 1/(k+1)`、`W=Σw_k`；结果乘 `τ₀`。
/// `K==1` 退化为 `τ₀·exp(-dt/τc)`（与 exp 完全一致，含哨兵不适用——frac 不设哨兵）。
fn frac_decay(dt: f64, cfg: &TauConfig) -> f64 {
    let tau_decay = cfg.tau_decay_seconds;
    if cfg.frac_k == 1 {
        return cfg.tau_initial * (-dt / tau_decay).exp();
    }
    let sf = cfg.frac_scale_factor;
    let mut w_sum = 0.0;
    let mut acc = 0.0;
    for k in 0..cfg.frac_k {
        let scale = tau_decay * sf.powi(k as i32);
        let w = 1.0 / (k as f64 + 1.0);
        acc += w * (-dt / scale).exp();
        w_sum += w;
    }
    cfg.tau_initial * acc / w_sum
}
