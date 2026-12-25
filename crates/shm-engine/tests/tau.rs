//! τ 衰减纯函数测试（TASK-20261224-22）。
//!
//! 10 个 Python 现算 golden 向量 + 11 组断言（容差 ≤1e-12，下溢/哨兵用 `==0.0`）。
//! 无 Verus（shm-engine test-backed），无外部依赖。

use shm_engine::{TauConfig, TauError, TauForm, tau_value};

const EPS: f64 = 1e-12;

fn cfg(form: TauForm, alpha: f64, k: usize, sf: f64) -> TauConfig {
    TauConfig::new(1.0, 1800.0, form, alpha, k, sf).expect("合法配置")
}

/// 固定 seed xorshift64（确定性 property）。
fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

#[test]
fn golden_vectors_exp() {
    let c = cfg(TauForm::Exp, 0.5, 8, 10.0);
    assert!((tau_value(0.0, 0.0, &c) - 1.0).abs() < EPS);
    assert!((tau_value(1800.0, 0.0, &c) - 0.36787944117144233).abs() < EPS);
    assert!((tau_value(3600.0, 0.0, &c) - 0.1353352832366127).abs() < EPS);
    // exponent = -1111.1 < -700 → 哨兵 → 0.0
    assert_eq!(tau_value(2000000.0, 0.0, &c), 0.0);
    // exponent = -555.6（denormal，不触发哨兵）
    assert!((tau_value(1000000.0, 0.0, &c) - 5.312364080113972e-242).abs() < 1e-252);
}

#[test]
fn golden_vectors_pow() {
    let c = cfg(TauForm::Pow, 0.5, 8, 10.0);
    assert!((tau_value(0.0, 0.0, &c) - 1.0).abs() < EPS);
    // 1/√2（α=0.5, dt=τc → 2^(-0.5)）
    assert!((tau_value(1800.0, 0.0, &c) - std::f64::consts::FRAC_1_SQRT_2).abs() < EPS);
}

#[test]
fn golden_vectors_frac() {
    // K==1 退化 == exp
    let c1 = cfg(TauForm::Frac, 0.5, 1, 10.0);
    assert!((tau_value(1800.0, 0.0, &c1) - 0.36787944117144233).abs() < EPS);
    // K==8, sf=10 重尾近似
    let c8 = cfg(TauForm::Frac, 0.5, 8, 10.0);
    assert!((tau_value(0.0, 0.0, &c8) - 1.0).abs() < EPS);
    assert!((tau_value(1800.0, 0.0, &c8) - 0.7485922798602378).abs() < EPS);
}

#[test]
fn negative_dt_clamps_to_zero() {
    // now < created_at → dt clamp 0 → 返回 tau_initial（不分形态）
    for form in [TauForm::Exp, TauForm::Pow, TauForm::Frac] {
        let c = cfg(form, 0.5, 8, 10.0);
        assert_eq!(tau_value(100.0, 200.0, &c), 1.0, "{form:?}");
    }
}

#[test]
fn dt_zero_returns_initial_all_forms() {
    for form in [TauForm::Exp, TauForm::Pow, TauForm::Frac] {
        let c = cfg(form, 0.5, 8, 10.0);
        assert_eq!(tau_value(0.0, 0.0, &c), 1.0, "{form:?}");
    }
}

#[test]
fn monotonic_non_increasing_all_forms() {
    for form in [TauForm::Exp, TauForm::Pow, TauForm::Frac] {
        let c = cfg(form, 0.5, 8, 10.0);
        let mut prev = f64::INFINITY;
        for dt in [0.0, 10.0, 100.0, 1000.0, 5000.0, 20000.0] {
            let v = tau_value(dt, 0.0, &c);
            assert!(v <= prev + EPS, "{form:?} dt={dt}: {v} > {prev}");
            prev = v;
        }
    }
}

#[test]
fn value_range_all_forms() {
    let exp = cfg(TauForm::Exp, 0.5, 8, 10.0);
    let pow = cfg(TauForm::Pow, 0.5, 8, 10.0);
    let frac = cfg(TauForm::Frac, 0.5, 8, 10.0);
    for dt in [0.0, 1.0, 1000.0, 1e6, 1e7] {
        for c in [&exp, &pow, &frac] {
            let v = tau_value(dt, 0.0, c);
            assert!((0.0..=1.0).contains(&v), "dt={dt}: {v}");
        }
    }
    // pow/frac 大 dt 恒 >0（无下溢哨兵）；exp 可至 0.0
    assert!(tau_value(1e7, 0.0, &pow) > 0.0);
    assert!(tau_value(1e7, 0.0, &frac) > 0.0);
}

#[test]
fn alpha_smaller_decays_slower() {
    let slow = cfg(TauForm::Pow, 0.3, 8, 10.0);
    let fast = cfg(TauForm::Pow, 0.9, 8, 10.0);
    for dt in [100.0, 1800.0, 3600.0, 10000.0] {
        let vs = tau_value(dt, 0.0, &slow);
        let vf = tau_value(dt, 0.0, &fast);
        assert!(vs >= vf - EPS, "dt={dt}: slow={vs} < fast={vf}");
    }
}

#[test]
fn frac_k1_equals_exp() {
    let f = cfg(TauForm::Frac, 0.5, 1, 10.0);
    let e = cfg(TauForm::Exp, 0.5, 8, 10.0);
    for dt in [0.0, 1.0, 1800.0, 5000.0, 1e6] {
        assert_eq!(tau_value(dt, 0.0, &f), tau_value(dt, 0.0, &e), "dt={dt}");
    }
}

#[test]
fn invalid_config_returns_err() {
    // tau_initial 非法
    assert_eq!(
        TauConfig::new(0.0, 1800.0, TauForm::Exp, 0.5, 8, 10.0),
        Err(TauError::TauInitialOutOfRange)
    );
    assert_eq!(
        TauConfig::new(1.5, 1800.0, TauForm::Exp, 0.5, 8, 10.0),
        Err(TauError::TauInitialOutOfRange)
    );
    // tau_decay_seconds 非法
    assert_eq!(
        TauConfig::new(1.0, 0.0, TauForm::Exp, 0.5, 8, 10.0),
        Err(TauError::DecaySecondsNonPositive)
    );
    assert_eq!(
        TauConfig::new(1.0, -1.0, TauForm::Exp, 0.5, 8, 10.0),
        Err(TauError::DecaySecondsNonPositive)
    );
    // alpha 非法
    assert_eq!(
        TauConfig::new(1.0, 1800.0, TauForm::Pow, 0.0, 8, 10.0),
        Err(TauError::AlphaOutOfRange)
    );
    assert_eq!(
        TauConfig::new(1.0, 1800.0, TauForm::Pow, 1.1, 8, 10.0),
        Err(TauError::AlphaOutOfRange)
    );
    // frac_k == 0
    assert_eq!(
        TauConfig::new(1.0, 1800.0, TauForm::Frac, 0.5, 0, 10.0),
        Err(TauError::FracKZero)
    );
    // frac_scale_factor <= 1.0
    assert_eq!(
        TauConfig::new(1.0, 1800.0, TauForm::Frac, 0.5, 8, 1.0),
        Err(TauError::FracScaleFactorTooSmall)
    );
    // 未知 form 串
    assert_eq!(TauForm::parse("exp"), Ok(TauForm::Exp));
    assert_eq!(TauForm::parse("pow"), Ok(TauForm::Pow));
    assert_eq!(TauForm::parse("frac"), Ok(TauForm::Frac));
    assert_eq!(TauForm::parse("bogus"), Err(TauError::UnknownForm));
    assert_eq!(TauForm::parse("EXP"), Err(TauError::UnknownForm));
}

#[test]
fn valid_boundary_config_ok() {
    assert!(TauConfig::new(1.0, 1800.0, TauForm::Exp, 0.5, 8, 10.0).is_ok());
    // tau_decay_seconds=ε>0
    assert!(TauConfig::new(1.0, f64::MIN_POSITIVE, TauForm::Exp, 0.5, 8, 10.0).is_ok());
    // alpha=1.0（上边界）
    assert!(TauConfig::new(1.0, 1800.0, TauForm::Pow, 1.0, 8, 10.0).is_ok());
    // frac_k=1
    assert!(TauConfig::new(1.0, 1800.0, TauForm::Frac, 0.5, 1, 10.0).is_ok());
    // frac_scale_factor=1.0001
    assert!(TauConfig::new(1.0, 1800.0, TauForm::Frac, 0.5, 8, 1.0001).is_ok());
}

#[test]
fn deterministic_same_input_same_output() {
    let c = cfg(TauForm::Frac, 0.5, 8, 10.0);
    for _ in 0..10 {
        let a = tau_value(1234.5, 0.0, &c);
        let b = tau_value(1234.5, 0.0, &c);
        assert_eq!(a, b);
    }
}

#[test]
fn property_xorshift_5000() {
    let mut seed: u64 = 0x6a09_e667_f3bc_c909;
    for _ in 0..5000 {
        let dt = (xorshift64(&mut seed) as f64 / u64::MAX as f64) * 1e7; // [0,1e7]
        let alpha = 0.05 + 0.95 * (xorshift64(&mut seed) as f64 / u64::MAX as f64); // (0.05,1]
        let k = 1 + (xorshift64(&mut seed) % 8) as usize; // 1..=8
        let sf = 1.0001 + 9.9999 * (xorshift64(&mut seed) as f64 / u64::MAX as f64); // (1.0001,~11)
        let form = match xorshift64(&mut seed) % 3 {
            0 => TauForm::Exp,
            1 => TauForm::Pow,
            _ => TauForm::Frac,
        };
        let c = TauConfig::new(1.0, 1800.0, form, alpha, k, sf).expect("合法配置");
        let v = tau_value(dt, 0.0, &c);
        assert!((0.0..=1.0).contains(&v), "dt={dt} v={v}");
        // dt 单调非增：v(dt) >= v(dt+1)
        let v2 = tau_value(dt + 1.0, 0.0, &c);
        assert!(v >= v2 - EPS, "dt={dt}: {v} < {v2}");
    }
}
