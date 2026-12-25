//! TASK-20261224-16 响应/错误体映射测试：17 组断言（A 闭域 3 / B 映射 5 / C 错误体 5 / D golden 对齐 4）。

use shm_engine::{
    ErrorBody, PipelineError, PipelineOutcome, WriteResponse, WriteStatus, WriteStatusError,
    error_to_body, outcome_to_response,
};

/// 真读 golden（只读引用，不修改）。
fn golden_text() -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../golden/http_contracts.json"
    );
    std::fs::read_to_string(path).expect("read golden/http_contracts.json")
}

/// 取 golden 中首个 `"<key>"` 后紧跟的 JSON 字符串数组原文（扁平数组，无嵌套）。
fn first_string_array(text: &str, key: &str) -> String {
    let marker = format!("\"{}\"", key);
    let start = text
        .find(&marker)
        .unwrap_or_else(|| panic!("golden missing key {key}"));
    let lb = text[start..].find('[').expect("array open") + start;
    let rb = text[lb..].find(']').expect("array close") + lb;
    text[lb..rb].to_string()
}

// ── A 组：status 五值闭域 ──────────────────────────────────────────

#[test]
fn a1_as_str_five_values() {
    let got = [
        WriteStatus::Created.as_str(),
        WriteStatus::Filtered.as_str(),
        WriteStatus::RpeFiltered.as_str(),
        WriteStatus::RejectedCredential.as_str(),
        WriteStatus::Error.as_str(),
    ];
    assert_eq!(
        got,
        [
            "created",
            "filtered",
            "rpe_filtered",
            "rejected_credential",
            "error"
        ]
    );
}

#[test]
fn a2_from_str_roundtrip() {
    for s in [
        WriteStatus::Created,
        WriteStatus::Filtered,
        WriteStatus::RpeFiltered,
        WriteStatus::RejectedCredential,
        WriteStatus::Error,
    ] {
        assert_eq!(WriteStatus::from_str(s.as_str()), Ok(s.clone()));
    }
}

#[test]
fn a3_from_str_rejects_invalid() {
    for bad in [
        "",
        "Created",
        "rpe-filtered",
        " ",
        "unknown",
        "ERROR",
        "created ",
    ] {
        assert!(matches!(
            WriteStatus::from_str(bad),
            Err(WriteStatusError::UnknownStatus(_))
        ));
    }
}

// ── B 组：映射（outcome → status） ────────────────────────────────

#[test]
fn b4_created_maps_to_created() {
    let r = outcome_to_response(&PipelineOutcome::Created);
    assert_eq!(r.status, WriteStatus::Created);
    assert_eq!(r.error, None);
}

#[test]
fn b5_filtered_maps_to_filtered() {
    assert_eq!(
        outcome_to_response(&PipelineOutcome::Filtered).status,
        WriteStatus::Filtered
    );
}

#[test]
fn b6_rpe_filtered_maps_to_rpe_filtered() {
    assert_eq!(
        outcome_to_response(&PipelineOutcome::RpeFiltered).status,
        WriteStatus::RpeFiltered
    );
}

#[test]
fn b7_rejected_credential_maps_to_rejected_credential() {
    let r = outcome_to_response(&PipelineOutcome::RejectedCredential);
    assert_eq!(r.status, WriteStatus::RejectedCredential);
    assert_eq!(
        r.error.as_deref(),
        Some("Content rejected: credential-like pattern detected")
    );
}

#[test]
fn b8_error_maps_to_error() {
    let r = outcome_to_response(&PipelineOutcome::Error("boom".into()));
    assert_eq!(r.status, WriteStatus::Error);
    assert_eq!(r.error.as_deref(), Some("boom"));
}

// ── C 组：错误体（403/422/503） ───────────────────────────────────

#[test]
fn c9_blocked_defense_timeout_is_403_exact() {
    let body = error_to_body(&PipelineError::BlockedByDefense {
        reason: "defense_timeout".into(),
    });
    assert_eq!(body.status_code(), 403);
    assert_eq!(
        body.to_json(),
        "{\"error\":\"blocked_by_defense\",\"reason\":\"defense_timeout\"}"
    );
}

#[test]
fn c10_blocked_defense_reason_passthrough() {
    let body = error_to_body(&PipelineError::BlockedByDefense {
        reason: "policy_violation".into(),
    });
    assert_eq!(body.status_code(), 403);
    assert_eq!(
        body.to_json(),
        "{\"error\":\"blocked_by_defense\",\"reason\":\"policy_violation\"}"
    );
}

#[test]
fn c11_write_queue_busy_is_503() {
    let body = error_to_body(&PipelineError::WriteQueueBusy);
    assert_eq!(body.status_code(), 503);
    assert_eq!(body.to_json(), "{\"detail\":\"write queue busy\"}");
}

#[test]
fn c12_store_error_is_503_detail() {
    let body = error_to_body(&PipelineError::Store("x".into()));
    assert_eq!(body.status_code(), 503);
    assert!(matches!(&body, ErrorBody::Detail { value, status: 503 } if value == "x"));
    assert_eq!(body.to_json(), "{\"detail\":\"x\"}");
}

#[test]
fn c13_422_shape_detail_status_422() {
    // 触发留 HTTP 接入层，此处只验形状 + 状态码。
    let body = ErrorBody::Detail {
        value: "[\"content is required\"]".into(),
        status: 422,
    };
    assert_eq!(body.status_code(), 422);
    assert_eq!(
        body.to_json(),
        "{\"detail\":\"[\\\"content is required\\\"]\"}"
    );
}

// ── D 组：golden 对齐（真读 golden/http_contracts.json） ────────────

#[test]
fn d14_write_response_keys_subset_of_golden_response_fields() {
    let t = golden_text();
    let response_fields = first_string_array(&t, "response_fields");
    let r = WriteResponse {
        episode_id: "e".into(),
        content: "c".into(),
        tau_initial: 0.0,
        tau_decay_seconds: 0.0,
        created_at: 0.0,
        source: "s".into(),
        status: WriteStatus::Created,
        error: None,
    };
    let json = r.to_json();
    for key in [
        "episode_id",
        "content",
        "tau_initial",
        "tau_decay_seconds",
        "created_at",
        "source",
        "status",
        "error",
    ] {
        assert!(
            response_fields.contains(&format!("\"{}\"", key)),
            "golden response_fields 缺字段 {key}（实际 {json}）"
        );
    }
}

#[test]
fn d15_error_body_top_level_key_in_golden_error_bodies() {
    let t = golden_text();
    let error_bodies = first_string_array(&t, "error_bodies");
    // golden 记录两形状（原文为转义 JSON 串）。
    assert!(
        error_bodies.contains("{\\\"error\\\"}"),
        "golden 缺 {{error}} 形状"
    );
    assert!(
        error_bodies.contains("{\\\"detail\\\"}"),
        "golden 缺 {{detail}} 形状"
    );
    // 我方两形状顶层键分别命中 golden 两形状。
    let e = error_to_body(&PipelineError::BlockedByDefense { reason: "x".into() });
    assert!(
        e.to_json().starts_with("{\"error\""),
        "Error 形状顶层键应为 error"
    );
    let d = error_to_body(&PipelineError::WriteQueueBusy);
    assert!(
        d.to_json().starts_with("{\"detail\""),
        "Detail 形状顶层键应为 detail"
    );
}

#[test]
fn d16_status_codes_in_golden_status_codes() {
    let t = golden_text();
    let status_codes = first_string_array(&t, "status_codes");
    for code in [403, 422, 503] {
        assert!(
            status_codes.contains(&code.to_string()),
            "golden status_codes 缺 {code}"
        );
    }
}

#[test]
fn d17_determinism_and_escape() {
    let body = error_to_body(&PipelineError::BlockedByDefense {
        reason: "a\"b\\c\n".into(),
    });
    let j1 = body.to_json();
    let j2 = body.to_json();
    assert_eq!(j1, j2, "同一 body 两次序列化字节须一致");
    assert_eq!(
        j1,
        "{\"error\":\"blocked_by_defense\",\"reason\":\"a\\\"b\\\\c\\n\"}"
    );
    // C0 控制字符转义。
    let d = ErrorBody::Detail {
        value: "\u{0001}".into(),
        status: 503,
    };
    assert_eq!(d.to_json(), "{\"detail\":\"\\u0001\"}");
}
