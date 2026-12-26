//! SDK golden 测试（hermetic：真读 golden/sdk.json + sdk/shm/client.py 源码，断言 19 方法名+参数名列表）。

use serde_json::Value;

const SDK_GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../golden/sdk.json"
));
const SDK_SOURCE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../sdk/shm/client.py"
));

/// 从单行 def 提取方法名 + 参数名列表（含 self，去掉类型注解/默认值）。
/// 输入形如 `    def add_sensory(self, content: str, source: str = "user", namespace: str = "") -> dict:`
fn extract_def(line: &str) -> Option<(String, Vec<String>)> {
    let trimmed = line.trim_start();
    let after = trimmed.strip_prefix("def ")?;
    let (name, rest) = after.split_once('(')?;
    let name = name.trim().to_string();
    if name.starts_with('_') {
        // 跳过私有方法（__init__/_request/_get/_post/_delete）。
        return None;
    }
    if !rest.starts_with("self") {
        return None;
    }
    let close = rest.rfind(')')?;
    let inner = &rest[..close]; // "self, content: str, ..."
    let mut params = Vec::new();
    for raw in inner.split(',') {
        let mut s = raw.trim();
        if let Some(eq) = s.find('=') {
            s = &s[..eq];
        }
        if let Some(colon) = s.find(':') {
            s = &s[..colon];
        }
        params.push(s.trim().to_string());
    }
    Some((name, params))
}

fn param_name(raw: &str) -> &str {
    let mut s = raw.trim();
    if let Some(eq) = s.find('=') {
        s = &s[..eq];
    }
    if let Some(colon) = s.find(':') {
        s = &s[..colon];
    }
    s.trim()
}

#[test]
fn sdk_methods_and_params_match_golden() {
    let golden: Value = serde_json::from_str(SDK_GOLDEN).expect("golden/sdk.json 可解析");
    let arr = golden.as_array().expect("golden 是数组");

    // 从源码抽出全部公开方法（单行 def）。
    let mut extracted: Vec<(String, Vec<String>)> = Vec::new();
    for line in SDK_SOURCE.lines() {
        if let Some((name, params)) = extract_def(line) {
            extracted.push((name, params));
        }
    }

    assert_eq!(arr.len(), 19, "golden 方法数应为 19");
    assert_eq!(extracted.len(), 19, "sdk/shm/client.py 公开方法数应为 19");

    // 逐条比对：方法名 + 参数名列表（含 self）。
    for golden_item in arr.iter() {
        let method = golden_item
            .get("method")
            .and_then(Value::as_str)
            .expect("method 字段");
        let params = golden_item
            .get("parameters")
            .and_then(Value::as_array)
            .expect("parameters 字段");
        let golden_params: Vec<&str> = params.iter().map(|p| p.as_str().expect("参数名")).collect();

        let found = extracted
            .iter()
            .find(|(m, _)| m == method)
            .unwrap_or_else(|| panic!("源码缺方法 {method}"));
        assert_eq!(
            &found.1, &golden_params,
            "方法 {method} 参数名列表（含 self）不符"
        );
    }

    // 方法名无重复。
    let mut names: Vec<&str> = extracted.iter().map(|(m, _)| m.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), 19, "方法名无重复");
}

#[test]
fn sdk_source_has_no_notify_method() {
    // drift-06：SDK 不新增 /dream/notify 方法。
    assert!(!SDK_SOURCE.contains("def notify"), "SDK 不应有 notify 方法");
    assert!(
        !SDK_SOURCE.contains("/dream/notify"),
        "SDK 不应调用 /dream/notify"
    );
    assert!(
        SDK_SOURCE.contains("/memories/dream/trigger"),
        "trigger_dream 应打 /memories/dream/trigger"
    );
}

#[test]
fn param_extractor_helper() {
    // 正则/抽取器的单元级自检：`param_name` 去掉类型注解与默认值。
    assert_eq!(param_name("content: str"), "content");
    assert_eq!(param_name("source: str = \"user\""), "source");
    assert_eq!(
        param_name("attributes: Optional[List[Dict]] = None"),
        "attributes"
    );
    assert_eq!(param_name("node_ids: List[str]"), "node_ids");
}
