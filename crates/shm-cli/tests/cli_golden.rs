//! CLI golden 测试（hermetic：真读 golden/cli.json，逐字节断言 9 子命令 name+help）。

use serde_json::Value;
use shm_cli::SUBCMD_META;

const CLI_GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../golden/cli.json"
));

#[test]
fn golden_subcommands_exact() {
    let golden: Value = serde_json::from_str(CLI_GOLDEN).expect("golden/cli.json 可解析");
    let arr = golden.as_array().expect("golden 是数组");

    // 子命令数量恰为 9。
    assert_eq!(arr.len(), 9, "golden 子命令数应为 9");
    assert_eq!(SUBCMD_META.len(), 9, "registry 元数据应为 9");

    // 9 个 name+help 逐字节对齐（含顺序）。
    for (golden_item, meta) in arr.iter().zip(SUBCMD_META.iter()) {
        let name = golden_item
            .get("subcommand")
            .and_then(Value::as_str)
            .expect("subcommand 字段");
        let help = golden_item
            .get("help")
            .and_then(Value::as_str)
            .expect("help 字段");
        assert_eq!(name, meta.name, "子命令名逐字节对齐");
        assert_eq!(help, meta.help, "help 逐字节对齐");
    }
}

#[test]
fn registry_metadata_shape() {
    // SubcommandMeta 仅 name+help（golden 冻结范围，无参数）。
    for meta in SUBCMD_META.iter() {
        assert!(!meta.name.is_empty());
        assert!(!meta.help.is_empty());
    }
    // 名字不重复、数量稳定。
    let names: Vec<&str> = SUBCMD_META.iter().map(|m| m.name).collect();
    let mut dedup = names.clone();
    dedup.sort_unstable();
    dedup.dedup();
    assert_eq!(names.len(), dedup.len(), "子命令名无重复");
}
