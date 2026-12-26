//! 9 子命令元数据（name/help 逐字节对齐 `golden/cli.json`）。
//!
//! golden 只冻结「子命令名 + help」，不含参数定义。参数定义（§2 表）作为附加元数据
//! 随 `ArgSpec` 记录，供文档/校验使用；`dispatch` 的请求形状以 §2 表为准。

/// 单个子命令的元数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubcommandMeta {
    /// 子命令名（golden 逐字节）。
    pub name: &'static str,
    /// help 文案（golden 逐字节）。
    pub help: &'static str,
}

/// 单个参数定义（仅元数据，不参与 golden 冻结）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArgSpec {
    /// 参数名（含 `--` 前缀，如 `--source`；位置参数用裸名如 `content`）。
    pub name: &'static str,
    /// 参数说明。
    pub help: &'static str,
}

/// 9 个子命令的 name+help，顺序与 `golden/cli.json` 一致。
pub const SUBCMD_META: [SubcommandMeta; 9] = [
    SubcommandMeta {
        name: "write",
        help: "写入感觉缓冲区 (Layer1)",
    },
    SubcommandMeta {
        name: "episode",
        help: "创建情节节点 (Layer2)",
    },
    SubcommandMeta {
        name: "retrieve",
        help: "三级融合检索",
    },
    SubcommandMeta {
        name: "search",
        help: "纯向量检索",
    },
    SubcommandMeta {
        name: "health",
        help: "深度健康检查",
    },
    SubcommandMeta {
        name: "dream",
        help: "触发梦境",
    },
    SubcommandMeta {
        name: "communities",
        help: "列出社区",
    },
    SubcommandMeta {
        name: "hyperedges",
        help: "列出超边",
    },
    SubcommandMeta {
        name: "cypher",
        help: "执行只读 Cypher 查询",
    },
];

/// 全部 9 个子命令名（顺序稳定）。
pub fn subcommand_names() -> Vec<&'static str> {
    SUBCMD_META.iter().map(|m| m.name).collect()
}

/// 按名取 help 文案。
pub fn subcommand_help(name: &str) -> Option<&'static str> {
    SUBCMD_META.iter().find(|m| m.name == name).map(|m| m.help)
}
