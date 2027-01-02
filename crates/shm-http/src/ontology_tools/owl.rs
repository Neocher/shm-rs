//! 本体导出为 OWL/Turtle（对齐 Python `OntologyOwlExporter.export_turtle`）。

use std::collections::BTreeSet;

use crate::ontology::{EdgeTypeDef, EntityTypeDef, OntologyRegistry};
use crate::version::VERSION;

const XSD: &str = "http://www.w3.org/2001/XMLSchema#";
const RDF: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";

fn xsd_range(ty: &str) -> String {
    match ty {
        "integer" => format!("{XSD}int"),
        "float" => format!("{XSD}double"),
        "boolean" => format!("{XSD}boolean"),
        "date" => format!("{XSD}date"),
        "datetime" => format!("{XSD}dateTime"),
        "string[]" => format!("{RDF}Seq"),
        "entity_ref" => format!("{XSD}anyURI"),
        _ => format!("{XSD}string"),
    }
}

fn special_comment(ty: &str) -> Option<&'static str> {
    match ty {
        "text_embedding" => Some("SHM-specific: text_embedding"),
        "entity_ref" => Some("SHM-specific: entity_ref"),
        _ => None,
    }
}

/// 合法 QName 局部名：非 `[A-Za-z0-9_]` 换 `_`，空或数字开头补前缀 `_`。
fn local_name(name: &str) -> String {
    let local: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if local.is_empty() || local.starts_with(|c: char| c.is_ascii_digit()) {
        format!("_{local}")
    } else {
        local
    }
}

/// Turtle 字符串字面量转义；`\r` 也转义（Python 版漏掉，裸 CR 会让文件非法）。
fn escape(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// 收尾：最后一行的 ` ;` 换成 ` .`。
fn close(mut lines: Vec<String>) -> String {
    if let Some(last) = lines.last_mut() {
        let trimmed = last.trim_end_matches([' ', ';']).to_string();
        *last = format!("{trimmed} .");
    }
    lines.join("\n")
}

fn class_block(t: &EntityTypeDef, valid: &BTreeSet<&str>) -> String {
    let mut lines = vec![
        format!("shm:{} a owl:Class ;", local_name(&t.name)),
        format!("    rdfs:label \"{}\" ;", escape(&t.name)),
    ];
    if !t.description.is_empty() {
        lines.push(format!("    rdfs:comment \"{}\" ;", escape(&t.description)));
    }
    if let Some(p) = t.parent.as_deref().filter(|p| valid.contains(p)) {
        lines.push(format!("    rdfs:subClassOf shm:{} ;", local_name(p)));
    }
    close(lines)
}

fn datatype_block(t: &EntityTypeDef, a: &crate::ontology::AttributeDef) -> String {
    let mut lines = vec![
        format!(
            "shm:{}_{} a owl:DatatypeProperty ;",
            local_name(&t.name),
            local_name(&a.name)
        ),
        format!("    rdfs:label \"{}\" ;", escape(&a.name)),
        format!("    rdfs:domain shm:{} ;", local_name(&t.name)),
        format!("    rdfs:range <{}> ;", xsd_range(&a.ty)),
    ];
    if !a.description.is_empty() {
        lines.push(format!("    rdfs:comment \"{}\" ;", escape(&a.description)));
    }
    if let Some(s) = special_comment(&a.ty) {
        lines.push(format!("    rdfs:comment \"{s}\" ;"));
    }
    close(lines)
}

fn object_property_block(e: &EdgeTypeDef) -> String {
    let mut lines = vec![
        format!("shm:{} a owl:ObjectProperty ;", local_name(&e.name)),
        format!("    rdfs:label \"{}\" ;", escape(&e.name)),
    ];
    if !e.description.is_empty() {
        lines.push(format!("    rdfs:comment \"{}\" ;", escape(&e.description)));
    }
    let names = |v: &[String]| {
        v.iter()
            .map(|s| format!("shm:{}", local_name(s)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    if !e.source_types.is_empty() {
        lines.push(format!("    rdfs:domain {} ;", names(&e.source_types)));
    }
    if !e.target_types.is_empty() {
        lines.push(format!("    rdfs:range {} ;", names(&e.target_types)));
    }
    close(lines)
}

fn annotation_block(e: &EdgeTypeDef, a: &crate::ontology::EdgeAttributeDef) -> String {
    let mut lines = vec![
        format!(
            "shm:{}_{} a owl:AnnotationProperty ;",
            local_name(&e.name),
            local_name(&a.name)
        ),
        format!("    rdfs:label \"{}\" ;", escape(&a.name)),
        format!("    rdfs:seeAlso shm:{} ;", local_name(&e.name)),
    ];
    if !a.description.is_empty() {
        lines.push(format!("    rdfs:comment \"{}\" ;", escape(&a.description)));
    }
    close(lines)
}

/// 导出 Turtle 文本。块顺序按类型名升序（注册表是 `BTreeMap`，Python 是注册顺序）。
pub fn export_turtle(reg: &OntologyRegistry) -> String {
    let types = reg.list_entity_types();
    let edges = reg.list_edge_types();
    let mut seen: std::collections::BTreeMap<&str, &str> = Default::default();
    let mut dupes = BTreeSet::new();
    for t in &types {
        for a in &t.attributes {
            match seen.get(a.name.as_str()) {
                Some(owner) if *owner != t.name => {
                    dupes.insert(a.name.as_str());
                }
                Some(_) => {}
                None => {
                    seen.insert(&a.name, &t.name);
                }
            }
        }
    }
    let mut out: Vec<String> = vec![
        "# SHM Ontology export (Turtle/OWL)".into(),
        format!(
            "# Version: {VERSION} | entity types: {} | edge types: {}",
            types.len(),
            edges.len()
        ),
        String::new(),
        "@prefix owl:  <http://www.w3.org/2002/07/owl#> .".into(),
        "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .".into(),
        "@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .".into(),
        format!("@prefix rdf:  <{RDF}> ."),
        "@prefix shm:  <http://shm.local/ontology#> .".into(),
        String::new(),
        "shm: a owl:Ontology ;".into(),
        format!("    owl:versionInfo \"{}\" ;", escape(VERSION)),
    ];
    if dupes.is_empty() {
        out.push("    rdfs:comment \"SHM Ontology\" .".into());
    } else {
        let list = dupes.into_iter().collect::<Vec<_>>().join(", ");
        out.push(format!(
            "    rdfs:comment \"Duplicate attribute names across types (scoped per-type IRIs emitted): {}\" .",
            escape(&list)
        ));
    }
    out.push(String::new());
    out.push("# ─── Classes ───".into());
    let valid: BTreeSet<&str> = types.iter().map(|t| t.name.as_str()).collect();
    out.extend(types.iter().map(|t| class_block(t, &valid)));
    out.push(String::new());
    out.push("# ─── DatatypeProperties (scoped: {TypeName}_{AttrName}) ───".into());
    for t in &types {
        out.extend(t.attributes.iter().map(|a| datatype_block(t, a)));
    }
    out.push(String::new());
    out.push("# ─── ObjectProperties ───".into());
    for e in &edges {
        out.push(object_property_block(e));
        out.extend(e.attributes.iter().map(|a| annotation_block(e, a)));
    }
    out.push(String::new());
    out.join("\n")
}
