//! 规则抽取 / 匹配 / 发现 / 属性抽取的对拍：期望值来自 Python 参考实现对同一批文本的输出。

use shm_http::ontology::OntologyRegistry;
use shm_http::ontology_tools::discovery::scan;
use shm_http::ontology_tools::extract::{EntityView, extract_attributes, extract_relations};
use shm_http::ontology_tools::matcher::match_report;

fn triples(text: &str) -> Vec<(String, &'static str, String, f64)> {
    extract_relations(text)
        .into_iter()
        .map(|t| (t.subject, t.relation, t.object, t.confidence))
        .collect()
}

#[test]
fn relations_match_python() {
    assert_eq!(
        triples("Apple Inc founded by Steve Jobs. Tim Cook is the CEO of Apple Inc."),
        vec![("Tim Cook".into(), "LEADS", "Apple Inc".into(), 0.85)]
    );
    assert_eq!(
        triples("张三就职于阿里巴巴公司，李四创立了字节跳动公司。"),
        vec![("李四".into(), "FOUNDED", "字节跳动公司".into(), 0.85)]
    );
    assert_eq!(
        triples("OpenAI partners with Microsoft. Google competes with OpenAI."),
        vec![
            ("Google".into(), "COMPETES_WITH", "OpenAI".into(), 0.85),
            ("OpenAI".into(), "PARTNER_WITH", "Microsoft".into(), 0.85),
        ]
    );
}

#[test]
fn attributes_match_python() {
    let view = |id: &str, name: &str, ty: &str| EntityView {
        id: id.into(),
        name: name.into(),
        entity_type: ty.into(),
    };
    let got: Vec<_> = extract_attributes(
        "张三现任首席执行官，就职于阿里巴巴公司。 Acme Corp founded in 1999, headquartered in Berlin.",
        &[view("p", "张三", "Person"), view("o", "Acme Corp", "Organization")],
    )
    .into_iter()
    .map(|a| (a.entity_id, a.attr_name, a.attr_value, a.partition))
    .collect();
    let want = [
        ("p", "title", "首席执行官", "pattern_title_cn"),
        ("p", "company", "阿里巴巴公司", "pattern_company_cn"),
        ("o", "founded", "1999", "pattern_founded_en"),
        ("o", "location", "Berlin", "pattern_location_en"),
    ];
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(want) {
        assert_eq!((g.0.as_str(), g.1, g.2.as_str(), g.3), w);
    }
}

#[test]
fn match_report_matches_python() {
    let dst = OntologyRegistry::default();
    dst.register_entity_type(shm_http::ontology::EntityTypeDef {
        name: "Persons".into(),
        description: "x".into(),
        parent: None,
        attributes: Vec::new(),
    })
    .unwrap();
    let r = match_report(&OntologyRegistry::default(), &dst, 100);
    assert_eq!(r["total_matches"], 12);
    let lexical: Vec<_> = r["matches"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["method"] != "exact")
        .collect();
    assert_eq!(lexical.len(), 1);
    assert_eq!(lexical[0]["source"], "Person");
    assert_eq!(lexical[0]["target"], "Persons");
    assert_eq!(lexical[0]["score"], 0.9231);
    let capped = match_report(&OntologyRegistry::default(), &dst, 10);
    assert_eq!(capped["structural_computed"], false);
}

#[test]
fn discovery_matches_python() {
    let contents: Vec<String> = [
        "Steve Jobs founded Apple Inc. Steve Jobs met Tim Cook.",
        "Tim Cook leads Apple Inc. GPT-4 and BERT are models. Steve Jobs.",
        "张三在阿里巴巴公司工作。阿里巴巴公司是一家公司。张三很忙。",
    ]
    .map(String::from)
    .to_vec();
    let r = scan(&contents, &OntologyRegistry::default(), 2, 50);
    let got: Vec<_> = r
        .candidates
        .iter()
        .map(|e| (e.canonical_name.as_str(), e.inferred_type, e.occurrences))
        .collect();
    assert_eq!(
        got,
        vec![
            ("Steve Jobs", "Organization", 3),
            ("Apple Inc", "Organization", 2),
            ("Tim Cook", "Organization", 2),
            ("GPT-4", "Technology", 2),
            ("BERT", "Technology", 2),
        ]
    );
    assert_eq!(r.candidates[3].aliases, vec!["GPT".to_string()]);
    let types: Vec<_> = r
        .proposed_types
        .iter()
        .map(|t| (t.name.as_str(), t.entity_count, t.parent.as_deref()))
        .collect();
    assert_eq!(
        types,
        vec![
            ("OrganizationDiscovered", 3, Some("Organization")),
            ("Technology", 2, None)
        ]
    );
}
