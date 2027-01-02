//! 写后端的管理类写操作：手动超边、OCC 消解、冲突标记、补齐向量。
//!
//! 全部在写门内改库；需要改记忆的先写审计。

use std::sync::atomic::Ordering;

use serde_json::{Map, Value, json};
use shm_governance::audit::{AuditOperation, BlockStats, OpType};
use shm_store::{NodeLabel, PropValue, Props, StoreError};
use shm_store_overgraph::DensePatch;

use super::OverGraphWriterBackend;
use crate::backfill::VectorBackfill;
use crate::conflicts::{self, ConflictWrite};
use crate::hyperedge_create::{HyperedgeOutcome, HyperedgeSpec};
use crate::index_rebuild::IndexRebuild;
use crate::reconcile::{
    ConflictRecord, ReconcileLog, ReconcileOutcome, ReconcileRequest, ReconcileResult,
    resolve_conflict,
};
use crate::sidecar::audit::AuditBackend;
use crate::sidecar::dream_source::prop_truthy;
use crate::{ArchiveOutcome, HyperedgeView, supersede};

const WRITABLE: [&str; 3] = ["content", "source", "visibility"];

fn props_json(props: &Props) -> Map<String, Value> {
    props
        .iter()
        .map(|(k, v)| {
            let v = match v {
                PropValue::Str(s) => json!(s),
                PropValue::Int(i) => json!(i),
                PropValue::Float(f) => json!(f),
                PropValue::Bool(b) => json!(b),
                PropValue::Null => Value::Null,
            };
            (k.clone(), v)
        })
        .collect()
}

fn unavailable(e: impl std::fmt::Display) -> ReconcileOutcome {
    ReconcileOutcome::Unavailable {
        message: e.to_string(),
    }
}

fn now_secs() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

impl OverGraphWriterBackend {
    /// 先写审计，再只加 `archived` 标记；原文和向量不动，可用 `restore` 恢复。
    pub(super) fn archive_memory(
        &self,
        id: &str,
        audit: Option<&dyn AuditBackend>,
    ) -> ArchiveOutcome {
        let result = {
            let _guard = self.lock_write();
            self.archive_locked(id, audit)
        };
        match result {
            Ok(ArchiveOutcome::Archived) => {
                self.notify_write();
                ArchiveOutcome::Archived
            }
            Ok(other) => other,
            Err(message) => ArchiveOutcome::Unavailable { message },
        }
    }

    fn archive_locked(
        &self,
        id: &str,
        audit: Option<&dyn AuditBackend>,
    ) -> Result<ArchiveOutcome, String> {
        let Some(props) = self.read_episode_props(id).map_err(|e| e.to_string())? else {
            return Ok(ArchiveOutcome::NotFound);
        };
        if prop_truthy(&props, "archived") {
            return Ok(ArchiveOutcome::AlreadyArchived);
        }
        if Self::is_protected_or_quarantined(&props) {
            return Ok(ArchiveOutcome::Refused {
                reason: "memory is protected or quarantined".to_string(),
            });
        }
        let audit = audit.ok_or("audit backend not configured, nothing was changed")?;
        let size = self
            .store
            .count_nodes(Some(NodeLabel::EpisodeNode))
            .map_err(|e| e.to_string())? as u64;
        let op = AuditOperation {
            op_type: OpType::Update,
            node_id: id.to_string(),
            old_value: Some(Self::props_snapshot(&props)),
            new_value: Some("archived".to_string()),
            reason: "manual archive".to_string(),
        };
        let stats = BlockStats {
            created: 0,
            updated: 1,
            deleted: 0,
            before_size: size,
            after_size: size,
        };
        audit
            .append(&[op], &stats)
            .map_err(|e| format!("audit write failed: {e}"))?;
        self.patch_episode(id, &[("archived", PropValue::Bool(true))])
            .map_err(|e| e.to_string())?;
        Ok(ArchiveOutcome::Archived)
    }

    pub(super) fn create_hyperedge_from(&self, spec: &HyperedgeSpec, now: f64) -> HyperedgeOutcome {
        let result = {
            let _guard = self.lock_write();
            self.create_hyperedge_locked(spec, now)
        };
        match result {
            Ok(Err(missing)) => HyperedgeOutcome::MemberNotFound(missing),
            Ok(Ok(view)) => {
                self.notify_write();
                HyperedgeOutcome::Created(view)
            }
            Err(e) => HyperedgeOutcome::Unavailable(e.to_string()),
        }
    }

    fn create_hyperedge_locked(
        &self,
        spec: &HyperedgeSpec,
        now: f64,
    ) -> Result<Result<HyperedgeView, String>, StoreError> {
        let found = self
            .store
            .get_nodes_batch(NodeLabel::EpisodeNode, &spec.member_ids)?;
        if let Some(i) = found.iter().position(Option::is_none) {
            return Ok(Err(spec.member_ids[i].clone()));
        }
        let id = self.persist_hyperedge(
            &spec.hyperedge_type,
            &spec.member_ids,
            now,
            &spec.metadata.to_string(),
        )?;
        Ok(Ok(HyperedgeView {
            id,
            hyperedge_type: spec.hyperedge_type.clone(),
            member_ids: spec.member_ids.clone(),
            created_at: now,
            gate_value: 1.0,
            metadata: spec.metadata.clone(),
        }))
    }

    pub(super) fn resolve_conflict_node(&self, id: &str) -> ConflictWrite {
        let _guard = self.lock_write();
        conflicts::resolve_one(&self.store, id)
    }

    pub(super) fn resolve_all_conflict_nodes(&self) -> ConflictWrite {
        let _guard = self.lock_write();
        conflicts::resolve_all(&self.store)
    }

    pub(super) fn reconcile_log_read(&self, limit: usize) -> ReconcileLog {
        ReconcileLog {
            records: self.conflict_log.query(limit),
            stats: self.conflict_log.stats(),
        }
    }

    /// 版本一致（或 `force`）才写；版本冲突时只算出消解结果返回，不写库。
    pub(super) fn reconcile_memory(
        &self,
        req: &ReconcileRequest,
        audit: Option<&dyn AuditBackend>,
    ) -> ReconcileOutcome {
        let peek = match self.read_episode_props(&req.node_id) {
            Ok(Some(p)) => p,
            Ok(None) => {
                return ReconcileOutcome::NotFound {
                    id: req.node_id.clone(),
                };
            }
            Err(e) => return unavailable(e),
        };
        let likely_write = req.force || conflicts::version_of(&peek) == req.expected_version;
        let incoming_content = req
            .data
            .get("content")
            .and_then(Value::as_str)
            .map(str::to_string);
        // embed 在写门外算；只有内容真会落库时才算。
        let incoming_dense = incoming_content
            .as_deref()
            .filter(|_| likely_write)
            .and_then(|c| self.embed_content(c));

        let outcome = {
            let _guard = self.lock_write();
            self.reconcile_locked(req, audit, incoming_content.as_deref(), incoming_dense)
        };
        if let ReconcileOutcome::Done(r) = &outcome
            && !r.written.is_empty()
        {
            self.notify_write();
        }
        outcome
    }

    fn reconcile_locked(
        &self,
        req: &ReconcileRequest,
        audit: Option<&dyn AuditBackend>,
        incoming_content: Option<&str>,
        incoming_dense: Option<Vec<f32>>,
    ) -> ReconcileOutcome {
        let props = match self.read_episode_props(&req.node_id) {
            Ok(Some(p)) => p,
            Ok(None) => {
                return ReconcileOutcome::NotFound {
                    id: req.node_id.clone(),
                };
            }
            Err(e) => return unavailable(e),
        };
        let current_version = conflicts::version_of(&props);
        let conflict = current_version != req.expected_version;
        let result = |data, resolved, written| ReconcileResult {
            conflict,
            resolved,
            strategy: req.strategy,
            data,
            expected_version: req.expected_version,
            current_version,
            written,
        };
        let log = |resolved: bool, detail: String| {
            self.conflict_log.record(ConflictRecord {
                node_id: req.node_id.clone(),
                expected_version: req.expected_version,
                current_version,
                strategy: req.strategy,
                resolved,
                timestamp: now_secs(),
                detail,
            });
        };

        if conflict && !req.force {
            let mut current = props_json(&props);
            current.insert("id".into(), json!(req.node_id));
            let (mut data, detail) = resolve_conflict(req.strategy, &current, &req.data);
            data.insert("id".into(), json!(req.node_id));
            log(true, detail);
            return ReconcileOutcome::Done(result(data, true, Vec::new()));
        }

        let mut data = req.data.clone();
        data.insert("id".into(), json!(req.node_id));
        let detail = if conflict {
            "force_write"
        } else {
            "no_conflict"
        };

        let mut changes = Props::new();
        for key in WRITABLE {
            if let Some(Value::String(s)) = req.data.get(key) {
                changes.insert(key.to_string(), PropValue::Str(s.clone()));
            }
        }
        if changes.is_empty() {
            log(true, detail.to_string());
            return ReconcileOutcome::Done(result(data, true, Vec::new()));
        }
        if Self::is_protected_or_quarantined(&props) {
            return ReconcileOutcome::Refused {
                reason: "memory is protected or quarantined".to_string(),
            };
        }
        if let Some(by) = supersede::superseded_by(&props) {
            return ReconcileOutcome::Refused {
                reason: format!("memory is already superseded by {by}"),
            };
        }
        if prop_truthy(&props, "archived") {
            return ReconcileOutcome::Refused {
                reason: "memory is archived".to_string(),
            };
        }
        if !req.force {
            changes.insert(
                "version".to_string(),
                PropValue::Int(req.expected_version + 1),
            );
        }

        let content_changed = match changes.get("content") {
            Some(PropValue::Str(new)) => Self::episode_content(&props) != *new,
            _ => false,
        };
        let dense = match (content_changed, incoming_dense.as_deref()) {
            (false, _) => DensePatch::Keep,
            (true, Some(v)) if incoming_content.is_some() => DensePatch::Set(v),
            (true, _) => DensePatch::Clear,
        };

        let Some(audit) = audit else {
            return unavailable("audit backend not configured, nothing was changed");
        };
        let size = match self.store.count_nodes(Some(NodeLabel::EpisodeNode)) {
            Ok(n) => n as u64,
            Err(e) => return unavailable(e),
        };
        let op = AuditOperation {
            op_type: OpType::Update,
            node_id: req.node_id.clone(),
            old_value: Some(Self::props_snapshot(&props)),
            new_value: Some(Self::props_snapshot(&changes)),
            reason: format!("reconcile: {}", req.strategy.as_str()),
        };
        let stats = BlockStats {
            created: 0,
            updated: 1,
            deleted: 0,
            before_size: size,
            after_size: size,
        };
        if let Err(e) = audit.append(&[op], &stats) {
            return unavailable(format!("audit write failed: {e}"));
        }

        match self.store.patch_node_props_dense(
            NodeLabel::EpisodeNode,
            &req.node_id,
            &changes,
            dense,
        ) {
            Ok(true) => {}
            Ok(false) => {
                return ReconcileOutcome::NotFound {
                    id: req.node_id.clone(),
                };
            }
            Err(e) => {
                log(false, format!("write_failed: {e}"));
                return unavailable(e);
            }
        }
        if content_changed && let Some(PropValue::Str(new)) = changes.get("content") {
            self.bm25_add(&req.node_id, new);
            if matches!(dense, DensePatch::Clear)
                && let Some(flag) = &self.vector_pending
            {
                flag.store(true, Ordering::SeqCst);
            }
        }
        let written = WRITABLE
            .iter()
            .filter(|k| changes.contains_key(**k))
            .map(|k| k.to_string())
            .collect();
        log(true, detail.to_string());
        ReconcileOutcome::Done(result(data, true, written))
    }

    /// 给没有向量的记忆补上向量，不碰已有向量。同一时刻只跑一次。
    pub(super) fn rebuild_index_now(&self) -> IndexRebuild {
        let Some(embed) = &self.embed else {
            return IndexRebuild::NoEncoder;
        };
        if self
            .rebuilding
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return IndexRebuild::Busy;
        }
        let job = VectorBackfill {
            store: (*self.store).clone(),
            embed: std::sync::Arc::clone(embed),
            write_gate: self.write_gate.clone(),
            pending: self
                .vector_pending
                .clone()
                .unwrap_or_else(|| std::sync::Arc::new(true.into())),
            on_write: self.on_write.clone(),
        };
        let report = job.run_now(&std::sync::atomic::AtomicBool::new(false));
        self.rebuilding.store(false, Ordering::SeqCst);
        match report {
            Err(e) => IndexRebuild::Unavailable {
                message: e.to_string(),
            },
            Ok(r) => match self.store.count_nodes(Some(NodeLabel::EpisodeNode)) {
                Ok(total_nodes) => IndexRebuild::Done {
                    indexed: r.filled,
                    missing: r.missing,
                    remaining: r.remaining,
                    total_nodes,
                },
                Err(e) => IndexRebuild::Unavailable {
                    message: e.to_string(),
                },
            },
        }
    }
}
