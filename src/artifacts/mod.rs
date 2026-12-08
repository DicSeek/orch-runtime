use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

use crate::{
    domain::{parse_artifact_reference, relative_components},
    store::{NewArtifactRecord, Store, StoreError, TaskRecord},
};

#[derive(Debug, Error)]
pub enum ArtifactError {
    #[error("invalid artifact relative path: {0}")]
    InvalidRelativePath(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
}

#[derive(Debug, Error)]
pub enum ArtifactResolutionError {
    #[error("unauthorized upstream artifact reference: {reference}")]
    UnauthorizedReference { reference: String },
    #[error("missing upstream artifact for node {node_id} kind {kind}")]
    MissingArtifact { node_id: String, kind: String },
    #[error("upstream artifact file missing on disk: {path}")]
    FileMissing { path: PathBuf },
    #[error(
        "upstream artifact sha256 mismatch for {rel_path}: expected {expected}, actual {actual}"
    )]
    ChecksumMismatch {
        rel_path: String,
        expected: String,
        actual: String,
    },
    #[error("invalid artifact relative path: {0}")]
    InvalidPath(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ResolvedUpstreamArtifacts {
    pub paths: BTreeMap<String, PathBuf>,
    pub leased_artifact_ids: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublishedArtifact {
    pub id: String,
    pub task_id: String,
    pub attempt_id: Option<String>,
    pub kind: String,
    pub rel_path: String,
    pub full_path: PathBuf,
    pub sha256: String,
    pub byte_len: u64,
    pub candidate_oid: Option<String>,
}

pub fn validate_artifact_rel_path(rel_path: &str) -> Result<Vec<String>, ArtifactError> {
    if rel_path.is_empty() || rel_path.starts_with(['/', '\\']) || rel_path.contains(':') {
        return Err(ArtifactError::InvalidRelativePath(rel_path.to_owned()));
    }
    let parts = relative_components(rel_path, false)
        .map_err(|()| ArtifactError::InvalidRelativePath(rel_path.to_owned()))?;
    for part in &parts {
        if *part == "." || *part == ".." {
            return Err(ArtifactError::InvalidRelativePath(rel_path.to_owned()));
        }
    }
    Ok(parts.into_iter().map(str::to_owned).collect())
}

#[allow(clippy::too_many_arguments)]
pub fn publish_artifact(
    store: &mut Store,
    artifact_root: &Path,
    task_id: &str,
    attempt_id: Option<&str>,
    kind: &str,
    rel_path: &str,
    candidate_oid: Option<&str>,
    bytes: &[u8],
) -> Result<PublishedArtifact, ArtifactError> {
    let parts = validate_artifact_rel_path(rel_path)?;
    let normalized_rel_path = parts.join("/");
    let mut dest = artifact_root.to_path_buf();
    for part in &parts {
        dest.push(part);
    }

    let parent = dest
        .parent()
        .ok_or_else(|| ArtifactError::InvalidRelativePath(rel_path.to_owned()))?;
    fs::create_dir_all(parent)?;

    let tmp_path = parent.join(format!(".tmp_{}", Uuid::new_v4().simple()));
    let write_result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, &dest)?;
        Ok(())
    })();
    if let Err(err) = write_result {
        let _ = fs::remove_file(&tmp_path);
        return Err(ArtifactError::Io(err));
    }

    let sha256 = hex::encode(Sha256::digest(bytes));
    let byte_len = bytes.len() as u64;

    let id = match store.register_artifact(&NewArtifactRecord {
        task_id: task_id.to_owned(),
        attempt_id: attempt_id.map(str::to_owned),
        kind: kind.to_owned(),
        rel_path: normalized_rel_path.clone(),
        sha256: sha256.clone(),
        byte_len,
        candidate_oid: candidate_oid.map(str::to_owned),
    }) {
        Ok(id) => id,
        Err(err) => {
            let _ = fs::remove_file(&dest);
            return Err(ArtifactError::Store(err));
        }
    };

    Ok(PublishedArtifact {
        id,
        task_id: task_id.to_owned(),
        attempt_id: attempt_id.map(str::to_owned),
        kind: kind.to_owned(),
        rel_path: normalized_rel_path,
        full_path: dest,
        sha256,
        byte_len,
        candidate_oid: candidate_oid.map(str::to_owned),
    })
}

pub fn resolve_upstream_artifacts(
    store: &mut Store,
    artifact_root: &Path,
    graph_id: &str,
    node_task: &TaskRecord,
) -> Result<ResolvedUpstreamArtifacts, ArtifactResolutionError> {
    if node_task.brief.upstream_artifacts.is_empty() {
        return Ok(ResolvedUpstreamArtifacts::default());
    }

    let edges = store.list_graph_edges(graph_id)?;
    let declared_upstream_task_ids: std::collections::BTreeSet<String> = edges
        .into_iter()
        .filter(|e| e.to_task_id == node_task.id)
        .map(|e| e.from_task_id)
        .collect();

    let graph_tasks = store.list_graph_tasks(graph_id)?;
    let mut node_to_task: HashMap<String, TaskRecord> = HashMap::new();
    for t in graph_tasks {
        if declared_upstream_task_ids.contains(&t.id) {
            if let Some(nid) = &t.node_id {
                node_to_task.insert(nid.clone(), t);
            }
        }
    }

    let mut resolved = ResolvedUpstreamArtifacts::default();
    let res = (|| -> Result<(), ArtifactResolutionError> {
        for (logical_name, reference) in &node_task.brief.upstream_artifacts {
            let Some((dep_node_id, ref_kind)) = parse_artifact_reference(reference) else {
                return Err(ArtifactResolutionError::UnauthorizedReference {
                    reference: reference.clone(),
                });
            };
            let Some(dep_task) = node_to_task.get(dep_node_id) else {
                return Err(ArtifactResolutionError::UnauthorizedReference {
                    reference: reference.clone(),
                });
            };
            let db_kind = ref_kind.db_kind();
            let Some(art) = store.get_latest_task_artifact(&dep_task.id, db_kind)? else {
                return Err(ArtifactResolutionError::MissingArtifact {
                    node_id: dep_node_id.to_owned(),
                    kind: db_kind.to_owned(),
                });
            };
            let parts = validate_artifact_rel_path(&art.rel_path)
                .map_err(|_| ArtifactResolutionError::InvalidPath(art.rel_path.clone()))?;
            let mut full_path = artifact_root.to_path_buf();
            for part in parts {
                full_path.push(part);
            }
            if !full_path.exists() {
                return Err(ArtifactResolutionError::FileMissing { path: full_path });
            }
            let bytes = fs::read(&full_path)?;
            let actual_sha = hex::encode(Sha256::digest(&bytes));
            if actual_sha != art.sha256 {
                return Err(ArtifactResolutionError::ChecksumMismatch {
                    rel_path: art.rel_path,
                    expected: art.sha256,
                    actual: actual_sha,
                });
            }
            store.acquire_artifact_lease(&art.id)?;
            resolved.leased_artifact_ids.push(art.id);
            resolved.paths.insert(logical_name.clone(), full_path);
        }
        Ok(())
    })();

    if let Err(err) = res {
        for art_id in &resolved.leased_artifact_ids {
            let _ = store.release_artifact_lease(art_id);
        }
        return Err(err);
    }

    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tempfile::tempdir;

    use super::*;
    use crate::{
        config::Config,
        domain::{Access, TaskBrief, TaskDefaults},
    };

    #[test]
    fn rejects_absolute_traversal_empty_segment_and_windows_ads_paths() {
        for bad in [
            "",
            "/abs/report.txt",
            "\\abs\\report.txt",
            "C:\\temp\\report.txt",
            "../escape.txt",
            "sub/../escape.txt",
            "sub//empty.txt",
            "sub/",
            "report.txt:ads",
            "CON",
            "trailing.",
        ] {
            assert!(
                validate_artifact_rel_path(bad).is_err(),
                "expected path {bad:?} to be rejected"
            );
        }
        assert_eq!(
            validate_artifact_rel_path("tasks/t_01/report.md").unwrap(),
            vec!["tasks", "t_01", "report.md"]
        );
    }

    #[test]
    fn publish_artifact_writes_atomically_and_registers_sha256() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("orch.sqlite3");
        let artifact_root = dir.path().join("artifacts");
        let mut store = Store::open(&db_path).unwrap();

        let cfg = Config::parse(&format!(
            r#"
schema_version = 1
[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"
[workers.sol]
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"
[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"
"#,
            dir.path()
                .join("repo")
                .to_string_lossy()
                .replace('\\', "\\\\")
        ))
        .unwrap();
        store.sync_repos(&cfg).unwrap();

        let brief = TaskBrief {
            schema_version: 1,
            repo_id: Some("orch-pilot".to_owned()),
            repo_path: None,
            kind: "recon".to_owned(),
            access: Access::Read,
            objective: "publish report".to_owned(),
            context_files: vec![],
            allowed_globs: vec![],
            forbidden_paths: vec![],
            checks: vec![],
            upstream_artifacts: BTreeMap::new(),
            attempt_timeout_s: None,
            effort: None,
            task_deadline_s: None,
            interaction_policy: None,
            second_review: None,
            auto_merge: None,
            request_id: None,
        };
        let enqueued = store
            .enqueue_task_idempotent(
                "dispatch",
                "req_art",
                &brief,
                "baseoid",
                TaskDefaults::default(),
            )
            .unwrap();

        let payload = b"hello artifact world";
        let published = publish_artifact(
            &mut store,
            &artifact_root,
            &enqueued.receipt.id,
            None,
            "report",
            "t_01/report.txt",
            Some("cand1"),
            payload,
        )
        .unwrap();

        assert!(published.id.starts_with("a_"));
        assert_eq!(published.byte_len, payload.len() as u64);
        assert_eq!(fs::read(&published.full_path).unwrap(), payload);
        assert_eq!(published.sha256, hex::encode(Sha256::digest(payload)));
    }
}
