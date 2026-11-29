use std::fs;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use fleet_core::{
    CoreError, DiskSnapshotRef, ImageSummary, SandboxConfig, SandboxSource, StorageDriver,
    WorkspaceDiff, WorkspaceMountMode,
};
use fleet_proto::{SandboxId, SnapshotId};
use sha2::{Digest, Sha256};

use crate::cow::clone_tree;
use crate::oci::{ImageReference, OciClient};
use crate::store::{ContentStore, sha256_file_streaming};
use crate::workspace::{diff_trees, export_changes};

/// Local host `StorageDriver` implementing OCI pull/cache, APFS/Linux CoW workspace forks,
/// diff/export, and atomic disk snapshots.
#[derive(Debug, Clone)]
pub struct LocalStorageDriver {
    store: ContentStore,
    oci: OciClient,
}

impl LocalStorageDriver {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, CoreError> {
        let store = ContentStore::open(root)?;
        let oci = OciClient::new()?;
        Ok(Self { store, oci })
    }

    #[must_use]
    pub fn store(&self) -> &ContentStore {
        &self.store
    }
}

#[async_trait]
impl StorageDriver for LocalStorageDriver {
    async fn pull_image(&self, reference: &str) -> Result<ImageSummary, CoreError> {
        self.oci.pull(&self.store, reference).await
    }

    async fn prepare_rootfs(&self, config: &SandboxConfig) -> Result<String, CoreError> {
        let store = self.store.clone();
        let sandbox_id = config.id.clone();
        let source = config.source.clone();

        tokio::task::spawn_blocking(move || -> Result<String, CoreError> {
            let rootfs_dir = store.sandbox_rootfs_dir(&sandbox_id);
            if rootfs_dir.exists() {
                fs::remove_dir_all(&rootfs_dir).map_err(|err| {
                    CoreError::Storage(format!(
                        "failed clearing existing rootfs '{}': {err}",
                        rootfs_dir.display()
                    ))
                })?;
            }

            match source {
                SandboxSource::Image { reference } => {
                    let canonical = ImageReference::parse(&reference)?.canonical_string();
                    if let Some(manifest) = store.load_image_manifest(&canonical)? {
                        // Assemble multi-layer rootfs cleanly (honoring cross-layer whiteouts)
                        // and CoW-clone it for this sandbox.
                        let assembled = store.ensure_rootfs_assembled(&manifest)?;
                        clone_tree(&assembled, &rootfs_dir)?;
                    } else {
                        // Image not pre-pulled locally yet: create an isolated empty rootfs stub
                        // so Phase 1/2 mock & workspace workflows work offline without forcing network pulls.
                        fs::create_dir_all(&rootfs_dir).map_err(|err| {
                            CoreError::Storage(format!(
                                "failed creating rootfs '{}': {err}",
                                rootfs_dir.display()
                            ))
                        })?;
                    }
                }
                SandboxSource::Snapshot { snapshot_id } => {
                    let snap_rootfs = store.snapshot_dir(&snapshot_id).join("rootfs");
                    if !snap_rootfs.is_dir() {
                        return Err(CoreError::SnapshotNotFound(snapshot_id));
                    }
                    clone_tree(&snap_rootfs, &rootfs_dir)?;
                }
            }

            Ok(rootfs_dir.to_string_lossy().into_owned())
        })
        .await
        .map_err(|err| CoreError::Storage(format!("prepare_rootfs task failed: {err}")))?
    }

    async fn fork_workspace(&self, config: &SandboxConfig) -> Result<Option<String>, CoreError> {
        let Some(base_workspace) = config.workspace_path.clone() else {
            return Ok(None);
        };
        let mode = config.workspace_mount;
        let store = self.store.clone();
        let sandbox_id = config.id.clone();

        tokio::task::spawn_blocking(move || -> Result<Option<String>, CoreError> {
            let base_path = PathBuf::from(&base_workspace);
            if !base_path.is_dir() {
                return Err(CoreError::Storage(format!(
                    "workspace path '{}' is not an existing directory",
                    base_path.display()
                )));
            }

            match mode {
                WorkspaceMountMode::CowFork => {
                    let fork_dir = store.sandbox_workspace_dir(&sandbox_id);
                    if fork_dir.exists() {
                        fs::remove_dir_all(&fork_dir).map_err(|err| {
                            CoreError::Storage(format!(
                                "failed clearing existing workspace fork '{}': {err}",
                                fork_dir.display()
                            ))
                        })?;
                    }
                    clone_tree(&base_path, &fork_dir)?;
                    Ok(Some(fork_dir.to_string_lossy().into_owned()))
                }
                WorkspaceMountMode::ReadOnly | WorkspaceMountMode::ExplicitReadWrite => {
                    // Non-CoW mounts do not create a per-sandbox workspace fork.
                    Ok(None)
                }
            }
        })
        .await
        .map_err(|err| CoreError::Storage(format!("fork_workspace task failed: {err}")))?
    }

    async fn diff_workspace(
        &self,
        sandbox_id: &SandboxId,
        base_workspace: &str,
    ) -> Result<WorkspaceDiff, CoreError> {
        let fork_dir = self.store.sandbox_workspace_dir(sandbox_id);
        let base_dir = PathBuf::from(base_workspace);
        tokio::task::spawn_blocking(move || diff_trees(&base_dir, &fork_dir))
            .await
            .map_err(|err| CoreError::Storage(format!("diff_workspace task failed: {err}")))?
    }

    async fn export_workspace(
        &self,
        sandbox_id: &SandboxId,
        base_workspace: &str,
        dest_dir: &str,
    ) -> Result<WorkspaceDiff, CoreError> {
        let fork_dir = self.store.sandbox_workspace_dir(sandbox_id);
        let base_dir = PathBuf::from(base_workspace);
        let dest = PathBuf::from(dest_dir);
        tokio::task::spawn_blocking(move || export_changes(&base_dir, &fork_dir, &dest))
            .await
            .map_err(|err| CoreError::Storage(format!("export_workspace task failed: {err}")))?
    }

    async fn snapshot_disk(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: &SnapshotId,
    ) -> Result<DiskSnapshotRef, CoreError> {
        let store = self.store.clone();
        let sandbox_id = sandbox_id.clone();
        let snapshot_id = snapshot_id.clone();

        tokio::task::spawn_blocking(move || -> Result<DiskSnapshotRef, CoreError> {
            let src_rootfs = store.sandbox_rootfs_dir(&sandbox_id);
            if !src_rootfs.is_dir() {
                return Err(CoreError::Storage(format!(
                    "sandbox '{}' has no rootfs directory to snapshot",
                    sandbox_id
                )));
            }
            let snap_dir = store.snapshot_dir(&snapshot_id);
            if snap_dir.exists() {
                return Err(CoreError::Storage(format!(
                    "snapshot '{}' already exists on disk",
                    snapshot_id
                )));
            }

            // Stage under `tmp/` and commit atomically via `rename`.
            let staging = store
                .root()
                .join("tmp")
                .join(format!("snap-{}", uuid::Uuid::new_v4()));
            if let Err(err) = (|| -> Result<(), CoreError> {
                clone_tree(&src_rootfs, &staging.join("rootfs"))?;
                let src_ws = store.sandbox_workspace_dir(&sandbox_id);
                if src_ws.is_dir() {
                    clone_tree(&src_ws, &staging.join("workspace"))?;
                }
                Ok(())
            })() {
                let _ = fs::remove_dir_all(&staging);
                return Err(err);
            }

            let (digest, size_bytes) = match compute_tree_digest_and_size(&staging) {
                Ok(res) => res,
                Err(err) => {
                    let _ = fs::remove_dir_all(&staging);
                    return Err(err);
                }
            };

            if let Err(err) = fs::rename(&staging, &snap_dir) {
                let _ = fs::remove_dir_all(&staging);
                return Err(CoreError::Storage(format!(
                    "failed committing snapshot '{}': {err}",
                    snap_dir.display()
                )));
            }

            Ok(DiskSnapshotRef { digest, size_bytes })
        })
        .await
        .map_err(|err| CoreError::Storage(format!("snapshot_disk task failed: {err}")))?
    }

    async fn cleanup_sandbox(&self, sandbox_id: &SandboxId) -> Result<(), CoreError> {
        let dir = self.store.sandbox_dir(sandbox_id);
        tokio::task::spawn_blocking(move || match fs::remove_dir_all(&dir) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(CoreError::Storage(format!(
                "failed cleaning up sandbox storage '{}': {err}",
                dir.display()
            ))),
        })
        .await
        .map_err(|err| CoreError::Storage(format!("cleanup_sandbox task failed: {err}")))?
    }
}

fn compute_tree_digest_and_size(root: &Path) -> Result<(String, u64), CoreError> {
    let mut entries = Vec::new();
    collect_entries(root, root, &mut entries)?;
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut hasher = Sha256::new();
    let mut total_size: u64 = 0;

    for (rel, path) in entries {
        let meta = fs::symlink_metadata(&path).map_err(|err| {
            CoreError::Storage(format!("failed inspecting '{}': {err}", path.display()))
        })?;
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        if meta.file_type().is_file() {
            total_size = total_size.saturating_add(meta.len());
            let file_hash = sha256_file_streaming(&path)?;
            hasher.update(b"F:");
            hasher.update(file_hash.as_bytes());
        } else if meta.file_type().is_symlink() {
            let target = fs::read_link(&path).map_err(|err| {
                CoreError::Storage(format!(
                    "failed reading symlink '{}': {err}",
                    path.display()
                ))
            })?;
            hasher.update(b"L:");
            hasher.update(target.to_string_lossy().as_bytes());
        }
        hasher.update(b"\n");
    }

    let final_bytes = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in final_bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok((format!("sha256:{hex}"), total_size))
}

fn collect_entries(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> Result<(), CoreError> {
    let entries = fs::read_dir(dir)
        .map_err(|err| CoreError::Storage(format!("failed reading '{}': {err}", dir.display())))?;
    for entry_res in entries {
        let entry = entry_res
            .map_err(|err| CoreError::Storage(format!("failed reading dir entry: {err}")))?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path).map_err(|err| {
            CoreError::Storage(format!("failed inspecting '{}': {err}", path.display()))
        })?;
        if meta.file_type().is_dir() {
            collect_entries(root, &path, out)?;
        } else {
            let rel = path
                .strip_prefix(root)
                .map_err(|err| CoreError::Storage(format!("strip_prefix failed: {err}")))?;
            out.push((rel.to_string_lossy().replace('\\', "/"), path));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use fleet_proto::{OwnerId, WorkspaceId};

    use super::*;
    use crate::store::CachedImageManifest;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn tar_gz(configure: impl FnOnce(&mut tar::Builder<GzEncoder<Vec<u8>>>)) -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        configure(&mut builder);
        let encoder = builder.into_inner().unwrap_or_else(|_| unreachable!());
        encoder.finish().unwrap_or_else(|_| unreachable!())
    }

    #[tokio::test]
    async fn multi_layer_whiteout_is_preserved_in_prepared_rootfs()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-drv-wh-{}", uuid::Uuid::new_v4())));
        let driver = LocalStorageDriver::open(&tmp.0)?;
        let store = driver.store();

        let l1 = tar_gz(|b| {
            let data = b"old";
            let mut h1 = tar::Header::new_gnu();
            h1.set_size(data.len() as u64);
            h1.set_mode(0o644);
            h1.set_cksum();
            let _ = b.append_data(&mut h1, "etc/deleted.conf", &data[..]);

            let mut h2 = tar::Header::new_gnu();
            h2.set_size(data.len() as u64);
            h2.set_mode(0o644);
            h2.set_cksum();
            let _ = b.append_data(&mut h2, "etc/kept.conf", &data[..]);
        });
        let l2 = tar_gz(|b| {
            let mut wh = tar::Header::new_gnu();
            wh.set_size(0);
            wh.set_cksum();
            let _ = b.append_data(&mut wh, "etc/.wh.deleted.conf", std::io::empty());
        });

        let d1 = store.put_blob_verified(None, &l1)?;
        let d2 = store.put_blob_verified(None, &l2)?;
        let canonical = ImageReference::parse("alpine:3.20")?.canonical_string();
        store.save_image_manifest(&CachedImageManifest {
            reference: canonical,
            digest: format!("sha256:{}", "a".repeat(64)),
            layer_digests: vec![d1, d2],
            total_bytes: (l1.len() + l2.len()) as u64,
        })?;

        let cfg = SandboxConfig::new(
            SandboxId::new("sbx_wh")?,
            WorkspaceId::new("ws_1")?,
            OwnerId::new("alice")?,
            SandboxSource::Image {
                reference: "alpine:3.20".into(),
            },
        );
        let rootfs = PathBuf::from(driver.prepare_rootfs(&cfg).await?);
        assert!(!rootfs.join("etc/deleted.conf").exists());
        assert!(rootfs.join("etc/kept.conf").exists());
        Ok(())
    }
}
