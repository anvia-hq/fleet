use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use fleet_core::{
    CoreError, DiskSnapshotRef, ImageSummary, SandboxConfig, SandboxSource, SnapshotDiskOutcome,
    StorageDriver, WorkspaceDiff, WorkspaceMountMode,
};
use fleet_proto::{
    FsEntry, FsEntryKind, MAX_FS_LIST_ENTRIES, MAX_FS_PAYLOAD_BYTES, SandboxId, SnapshotId,
};
use sha2::{Digest, Sha256};

use crate::cow::clone_tree;
use crate::oci::{ImageReference, OciClient};
use crate::safe_path::ensure_ancestors_within_root;
use crate::store::ContentStore;
use crate::workspace::{diff_trees, export_changes};

/// Local host `StorageDriver` implementing OCI pull/cache, APFS/Linux CoW workspace forks,
/// workspace file sync, diff/export, and fast atomic disk snapshots.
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
                        let assembled = store.ensure_rootfs_assembled(&manifest)?;
                        clone_tree(&assembled, &rootfs_dir)?;
                    } else {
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
        let mode = config.workspace_mount;
        let store = self.store.clone();
        let sandbox_id = config.id.clone();
        let base_workspace = config.workspace_path.clone();
        let source = config.source.clone();

        tokio::task::spawn_blocking(move || -> Result<Option<String>, CoreError> {
            if let SandboxSource::Snapshot { snapshot_id } = &source {
                let snap_ws = store.snapshot_dir(snapshot_id).join("workspace");
                if snap_ws.is_dir() {
                    let fork_dir = store.sandbox_workspace_dir(&sandbox_id);
                    if fork_dir.exists() {
                        fs::remove_dir_all(&fork_dir).map_err(|err| {
                            CoreError::Storage(format!(
                                "failed clearing existing workspace fork '{}': {err}",
                                fork_dir.display()
                            ))
                        })?;
                    }
                    clone_tree(&snap_ws, &fork_dir)?;
                    return Ok(Some(fork_dir.to_string_lossy().into_owned()));
                }
            }

            let Some(base_workspace) = base_workspace else {
                return Ok(None);
            };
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
                WorkspaceMountMode::ReadOnly | WorkspaceMountMode::ExplicitReadWrite => Ok(None),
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
    ) -> Result<SnapshotDiskOutcome, CoreError> {
        let store = self.store.clone();
        let sandbox_id = sandbox_id.clone();
        let snapshot_id = snapshot_id.clone();

        tokio::task::spawn_blocking(move || -> Result<SnapshotDiskOutcome, CoreError> {
            let src_rootfs = store.sandbox_rootfs_dir(&sandbox_id);
            if !src_rootfs.is_dir() {
                return Err(CoreError::Storage(format!(
                    "sandbox '{}' has no rootfs directory to snapshot",
                    sandbox_id
                )));
            }
            let snap_dir = store.snapshot_dir(&snapshot_id);
            if snap_dir.exists() {
                return Err(CoreError::SnapshotAlreadyExists(snapshot_id));
            }

            let staging = store
                .root()
                .join("tmp")
                .join(format!("snap-{}", uuid::Uuid::new_v4()));
            let staging_rootfs = staging.join("rootfs");
            let staging_ws = staging.join("workspace");
            let mut has_workspace = false;

            if let Err(err) = (|| -> Result<(), CoreError> {
                clone_tree(&src_rootfs, &staging_rootfs)?;
                let src_ws = store.sandbox_workspace_dir(&sandbox_id);
                if src_ws.is_dir() {
                    clone_tree(&src_ws, &staging_ws)?;
                    has_workspace = true;
                }
                Ok(())
            })() {
                let _ = fs::remove_dir_all(&staging);
                return Err(err);
            }

            // Fast metadata-manifest digest keeps CoW snapshot latency in the ~5-20ms envelope (ADR 0004).
            let rootfs_ref = match compute_fast_manifest_digest(&staging_rootfs) {
                Ok((digest, size_bytes)) => DiskSnapshotRef { digest, size_bytes },
                Err(err) => {
                    let _ = fs::remove_dir_all(&staging);
                    return Err(err);
                }
            };
            let workspace_ref = if has_workspace {
                match compute_fast_manifest_digest(&staging_ws) {
                    Ok((digest, size_bytes)) => Some(DiskSnapshotRef { digest, size_bytes }),
                    Err(err) => {
                        let _ = fs::remove_dir_all(&staging);
                        return Err(err);
                    }
                }
            } else {
                None
            };

            if let Err(err) = fs::rename(&staging, &snap_dir) {
                let _ = fs::remove_dir_all(&staging);
                return Err(CoreError::Storage(format!(
                    "failed committing snapshot '{}': {err}",
                    snap_dir.display()
                )));
            }

            Ok(SnapshotDiskOutcome {
                rootfs: rootfs_ref,
                workspace: workspace_ref,
            })
        })
        .await
        .map_err(|err| CoreError::Storage(format!("snapshot_disk task failed: {err}")))?
    }

    async fn snapshot_workspace_path(
        &self,
        snapshot_id: &SnapshotId,
    ) -> Result<Option<String>, CoreError> {
        let ws_dir = self.store.snapshot_dir(snapshot_id).join("workspace");
        tokio::task::spawn_blocking(move || {
            if ws_dir.is_dir() {
                Ok(Some(ws_dir.to_string_lossy().into_owned()))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|err| CoreError::Storage(format!("snapshot_workspace_path task failed: {err}")))?
    }

    async fn delete_snapshot(&self, snapshot_id: &SnapshotId) -> Result<(), CoreError> {
        let snap_dir = self.store.snapshot_dir(snapshot_id);
        tokio::task::spawn_blocking(move || match fs::remove_dir_all(&snap_dir) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(CoreError::Storage(format!(
                "failed deleting snapshot directory '{}': {err}",
                snap_dir.display()
            ))),
        })
        .await
        .map_err(|err| CoreError::Storage(format!("delete_snapshot task failed: {err}")))?
    }

    async fn fs_read(&self, sandbox_id: &SandboxId, rel_path: &str) -> Result<Vec<u8>, CoreError> {
        let ws_dir = self.store.sandbox_workspace_dir(sandbox_id);
        let rel = PathBuf::from(rel_path);
        tokio::task::spawn_blocking(move || -> Result<Vec<u8>, CoreError> {
            let root = canonical_workspace_root(&ws_dir)?;
            let target = ensure_ancestors_within_root(&root, &rel)?;
            let meta = fs::symlink_metadata(&target).map_err(|err| {
                CoreError::Storage(format!("failed inspecting '{}': {err}", rel.display()))
            })?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(CoreError::Storage(format!(
                    "'{}' is not a regular file",
                    rel.display()
                )));
            }
            if meta.len() > MAX_FS_PAYLOAD_BYTES as u64 {
                return Err(CoreError::Storage(format!(
                    "file '{}' exceeds max fs_read size ({MAX_FS_PAYLOAD_BYTES} bytes)",
                    rel.display()
                )));
            }
            let file = fs::File::open(&target).map_err(|err| {
                CoreError::Storage(format!("failed opening '{}': {err}", rel.display()))
            })?;
            let mut buf = Vec::new();
            file.take((MAX_FS_PAYLOAD_BYTES + 1) as u64)
                .read_to_end(&mut buf)
                .map_err(|err| {
                    CoreError::Storage(format!("failed reading '{}': {err}", rel.display()))
                })?;
            if buf.len() > MAX_FS_PAYLOAD_BYTES {
                return Err(CoreError::Storage(format!(
                    "file '{}' exceeded max fs_read size ({MAX_FS_PAYLOAD_BYTES} bytes)",
                    rel.display()
                )));
            }
            Ok(buf)
        })
        .await
        .map_err(|err| CoreError::Storage(format!("fs_read task failed: {err}")))?
    }

    async fn fs_write(
        &self,
        sandbox_id: &SandboxId,
        rel_path: &str,
        data: &[u8],
    ) -> Result<usize, CoreError> {
        if data.len() > MAX_FS_PAYLOAD_BYTES {
            return Err(CoreError::Storage(format!(
                "fs_write payload ({} bytes) exceeds maximum allowed ({MAX_FS_PAYLOAD_BYTES} bytes)",
                data.len()
            )));
        }
        let ws_dir = self.store.sandbox_workspace_dir(sandbox_id);
        let rel = PathBuf::from(rel_path);
        let bytes = data.to_vec();
        tokio::task::spawn_blocking(move || -> Result<usize, CoreError> {
            let root = canonical_workspace_root(&ws_dir)?;
            let target = ensure_ancestors_within_root(&root, &rel)?;
            if target == root {
                return Err(CoreError::Storage(
                    "fs_write path must name a file inside the workspace".into(),
                ));
            }
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).map_err(|err| {
                    CoreError::Storage(format!(
                        "failed creating parent directory '{}': {err}",
                        parent.display()
                    ))
                })?;
            }
            // Reject writing over an existing directory; unlink only a pre-existing symlink so we never follow it.
            match fs::symlink_metadata(&target) {
                Ok(meta) => {
                    if meta.file_type().is_dir() {
                        return Err(CoreError::Storage(format!(
                            "cannot overwrite directory '{}' with a file",
                            rel.display()
                        )));
                    }
                    if meta.file_type().is_symlink() {
                        fs::remove_file(&target).map_err(|err| {
                            CoreError::Storage(format!(
                                "failed unlinking symlink '{}': {err}",
                                rel.display()
                            ))
                        })?;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(CoreError::Storage(format!(
                        "failed inspecting '{}': {err}",
                        rel.display()
                    )));
                }
            }
            fs::write(&target, &bytes).map_err(|err| {
                CoreError::Storage(format!("failed writing '{}': {err}", rel.display()))
            })?;
            Ok(bytes.len())
        })
        .await
        .map_err(|err| CoreError::Storage(format!("fs_write task failed: {err}")))?
    }

    async fn fs_list(
        &self,
        sandbox_id: &SandboxId,
        rel_path: &str,
    ) -> Result<Vec<FsEntry>, CoreError> {
        let ws_dir = self.store.sandbox_workspace_dir(sandbox_id);
        let rel = PathBuf::from(rel_path);
        tokio::task::spawn_blocking(move || -> Result<Vec<FsEntry>, CoreError> {
            let root = canonical_workspace_root(&ws_dir)?;
            let target = ensure_ancestors_within_root(&root, &rel)?;
            let meta = fs::symlink_metadata(&target).map_err(|err| {
                CoreError::Storage(format!("failed inspecting '{}': {err}", rel.display()))
            })?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(CoreError::Storage(format!(
                    "'{}' is not a directory",
                    rel.display()
                )));
            }
            let mut entries = Vec::new();
            for entry_res in fs::read_dir(&target).map_err(|err| {
                CoreError::Storage(format!(
                    "failed reading directory '{}': {err}",
                    rel.display()
                ))
            })? {
                if entries.len() >= MAX_FS_LIST_ENTRIES {
                    return Err(CoreError::Storage(format!(
                        "directory '{}' exceeds maximum listable entries ({MAX_FS_LIST_ENTRIES})",
                        rel.display()
                    )));
                }
                let entry = entry_res.map_err(|err| {
                    CoreError::Storage(format!("failed reading directory entry: {err}"))
                })?;
                let meta = fs::symlink_metadata(entry.path()).map_err(|err| {
                    CoreError::Storage(format!("failed inspecting entry metadata: {err}"))
                })?;
                let kind = if meta.file_type().is_dir() {
                    FsEntryKind::Directory
                } else if meta.file_type().is_symlink() {
                    FsEntryKind::Symlink
                } else {
                    FsEntryKind::File
                };
                entries.push(FsEntry {
                    name: entry.file_name().to_string_lossy().into_owned(),
                    kind,
                    size_bytes: if kind == FsEntryKind::File {
                        meta.len()
                    } else {
                        0
                    },
                });
            }
            entries.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(entries)
        })
        .await
        .map_err(|err| CoreError::Storage(format!("fs_list task failed: {err}")))?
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

fn canonical_workspace_root(ws_dir: &Path) -> Result<PathBuf, CoreError> {
    if !ws_dir.is_dir() {
        return Err(CoreError::Storage(format!(
            "sandbox workspace directory '{}' does not exist",
            ws_dir.display()
        )));
    }
    fs::canonicalize(ws_dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed canonicalizing sandbox workspace '{}': {err}",
            ws_dir.display()
        ))
    })
}

/// Computes a fast deterministic metadata-manifest digest (path, kind, size, mtime)
/// without re-reading every byte of large rootfs/workspace trees on the hot CoW snapshot path.
fn compute_fast_manifest_digest(root: &Path) -> Result<(String, u64), CoreError> {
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
        let mtime_nanos = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0u128, |d| d.as_nanos());
        if meta.file_type().is_file() {
            total_size = total_size.saturating_add(meta.len());
            hasher.update(b"F:");
            hasher.update(meta.len().to_be_bytes());
            hasher.update(mtime_nanos.to_be_bytes());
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

    #[tokio::test]
    async fn fs_ops_reject_directory_overwrite_traversal_symlinks_and_oversized()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-drv-fs-{}", uuid::Uuid::new_v4())));
        let base_ws = tmp.0.join("repo");
        fs::create_dir_all(base_ws.join("src"))?;
        fs::write(base_ws.join("src/keep.rs"), b"keep")?;

        let driver = LocalStorageDriver::open(tmp.0.join("store"))?;
        let mut cfg = SandboxConfig::new(
            SandboxId::new("sbx_fs")?,
            WorkspaceId::new("ws_1")?,
            OwnerId::new("alice")?,
            SandboxSource::Image {
                reference: "alpine:3.20".into(),
            },
        );
        cfg.workspace_path = Some(base_ws.to_string_lossy().into_owned());
        let fork_path = PathBuf::from(
            driver
                .fork_workspace(&cfg)
                .await?
                .ok_or("expected workspace fork")?,
        );

        // Overwriting an existing directory must fail and preserve its contents.
        assert!(driver.fs_write(&cfg.id, "src", b"boom").await.is_err());
        assert_eq!(fs::read(fork_path.join("src/keep.rs"))?, b"keep");

        // Traversal and absolute paths must fail.
        assert!(driver.fs_read(&cfg.id, "../outside").await.is_err());
        assert!(driver.fs_write(&cfg.id, "/etc/evil", b"x").await.is_err());

        // Oversized payload must fail.
        let huge = vec![b'a'; MAX_FS_PAYLOAD_BYTES + 1];
        assert!(driver.fs_write(&cfg.id, "big.bin", &huge).await.is_err());

        // Leaf symlink read rejected; leaf symlink write unlinks symlink without touching target.
        #[cfg(unix)]
        {
            let outside = tmp.0.join("secret.txt");
            fs::write(&outside, b"secret")?;
            std::os::unix::fs::symlink(&outside, fork_path.join("link.txt"))?;
            assert!(driver.fs_read(&cfg.id, "link.txt").await.is_err());
            driver.fs_write(&cfg.id, "link.txt", b"safe").await?;
            assert_eq!(fs::read(&outside)?, b"secret");
            assert_eq!(driver.fs_read(&cfg.id, "link.txt").await?, b"safe");

            // Symlink ancestor traversal must fail.
            std::os::unix::fs::symlink(&tmp.0, fork_path.join("escape_dir"))?;
            assert!(
                driver
                    .fs_write(&cfg.id, "escape_dir/pwned", b"x")
                    .await
                    .is_err()
            );
            assert!(!tmp.0.join("pwned").exists());
        }

        let listed = driver.fs_list(&cfg.id, "src").await?;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].name, "keep.rs");
        Ok(())
    }
}
