use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use fleet_core::{
    CoreError, DiskSnapshotRef, ImageSummary, MemoryRestoreSpec, MemorySnapshotRef, SandboxConfig,
    SandboxSource, SnapshotDiskOutcome, StorageDriver, WorkspaceDiff, WorkspaceMountMode,
};
use fleet_proto::{
    FsEntry, FsEntryKind, MAX_FS_LIST_ENTRIES, MAX_FS_PAYLOAD_BYTES, SandboxId, SnapshotId,
};
use sha2::{Digest, Sha256};

use crate::cow::{clone_file, clone_tree};
use crate::dir_lock::lock_sandbox_dir;
use crate::oci::{ImageReference, OciClient};
use crate::safe_path::ensure_ancestors_within_root;
use crate::store::{CachedImageManifest, ContentStore};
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

    /// Registers `reference` as pulled with a single empty layer, so offline fixtures and tests can
    /// create sandboxes without a registry. The assembled rootfs is an empty directory.
    #[doc(hidden)]
    pub fn install_empty_image(&self, reference: &str) -> Result<(), CoreError> {
        let canonical = ImageReference::parse(reference)?.canonical_string();
        let empty_layer = empty_tar_gz()?;
        let digest = self.store.put_blob_verified(None, &empty_layer)?;
        self.store.save_image_manifest(&CachedImageManifest {
            reference: canonical,
            digest: format!("sha256:{}", "0".repeat(64)),
            layer_digests: vec![digest],
            total_bytes: empty_layer.len() as u64,
        })
    }
}

fn empty_tar_gz() -> Result<Vec<u8>, CoreError> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    let encoder = GzEncoder::new(Vec::new(), Compression::fast());
    let mut builder = tar::Builder::new(encoder);
    builder
        .finish()
        .map_err(|err| CoreError::Storage(format!("failed building empty layer: {err}")))?;
    builder
        .into_inner()
        .and_then(GzEncoder::finish)
        .map_err(|err| CoreError::Storage(format!("failed finishing empty layer: {err}")))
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
            let sandbox_dir = store.sandbox_dir(&sandbox_id);
            ensure_sandbox_dir(&sandbox_dir)?;
            // Never rewrite a disk a registered VM still runs on (ADR 0014).
            let _lock = lock_sandbox_dir(&sandbox_dir)?;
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
                        // Never boot from a silently empty rootfs: an unpulled image is an error.
                        return Err(CoreError::ImageNotFound(canonical));
                    }
                }
                SandboxSource::Snapshot { snapshot_id } => {
                    let snap_rootfs = store.snapshot_dir(&snapshot_id).join("rootfs");
                    if !snap_rootfs.is_dir() {
                        return Err(CoreError::SnapshotNotFound(snapshot_id));
                    }
                    clone_tree(&snap_rootfs, &rootfs_dir)?;
                    let snap_disk = store.snapshot_dir(&snapshot_id).join(SNAPSHOT_DISK_IMAGE);
                    if snap_disk.is_file() {
                        let target = store.sandbox_dir(&sandbox_id).join(SNAPSHOT_DISK_IMAGE);
                        clone_file(&snap_disk, &target)?;
                        set_private_file_mode(&target)?;
                    }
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
            let sandbox_dir = store.sandbox_dir(&sandbox_id);
            ensure_sandbox_dir(&sandbox_dir)?;
            let _lock = lock_sandbox_dir(&sandbox_dir)?;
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

            let mut ext4_bytes = 0u64;
            if let Err(err) = (|| -> Result<(), CoreError> {
                clone_tree(&src_rootfs, &staging_rootfs)?;
                // Firecracker sandboxes boot a writable ext4 image that lives beside the rootfs
                // tree; capture it too so a disk-only snapshot restores the guest's real disk.
                let src_disk = persistent_disk_file(&store, &sandbox_id);
                if src_disk.is_file() {
                    let staged_disk = staging.join(SNAPSHOT_DISK_IMAGE);
                    clone_file(&src_disk, &staged_disk)?;
                    set_private_file_mode(&staged_disk)?;
                    ext4_bytes = fs::metadata(&staged_disk).map_or(0, |meta| meta.len());
                }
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
                Ok((digest, size_bytes)) => DiskSnapshotRef {
                    digest,
                    size_bytes: size_bytes.saturating_add(ext4_bytes),
                },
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

    async fn anchor_snapshot_workspace(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: &SnapshotId,
    ) -> Result<Option<String>, CoreError> {
        let snap_ws = self.store.snapshot_dir(snapshot_id).join("workspace");
        let sandbox_dir = self.store.sandbox_dir(sandbox_id);
        let base = sandbox_dir.join("workspace_base");
        tokio::task::spawn_blocking(move || -> Result<Option<String>, CoreError> {
            if !snap_ws.is_dir() {
                return Ok(None);
            }
            ensure_sandbox_dir(&sandbox_dir)?;
            let _lock = lock_sandbox_dir(&sandbox_dir)?;
            if base.exists() {
                fs::remove_dir_all(&base).map_err(|err| {
                    CoreError::Storage(format!(
                        "failed clearing workspace base '{}': {err}",
                        base.display()
                    ))
                })?;
            }
            clone_tree(&snap_ws, &base)?;
            Ok(Some(base.to_string_lossy().into_owned()))
        })
        .await
        .map_err(|err| {
            CoreError::Storage(format!("anchor_snapshot_workspace task failed: {err}"))
        })?
    }

    async fn prepare_memory_snapshot_staging(
        &self,
        snapshot_id: &SnapshotId,
    ) -> Result<(String, String, String), CoreError> {
        let store = self.store.clone();
        let snap_id = snapshot_id.clone();
        tokio::task::spawn_blocking(move || -> Result<(String, String, String), CoreError> {
            let staging = store.root().join("tmp").join(format!(
                "mem-{}-{}",
                snap_id.as_str(),
                uuid::Uuid::new_v4()
            ));
            fs::create_dir_all(&staging).map_err(|err| {
                CoreError::Storage(format!(
                    "failed creating memory snapshot staging dir '{}': {err}",
                    staging.display()
                ))
            })?;
            set_private_dir_mode(&staging)?;
            let state_path = staging.join("vmstate.bin");
            let mem_path = staging.join("mem.bin");
            let disk_path = staging.join("rootfs.ext4");
            Ok((
                state_path.to_string_lossy().into_owned(),
                mem_path.to_string_lossy().into_owned(),
                disk_path.to_string_lossy().into_owned(),
            ))
        })
        .await
        .map_err(|err| {
            CoreError::Storage(format!(
                "prepare_memory_snapshot_staging task failed: {err}"
            ))
        })?
    }

    async fn commit_memory_snapshot(
        &self,
        snapshot_id: &SnapshotId,
        state_path: &str,
        mem_path: &str,
    ) -> Result<MemorySnapshotRef, CoreError> {
        let store = self.store.clone();
        let snap_id = snapshot_id.clone();
        let state_src = PathBuf::from(state_path);
        let mem_src = PathBuf::from(mem_path);

        tokio::task::spawn_blocking(move || -> Result<MemorySnapshotRef, CoreError> {
            let tmp_root = fs::canonicalize(store.root().join("tmp")).map_err(|err| {
                CoreError::Storage(format!("failed canonicalizing storage tmp root: {err}"))
            })?;
            verify_regular_file_under(&state_src, &tmp_root)?;
            verify_regular_file_under(&mem_src, &tmp_root)?;

            let canonical_state = fs::canonicalize(&state_src).map_err(|err| {
                CoreError::Storage(format!("failed canonicalizing vmstate staging file: {err}"))
            })?;
            let canonical_mem = fs::canonicalize(&mem_src).map_err(|err| {
                CoreError::Storage(format!("failed canonicalizing mem staging file: {err}"))
            })?;
            let staging_dir = canonical_state
                .parent()
                .ok_or_else(|| CoreError::Storage("vmstate staging file has no parent dir".into()))?
                .to_path_buf();
            if canonical_mem.parent() != Some(staging_dir.as_path())
                || !staging_dir.starts_with(&tmp_root)
                || staging_dir == tmp_root
            {
                return Err(CoreError::Storage(
                    "memory snapshot staging files must share a private staging directory under tmp"
                        .into(),
                ));
            }
            if canonical_state.file_name().and_then(|n| n.to_str()) != Some("vmstate.bin")
                || canonical_mem.file_name().and_then(|n| n.to_str()) != Some("mem.bin")
            {
                return Err(CoreError::Storage(
                    "unexpected memory snapshot staging filenames".into(),
                ));
            }

            let optional_disk = staging_dir.join("rootfs.ext4");
            let has_disk = match fs::symlink_metadata(&optional_disk) {
                Ok(_) => {
                    verify_regular_file_under(&optional_disk, &staging_dir)?;
                    set_private_file_mode(&optional_disk)?;
                    true
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
                Err(err) => {
                    return Err(CoreError::Storage(format!(
                        "failed inspecting staged rootfs.ext4: {err}"
                    )));
                }
            };

            set_private_dir_mode(&staging_dir)?;
            set_private_readonly_file_mode(&canonical_state)?;
            set_private_readonly_file_mode(&canonical_mem)?;

            let (digest, size_bytes) = hash_memory_snapshot_bundle(
                &canonical_state,
                &canonical_mem,
                if has_disk { Some(&optional_disk) } else { None },
            )?;

            let snap_dir = store.snapshot_dir(&snap_id);
            if !snap_dir.is_dir() {
                return Err(CoreError::Storage(format!(
                    "snapshot directory '{}' does not exist for memory commit",
                    snap_dir.display()
                )));
            }
            let mem_dir = snap_dir.join("memory");
            if fs::symlink_metadata(&mem_dir).is_ok() {
                return Err(CoreError::Storage(format!(
                    "snapshot memory directory '{}' already exists",
                    mem_dir.display()
                )));
            }

            // Single atomic directory rename commits vmstate.bin + mem.bin (+ optional rootfs.ext4)
            // together and leaves zero stray staging directories under `tmp/`.
            fs::rename(&staging_dir, &mem_dir).map_err(|err| {
                CoreError::Storage(format!(
                    "failed committing memory snapshot '{}' -> '{}': {err}",
                    staging_dir.display(),
                    mem_dir.display()
                ))
            })?;

            Ok(MemorySnapshotRef { digest, size_bytes })
        })
        .await
        .map_err(|err| CoreError::Storage(format!("commit_memory_snapshot task failed: {err}")))?
    }

    async fn cleanup_memory_staging(&self, state_path: &str) -> Result<(), CoreError> {
        let store = self.store.clone();
        let state_src = PathBuf::from(state_path);
        tokio::task::spawn_blocking(move || -> Result<(), CoreError> {
            let Ok(tmp_root) = fs::canonicalize(store.root().join("tmp")) else {
                return Ok(());
            };
            let Some(parent) = state_src.parent() else {
                return Ok(());
            };
            let Ok(canonical_parent) = fs::canonicalize(parent) else {
                return Ok(());
            };
            if canonical_parent.starts_with(&tmp_root) && canonical_parent != tmp_root {
                let _ = fs::remove_dir_all(&canonical_parent);
            }
            Ok(())
        })
        .await
        .map_err(|err| CoreError::Storage(format!("cleanup_memory_staging task failed: {err}")))?
    }

    async fn prepare_memory_restore(
        &self,
        snapshot_id: &SnapshotId,
        target_sandbox_id: &SandboxId,
        expected_digest: &str,
    ) -> Result<Option<MemoryRestoreSpec>, CoreError> {
        let store = self.store.clone();
        let snap_id = snapshot_id.clone();
        let sandbox_id = target_sandbox_id.clone();
        let expected = expected_digest.to_string();

        tokio::task::spawn_blocking(move || -> Result<Option<MemoryRestoreSpec>, CoreError> {
            let canonical_snap = fs::canonicalize(store.snapshot_dir(&snap_id)).map_err(|err| {
                CoreError::Storage(format!("failed canonicalizing snapshot dir: {err}"))
            })?;
            let mem_dir = canonical_snap.join("memory");
            let mem_dir_meta = fs::symlink_metadata(&mem_dir).map_err(|err| {
                CoreError::Storage(format!(
                    "memory snapshot directory '{}' missing or unreadable: {err}",
                    mem_dir.display()
                ))
            })?;
            if mem_dir_meta.file_type().is_symlink() || !mem_dir_meta.is_dir() {
                return Err(CoreError::Storage(format!(
                    "memory snapshot path '{}' must be a regular directory",
                    mem_dir.display()
                )));
            }

            let state_src = mem_dir.join("vmstate.bin");
            let mem_src = mem_dir.join("mem.bin");
            verify_regular_file_under(&state_src, &canonical_snap)?;
            verify_regular_file_under(&mem_src, &canonical_snap)?;

            let disk_src = mem_dir.join("rootfs.ext4");
            let has_disk = match fs::symlink_metadata(&disk_src) {
                Ok(_) => {
                    verify_regular_file_under(&disk_src, &canonical_snap)?;
                    true
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
                Err(err) => {
                    return Err(CoreError::Storage(format!(
                        "failed inspecting snapshot rootfs.ext4: {err}"
                    )));
                }
            };

            let (actual_digest, _) = hash_memory_snapshot_bundle(
                &state_src,
                &mem_src,
                if has_disk { Some(&disk_src) } else { None },
            )?;
            if actual_digest != expected {
                return Err(CoreError::Storage(format!(
                    "memory snapshot '{}' digest mismatch: expected '{expected}', got '{actual_digest}'",
                    snap_id
                )));
            }

            // Share immutable read-only `mem.bin` zero-copy across forks (Firecracker maps guest
            // snapshot memory with `MAP_PRIVATE` kernel CoW and never writes back to `mem.bin`),
            // while CoW-cloning writable `rootfs.ext4` into each sandbox's private directory.
            let rootfs_image_path = if has_disk {
                let target_dir = store.sandbox_dir(&sandbox_id);
                fs::create_dir_all(&target_dir).map_err(|err| {
                    CoreError::Storage(format!(
                        "failed creating sandbox dir '{}': {err}",
                        target_dir.display()
                    ))
                })?;
                set_private_dir_mode(&target_dir)?;

                let cloned_disk = target_dir.join("restore_rootfs.ext4");
                clone_file(&disk_src, &cloned_disk)?;
                set_private_file_mode(&cloned_disk)?;
                Some(cloned_disk.to_string_lossy().into_owned())
            } else {
                None
            };

            Ok(Some(MemoryRestoreSpec {
                state_path: state_src.to_string_lossy().into_owned(),
                mem_path: mem_src.to_string_lossy().into_owned(),
                rootfs_image_path,
                digest: actual_digest,
            }))
        })
        .await
        .map_err(|err| CoreError::Storage(format!("prepare_memory_restore task failed: {err}")))?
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

    fn persistent_disk_path(&self, sandbox_id: &SandboxId) -> String {
        persistent_disk_file(&self.store, sandbox_id)
            .to_string_lossy()
            .into_owned()
    }

    fn sandbox_dir(&self, sandbox_id: &SandboxId) -> String {
        self.store
            .sandbox_dir(sandbox_id)
            .to_string_lossy()
            .into_owned()
    }

    async fn cleanup_sandbox(&self, sandbox_id: &SandboxId) -> Result<(), CoreError> {
        let dir = self.store.sandbox_dir(sandbox_id);
        tokio::task::spawn_blocking(move || {
            // Deleting under the lock means no VM is running on the directory, and none can
            // register while it is being removed (ADR 0014). The lock file goes with it.
            let _lock = lock_sandbox_dir(&dir)?;
            match fs::remove_dir_all(&dir) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(CoreError::Storage(format!(
                    "failed cleaning up sandbox storage '{}': {err}",
                    dir.display()
                ))),
            }
        })
        .await
        .map_err(|err| CoreError::Storage(format!("cleanup_sandbox task failed: {err}")))?
    }
}

/// Creates the sandbox directory (owner-only) so its lock file can be taken before anything in it
/// is prepared.
fn ensure_sandbox_dir(dir: &Path) -> Result<(), CoreError> {
    fs::create_dir_all(dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed creating sandbox directory '{}': {err}",
            dir.display()
        ))
    })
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

fn set_private_dir_mode(path: &Path) -> Result<(), CoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|err| {
            CoreError::Storage(format!(
                "failed setting 0700 permissions on '{}': {err}",
                path.display()
            ))
        })?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// File name of a Firecracker ext4 image inside a sandbox directory or snapshot directory.
const SNAPSHOT_DISK_IMAGE: &str = "rootfs.ext4";

/// The sandbox's writable ext4 image: a restored Tier 3 disk when present, else `rootfs.ext4`.
fn persistent_disk_file(store: &ContentStore, sandbox_id: &SandboxId) -> PathBuf {
    let dir = store.sandbox_dir(sandbox_id);
    let restored = dir.join("restore_rootfs.ext4");
    if restored.is_file() {
        return restored;
    }
    dir.join(SNAPSHOT_DISK_IMAGE)
}

fn set_private_file_mode(path: &Path) -> Result<(), CoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|err| {
            CoreError::Storage(format!(
                "failed setting 0600 permissions on '{}': {err}",
                path.display()
            ))
        })?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn set_private_readonly_file_mode(path: &Path) -> Result<(), CoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o400)).map_err(|err| {
            CoreError::Storage(format!(
                "failed setting 0400 permissions on '{}': {err}",
                path.display()
            ))
        })?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn verify_regular_file_under(path: &Path, canonical_root: &Path) -> Result<(), CoreError> {
    let meta = fs::symlink_metadata(path).map_err(|err| {
        CoreError::Storage(format!(
            "memory snapshot file '{}' missing or unreadable: {err}",
            path.display()
        ))
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(CoreError::Storage(format!(
            "memory snapshot file '{}' must be a regular non-symlink file",
            path.display()
        )));
    }
    let canonical = fs::canonicalize(path).map_err(|err| {
        CoreError::Storage(format!(
            "failed canonicalizing memory snapshot file '{}': {err}",
            path.display()
        ))
    })?;
    if !canonical.starts_with(canonical_root) {
        return Err(CoreError::Storage(format!(
            "memory snapshot file '{}' escapes expected storage root",
            path.display()
        )));
    }
    Ok(())
}

/// Sample window size (64 KiB) hashed from head, middle, and tail of large snapshot files.
const MEMORY_DIGEST_SAMPLE_BYTES: u64 = 64 * 1024;

/// Computes a fast domain-separated SHA-256 digest and exact total byte size across
/// `(vmstate.bin, mem.bin, optional rootfs.ext4)`.
///
/// `vmstate.bin` (small vCPU/device state) is hashed in full; large `mem.bin` and `rootfs.ext4`
/// files hash their exact byte lengths plus head/middle/tail 64 KiB windows (or full contents
/// when `<= 192 KiB`), keeping Tier 3 snapshot commit and fork verification sub-millisecond.
fn hash_memory_snapshot_bundle(
    state_path: &Path,
    mem_path: &Path,
    disk_path: Option<&Path>,
) -> Result<(String, u64), CoreError> {
    let mut hasher = Sha256::new();
    let state_len = hash_file_full_into(state_path, b"vmstate\0", &mut hasher)?;
    let mem_len = hash_file_sampled_into(mem_path, b"mem\0", &mut hasher)?;
    let disk_len = match disk_path {
        Some(path) => hash_file_sampled_into(path, b"disk\0", &mut hasher)?,
        None => 0,
    };
    let digest_bytes = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest_bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok((
        format!("sha256:{hex}"),
        state_len.saturating_add(mem_len).saturating_add(disk_len),
    ))
}

fn hash_file_full_into(path: &Path, label: &[u8], hasher: &mut Sha256) -> Result<u64, CoreError> {
    let mut file = fs::File::open(path).map_err(|err| {
        CoreError::Storage(format!(
            "failed opening '{}' for hashing: {err}",
            path.display()
        ))
    })?;
    let len = file
        .metadata()
        .map_err(|err| CoreError::Storage(format!("failed stating '{}': {err}", path.display())))?
        .len();
    hasher.update(label);
    hasher.update(len.to_be_bytes());
    let mut buf = [0u8; 64 * 1024];
    let mut total: u64 = 0;
    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                hasher.update(&buf[..n]);
                total = total.saturating_add(n as u64);
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => {
                return Err(CoreError::Storage(format!(
                    "failed reading '{}' for hashing: {err}",
                    path.display()
                )));
            }
        }
    }
    if total != len {
        return Err(CoreError::Storage(format!(
            "file '{}' changed size during hashing (expected {len} bytes, read {total})",
            path.display()
        )));
    }
    Ok(total)
}

fn hash_file_sampled_into(
    path: &Path,
    label: &[u8],
    hasher: &mut Sha256,
) -> Result<u64, CoreError> {
    use std::io::{Seek, SeekFrom};

    let mut file = fs::File::open(path).map_err(|err| {
        CoreError::Storage(format!(
            "failed opening '{}' for hashing: {err}",
            path.display()
        ))
    })?;
    let len = file
        .metadata()
        .map_err(|err| CoreError::Storage(format!("failed stating '{}': {err}", path.display())))?
        .len();
    hasher.update(label);
    hasher.update(len.to_be_bytes());

    if len <= MEMORY_DIGEST_SAMPLE_BYTES * 3 {
        let mut buf = [0u8; 64 * 1024];
        let mut total: u64 = 0;
        loop {
            match file.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    hasher.update(&buf[..n]);
                    total = total.saturating_add(n as u64);
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    return Err(CoreError::Storage(format!(
                        "failed reading '{}' for hashing: {err}",
                        path.display()
                    )));
                }
            }
        }
        if total != len {
            return Err(CoreError::Storage(format!(
                "file '{}' changed size during hashing (expected {len} bytes, read {total})",
                path.display()
            )));
        }
        return Ok(total);
    }

    let mid_offset = (len / 2).saturating_sub(MEMORY_DIGEST_SAMPLE_BYTES / 2);
    let tail_offset = len.saturating_sub(MEMORY_DIGEST_SAMPLE_BYTES);
    let mut buf = vec![0u8; MEMORY_DIGEST_SAMPLE_BYTES as usize];
    for offset in [0u64, mid_offset, tail_offset] {
        file.seek(SeekFrom::Start(offset)).map_err(|err| {
            CoreError::Storage(format!(
                "failed seeking '{}' to {offset} for hashing: {err}",
                path.display()
            ))
        })?;
        file.read_exact(&mut buf).map_err(|err| {
            CoreError::Storage(format!(
                "failed reading sample window at offset {offset} from '{}': {err}",
                path.display()
            ))
        })?;
        hasher.update(offset.to_be_bytes());
        hasher.update(&buf);
    }
    Ok(len)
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
    async fn disk_snapshots_capture_the_ext4_image_and_forks_boot_an_independent_copy()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-drv-ext4-{}", uuid::Uuid::new_v4())));
        let driver = LocalStorageDriver::open(&tmp.0)?;
        let store = driver.store();

        // A Firecracker-style sandbox: a rootfs tree plus its persistent writable ext4 image.
        let src = SandboxId::new("sbx_src")?;
        fs::create_dir_all(store.sandbox_rootfs_dir(&src))?;
        let disk = PathBuf::from(driver.persistent_disk_path(&src));
        fs::write(&disk, b"ext4-at-snapshot-time")?;

        let snap_id = SnapshotId::new("snap_disk")?;
        let outcome = driver.snapshot_disk(&src, &snap_id).await?;
        let snap_disk = store.snapshot_dir(&snap_id).join("rootfs.ext4");
        assert_eq!(fs::read(&snap_disk)?, b"ext4-at-snapshot-time");
        assert!(outcome.rootfs.size_bytes >= 21);

        // The source keeps running and diverging; the snapshot is unaffected.
        fs::write(&disk, b"diverged")?;
        assert_eq!(fs::read(&snap_disk)?, b"ext4-at-snapshot-time");

        // A fork gets its own copy as its persistent disk, which also survives later divergence.
        let fork = SandboxId::new("sbx_fork")?;
        let cfg = SandboxConfig::new(
            fork.clone(),
            WorkspaceId::new("ws_1")?,
            OwnerId::new("alice")?,
            SandboxSource::Snapshot {
                snapshot_id: snap_id.clone(),
            },
        );
        driver.prepare_rootfs(&cfg).await?;
        let fork_disk = PathBuf::from(driver.persistent_disk_path(&fork));
        assert_eq!(fs::read(&fork_disk)?, b"ext4-at-snapshot-time");
        fs::write(&fork_disk, b"fork-wrote")?;
        assert_eq!(fs::read(&snap_disk)?, b"ext4-at-snapshot-time");

        // A sandbox without an ext4 image (libkrun) still snapshots fine and leaves none behind.
        let plain = SandboxId::new("sbx_plain")?;
        fs::create_dir_all(store.sandbox_rootfs_dir(&plain))?;
        let plain_snap = SnapshotId::new("snap_plain")?;
        driver.snapshot_disk(&plain, &plain_snap).await?;
        assert!(!store.snapshot_dir(&plain_snap).join("rootfs.ext4").exists());
        Ok(())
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

    #[tokio::test]
    async fn memory_snapshot_stages_commits_verifies_digest_and_isolates_cow_forks()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-mem-snap-{}", uuid::Uuid::new_v4())));
        let driver = LocalStorageDriver::open(&tmp.0)?;
        let sbx_src = SandboxId::new("sbx-mem-src")?;
        let snap_id = SnapshotId::new("snap-mem-1")?;

        let rootfs_dir = driver.store().sandbox_rootfs_dir(&sbx_src);
        fs::create_dir_all(&rootfs_dir)?;
        fs::write(rootfs_dir.join("marker"), b"ok")?;

        let (state_stage, mem_stage, disk_stage) =
            driver.prepare_memory_snapshot_staging(&snap_id).await?;
        let staging_parent = Path::new(&state_stage)
            .parent()
            .ok_or("missing staging parent")?
            .to_path_buf();
        fs::write(&state_stage, b"vcpu-state-v1")?;
        fs::write(&mem_stage, b"guest-ram-pages-initial")?;
        fs::write(&disk_stage, b"ext4-block-image-initial")?;

        let _disk = driver.snapshot_disk(&sbx_src, &snap_id).await?;
        let mem_ref = driver
            .commit_memory_snapshot(&snap_id, &state_stage, &mem_stage)
            .await?;
        assert!(mem_ref.digest.starts_with("sha256:"));
        assert_eq!(
            mem_ref.size_bytes,
            ("vcpu-state-v1".len()
                + "guest-ram-pages-initial".len()
                + "ext4-block-image-initial".len()) as u64
        );
        // Atomic directory rename leaves ZERO leaked staging dir under `tmp/`.
        assert!(!staging_parent.exists());

        // Fork 1 and Fork 2 share immutable `0o400` `mem.bin` zero-copy while receiving
        // independent CoW clones of writable `rootfs.ext4`.
        let fork1 = SandboxId::new("sbx-mem-fork1")?;
        let fork2 = SandboxId::new("sbx-mem-fork2")?;
        let restore1 = driver
            .prepare_memory_restore(&snap_id, &fork1, &mem_ref.digest)
            .await?
            .ok_or("expected MemoryRestoreSpec for fork1")?;
        let restore2 = driver
            .prepare_memory_restore(&snap_id, &fork2, &mem_ref.digest)
            .await?
            .ok_or("expected MemoryRestoreSpec for fork2")?;

        assert_eq!(restore1.mem_path, restore2.mem_path);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mem_mode = fs::metadata(&restore1.mem_path)?.permissions().mode() & 0o777;
            assert_eq!(mem_mode, 0o400);
        }
        assert_eq!(fs::read(&restore1.mem_path)?, b"guest-ram-pages-initial");

        let disk1 = restore1
            .rootfs_image_path
            .as_deref()
            .ok_or("expected cloned rootfs.ext4 for fork1")?;
        let disk2 = restore2
            .rootfs_image_path
            .as_deref()
            .ok_or("expected cloned rootfs.ext4 for fork2")?;
        assert_ne!(disk1, disk2);
        fs::write(disk1, b"mutated-fork1-ext4")?;
        assert_eq!(fs::read(disk2)?, b"ext4-block-image-initial");

        // Digest mismatch must fail closed.
        let bad = driver
            .prepare_memory_restore(&snap_id, &fork2, "sha256:0000")
            .await;
        assert!(bad.is_err());

        // Deleted memory file must fail closed (never silently return Ok(None)).
        fs::remove_file(driver.store().snapshot_dir(&snap_id).join("memory/mem.bin"))?;
        let missing = driver
            .prepare_memory_restore(&snap_id, &fork2, &mem_ref.digest)
            .await;
        assert!(missing.is_err());

        // Deleting a snapshot containing `0o400` read-only files must succeed cleanly.
        driver.delete_snapshot(&snap_id).await?;
        assert!(!driver.store().snapshot_dir(&snap_id).exists());
        Ok(())
    }

    #[test]
    fn sampled_memory_digest_covers_boundary_sizes_mutations_and_truncation()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir(
            std::env::temp_dir().join(format!("fleet-sampled-hash-{}", uuid::Uuid::new_v4())),
        );
        fs::create_dir_all(&tmp.0)?;
        let state = tmp.0.join("vmstate.bin");
        let mem = tmp.0.join("mem.bin");
        let disk = tmp.0.join("rootfs.ext4");
        fs::write(&state, b"vcpu-state")?;
        fs::write(&disk, b"disk-small")?;

        let boundary = (MEMORY_DIGEST_SAMPLE_BYTES * 3) as usize; // 192 KiB
        for size in [0usize, boundary, boundary + 1, 512 * 1024] {
            let mut payload = vec![0xA5u8; size];
            fs::write(&mem, &payload)?;
            let (d0, total0) = hash_memory_snapshot_bundle(&state, &mem, Some(&disk))?;
            assert_eq!(total0, (10 + size + 10) as u64);

            if size == 512 * 1024 {
                // 1-byte mutation in head, middle, and tail windows must each change the digest.
                for idx in [0usize, size / 2, size - 1] {
                    payload[idx] ^= 0xFF;
                    fs::write(&mem, &payload)?;
                    let (d_mut, _) = hash_memory_snapshot_bundle(&state, &mem, Some(&disk))?;
                    assert_ne!(d0, d_mut, "mutation at offset {idx} must alter digest");
                    payload[idx] ^= 0xFF;
                }
                // 1-byte truncation must change both digest and reported size.
                fs::write(&mem, &payload[..size - 1])?;
                let (d_trunc, total_trunc) =
                    hash_memory_snapshot_bundle(&state, &mem, Some(&disk))?;
                assert_ne!(d0, d_trunc);
                assert_eq!(total_trunc, total0 - 1);
            }
        }
        Ok(())
    }
}
