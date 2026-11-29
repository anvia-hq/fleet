use std::fs::{self, DirBuilder, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use fleet_core::CoreError;
use fleet_proto::{SandboxId, SnapshotId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::safe_path::{unpack_oci_layer_safely, validate_sha256_digest};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedImageManifest {
    pub reference: String,
    pub digest: String,
    pub layer_digests: Vec<String>,
    pub total_bytes: u64,
}

/// Content-addressed immutable local storage using atomic temp -> fsync -> rename commits.
#[derive(Debug, Clone)]
pub struct ContentStore {
    root: PathBuf,
}

impl ContentStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, CoreError> {
        let root = root.into();
        ensure_safe_directory(&root)?;

        for sub in [
            "blobs/sha256",
            "images/manifests",
            "images/rootfs",
            "sandboxes",
            "snapshots",
            "tmp",
        ] {
            let dir = root.join(sub);
            ensure_safe_directory(&dir)?;
        }
        Ok(Self { root })
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn blob_path(&self, digest: &str) -> Result<PathBuf, CoreError> {
        let hex = validate_sha256_digest(digest)?;
        Ok(self.root.join("blobs/sha256").join(hex))
    }

    pub fn assembled_rootfs_dir(&self, manifest_digest: &str) -> Result<PathBuf, CoreError> {
        let hex = validate_sha256_digest(manifest_digest)?;
        Ok(self.root.join("images/rootfs").join(hex))
    }

    #[must_use]
    pub fn sandbox_dir(&self, sandbox_id: &SandboxId) -> PathBuf {
        self.root.join("sandboxes").join(sandbox_id.as_str())
    }

    #[must_use]
    pub fn sandbox_rootfs_dir(&self, sandbox_id: &SandboxId) -> PathBuf {
        self.sandbox_dir(sandbox_id).join("rootfs")
    }

    #[must_use]
    pub fn sandbox_workspace_dir(&self, sandbox_id: &SandboxId) -> PathBuf {
        self.sandbox_dir(sandbox_id).join("workspace")
    }

    #[must_use]
    pub fn snapshot_dir(&self, snapshot_id: &SnapshotId) -> PathBuf {
        self.root.join("snapshots").join(snapshot_id.as_str())
    }

    #[must_use]
    pub fn image_manifest_path(&self, reference: &str) -> PathBuf {
        let hash = sha256_hex(reference.as_bytes());
        self.root
            .join("images/manifests")
            .join(format!("{hash}.json"))
    }

    /// Writes a verified content-addressed blob atomically (write temp -> fsync -> rename).
    pub fn put_blob_verified(
        &self,
        expected_digest: Option<&str>,
        bytes: &[u8],
    ) -> Result<String, CoreError> {
        let actual_hex = sha256_hex(bytes);
        let actual_digest = format!("sha256:{actual_hex}");
        if let Some(expected) = expected_digest {
            let expected_hex = validate_sha256_digest(expected)?;
            if !expected_hex.eq_ignore_ascii_case(&actual_hex) {
                return Err(CoreError::Storage(format!(
                    "blob digest mismatch: expected '{expected}', got '{actual_digest}'"
                )));
            }
        }

        let target = self.blob_path(&actual_digest)?;
        if target.exists() {
            return Ok(actual_digest);
        }

        self.write_file_atomic(&target, bytes)?;
        Ok(actual_digest)
    }

    /// Assembles a multi-layer OCI rootfs atomically by unpacking verified layer tarballs
    /// in order into one staging directory, preserving cross-layer OCI whiteouts.
    pub fn ensure_rootfs_assembled(
        &self,
        manifest: &CachedImageManifest,
    ) -> Result<PathBuf, CoreError> {
        let target = self.assembled_rootfs_dir(&manifest.digest)?;
        if target.is_dir() {
            return Ok(target);
        }

        let staging = self
            .root
            .join("tmp")
            .join(format!("rootfs-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&staging).map_err(|err| {
            CoreError::Storage(format!(
                "failed creating rootfs staging '{}': {err}",
                staging.display()
            ))
        })?;

        for layer_digest in &manifest.layer_digests {
            let blob_path = self.blob_path(layer_digest)?;
            let blob_bytes = fs::read(&blob_path).map_err(|err| {
                let _ = fs::remove_dir_all(&staging);
                CoreError::Storage(format!(
                    "missing or unreadable cached layer blob '{}': {err}",
                    blob_path.display()
                ))
            })?;
            let actual = format!("sha256:{}", sha256_hex(&blob_bytes));
            if !actual.eq_ignore_ascii_case(layer_digest) {
                let _ = fs::remove_dir_all(&staging);
                return Err(CoreError::Storage(format!(
                    "cached layer blob '{layer_digest}' failed integrity check (got '{actual}')"
                )));
            }
            if let Err(err) = unpack_oci_layer_safely(&blob_bytes, &staging) {
                let _ = fs::remove_dir_all(&staging);
                return Err(err);
            }
        }

        match fs::rename(&staging, &target) {
            Ok(()) => Ok(target),
            Err(_) if target.is_dir() => {
                // Another concurrent writer committed the same immutable rootfs first.
                let _ = fs::remove_dir_all(&staging);
                Ok(target)
            }
            Err(err) => {
                let _ = fs::remove_dir_all(&staging);
                Err(CoreError::Storage(format!(
                    "failed committing assembled rootfs '{}': {err}",
                    target.display()
                )))
            }
        }
    }

    pub fn save_image_manifest(&self, manifest: &CachedImageManifest) -> Result<(), CoreError> {
        let target = self.image_manifest_path(&manifest.reference);
        let bytes = serde_json::to_vec_pretty(manifest).map_err(|err| {
            CoreError::Storage(format!("failed serializing image manifest: {err}"))
        })?;
        self.write_file_atomic(&target, &bytes)
    }

    pub fn load_image_manifest(
        &self,
        reference: &str,
    ) -> Result<Option<CachedImageManifest>, CoreError> {
        let path = self.image_manifest_path(reference);
        match fs::read(&path) {
            Ok(bytes) => {
                let manifest = serde_json::from_slice(&bytes).map_err(|err| {
                    CoreError::Storage(format!(
                        "corrupt cached image manifest '{}': {err}",
                        path.display()
                    ))
                })?;
                Ok(Some(manifest))
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(CoreError::Storage(format!(
                "failed reading cached image manifest '{}': {err}",
                path.display()
            ))),
        }
    }

    pub fn write_file_atomic(&self, target: &Path, bytes: &[u8]) -> Result<(), CoreError> {
        let tmp_path = self
            .root
            .join("tmp")
            .join(format!("blob-{}", uuid::Uuid::new_v4()));
        let mut file = File::create(&tmp_path).map_err(|err| {
            CoreError::Storage(format!(
                "failed creating temp file '{}': {err}",
                tmp_path.display()
            ))
        })?;
        if let Err(err) = file.write_all(bytes).and_then(|()| file.sync_all()) {
            let _ = fs::remove_file(&tmp_path);
            return Err(CoreError::Storage(format!(
                "failed writing temp file '{}': {err}",
                tmp_path.display()
            )));
        }
        drop(file);

        fs::rename(&tmp_path, target).map_err(|err| {
            let _ = fs::remove_file(&tmp_path);
            CoreError::Storage(format!(
                "failed committing '{}' -> '{}': {err}",
                tmp_path.display(),
                target.display()
            ))
        })
    }
}

fn ensure_safe_directory(dir: &Path) -> Result<(), CoreError> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(CoreError::Storage(format!(
                    "store directory '{}' must be a real directory, not a symlink or file",
                    dir.display()
                )));
            }
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let mut builder = DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(dir).map_err(|create_err| {
                CoreError::Storage(format!(
                    "failed creating store directory '{}': {create_err}",
                    dir.display()
                ))
            })
        }
        Err(err) => Err(CoreError::Storage(format!(
            "failed inspecting store directory '{}': {err}",
            dir.display()
        ))),
    }
}

#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    hex_encode(digest.as_slice())
}

pub fn sha256_file_streaming(path: &Path) -> Result<String, CoreError> {
    let mut file = File::open(path)
        .map_err(|err| CoreError::Storage(format!("failed opening '{}': {err}", path.display())))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).map_err(|err| {
            CoreError::Storage(format!("failed reading '{}': {err}", path.display()))
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_encode(hasher.finalize().as_slice()))
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn puts_and_verifies_content_addressed_blobs() -> Result<(), Box<dyn std::error::Error>> {
        let dir =
            TempDir(std::env::temp_dir().join(format!("fleet-store-{}", uuid::Uuid::new_v4())));
        let store = ContentStore::open(&dir.0)?;

        let payload = b"immutable-layer-content";
        let digest = store.put_blob_verified(None, payload)?;
        assert_eq!(fs::read(store.blob_path(&digest)?)?, payload);

        let bad_digest = format!("sha256:{}", "0".repeat(64));
        assert!(store.put_blob_verified(Some(&bad_digest), payload).is_err());
        Ok(())
    }
}
