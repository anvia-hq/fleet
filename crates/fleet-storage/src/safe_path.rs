use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use flate2::read::GzDecoder;
use fleet_core::CoreError;
use tar::{Archive, EntryType};

const WHITEOUT_PREFIX: &str = ".wh.";
const OPAQUE_WHITEOUT: &str = ".wh..wh..opq";
/// Hard cap on any single unpacked file (512 MiB) to guard against tar bombs.
const MAX_ENTRY_BYTES: u64 = 512 * 1024 * 1024;
/// Cumulative extracted bytes cap per OCI layer (1 GiB) to guard against multi-entry gzip bombs.
const MAX_LAYER_EXTRACTED_BYTES: u64 = 1024 * 1024 * 1024;
/// Maximum number of entries allowed in a single OCI layer.
const MAX_LAYER_ENTRIES: usize = 100_000;

/// Validates a `sha256:<64 hex chars>` digest and returns the lowercase hex part.
pub fn validate_sha256_digest(digest: &str) -> Result<&str, CoreError> {
    let hex = digest.strip_prefix("sha256:").ok_or_else(|| {
        CoreError::Storage(format!(
            "unsupported digest '{digest}' (expected 'sha256:<hex>')"
        ))
    })?;
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(CoreError::Storage(format!(
            "invalid sha256 digest hex '{digest}'"
        )));
    }
    Ok(hex)
}

/// Validates and normalizes an untrusted relative path, rejecting absolute paths,
/// parent traversal (`..`), Windows prefixes, and NUL bytes.
pub fn sanitize_relative_path(raw: &Path) -> Result<PathBuf, CoreError> {
    let mut clean = PathBuf::new();
    for component in raw.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => {
                let s = part.to_str().ok_or_else(|| {
                    CoreError::Storage("path contains non-UTF-8 component".into())
                })?;
                if s.contains('\0') {
                    return Err(CoreError::Storage("path contains NUL byte".into()));
                }
                clean.push(part);
            }
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(CoreError::Storage(format!(
                    "unsafe path traversal or absolute path rejected: '{}'",
                    raw.display()
                )));
            }
        }
    }
    Ok(clean)
}

/// Resolves `relative` under `canonical_root` while rejecting any symlink ancestor.
///
/// Checking only ancestor components (and refusing to traverse through symlinks) lets
/// callers safely replace or unlink a dangling or mismatched symlink at the final leaf path
/// without ever following a symlink outside `canonical_root`.
pub fn ensure_ancestors_within_root(
    canonical_root: &Path,
    relative: &Path,
) -> Result<PathBuf, CoreError> {
    let clean = sanitize_relative_path(relative)?;
    let components: Vec<_> = clean.components().collect();
    let mut current = canonical_root.to_path_buf();

    for (idx, component) in components.iter().enumerate() {
        current.push(component);
        let is_ancestor = idx + 1 < components.len();
        if is_ancestor {
            match fs::symlink_metadata(&current) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(CoreError::Storage(format!(
                            "refusing to traverse symlink ancestor '{}'",
                            current.display()
                        )));
                    }
                    if !meta.is_dir() {
                        return Err(CoreError::Storage(format!(
                            "ancestor path '{}' is not a directory",
                            current.display()
                        )));
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(CoreError::Storage(format!(
                        "failed inspecting ancestor '{}': {err}",
                        current.display()
                    )));
                }
            }
        }
    }

    if !current.starts_with(canonical_root) {
        return Err(CoreError::Storage(format!(
            "resolved path '{}' escapes root '{}'",
            current.display(),
            canonical_root.display()
        )));
    }
    Ok(current)
}

/// Validates a relative symlink target from `link_rel` (never allows absolute targets).
pub fn validate_relative_symlink_target(
    canonical_root: &Path,
    link_rel: &Path,
    target: &Path,
) -> Result<(), CoreError> {
    if target.is_absolute() {
        return Err(CoreError::Storage(format!(
            "absolute symlink target '{}' is not permitted",
            target.display()
        )));
    }
    validate_symlink_target_inner(canonical_root, link_rel, target, false)
}

/// Validates an OCI rootfs symlink target: relative targets must stay strictly within
/// `canonical_root`, and guest-root-relative absolute targets must not contain `..` or prefixes.
pub fn validate_oci_symlink_target(
    canonical_root: &Path,
    link_rel: &Path,
    target: &Path,
) -> Result<(), CoreError> {
    validate_symlink_target_inner(canonical_root, link_rel, target, true)
}

fn validate_symlink_target_inner(
    canonical_root: &Path,
    link_rel: &Path,
    target: &Path,
    allow_guest_absolute: bool,
) -> Result<(), CoreError> {
    let mut stack: Vec<std::ffi::OsString> = Vec::new();
    if target.is_absolute() {
        if !allow_guest_absolute {
            return Err(CoreError::Storage(format!(
                "absolute symlink target '{}' is not permitted",
                target.display()
            )));
        }
        for component in target.components() {
            match component {
                Component::RootDir | Component::CurDir => {}
                Component::Normal(part) => stack.push(part.to_os_string()),
                Component::ParentDir => {
                    if stack.pop().is_none() {
                        return Err(CoreError::Storage(format!(
                            "symlink target '{}' escapes root",
                            target.display()
                        )));
                    }
                }
                Component::Prefix(_) => {
                    return Err(CoreError::Storage(format!(
                        "symlink target '{}' uses unsupported prefix",
                        target.display()
                    )));
                }
            }
        }
    } else {
        if let Some(parent) = link_rel.parent() {
            for component in parent.components() {
                if let Component::Normal(part) = component {
                    stack.push(part.to_os_string());
                }
            }
        }
        for component in target.components() {
            match component {
                Component::CurDir => {}
                Component::Normal(part) => stack.push(part.to_os_string()),
                Component::ParentDir => {
                    if stack.pop().is_none() {
                        return Err(CoreError::Storage(format!(
                            "relative symlink target '{}' from '{}' escapes root",
                            target.display(),
                            link_rel.display()
                        )));
                    }
                }
                Component::RootDir | Component::Prefix(_) => {
                    return Err(CoreError::Storage(format!(
                        "invalid symlink target '{}'",
                        target.display()
                    )));
                }
            }
        }
    }

    let mut resolved = canonical_root.to_path_buf();
    for part in stack {
        resolved.push(part);
    }
    if !resolved.starts_with(canonical_root) {
        return Err(CoreError::Storage(format!(
            "symlink target '{}' escapes root '{}'",
            target.display(),
            canonical_root.display()
        )));
    }
    Ok(())
}

/// Safely unpacks a gzip-compressed (or plain tar) OCI layer into `dest_dir`.
///
/// Rejects path traversal (`..`), absolute paths, symlink-ancestor traversal,
/// escaping symlinks/hardlinks, malformed whiteouts, special device/FIFO nodes,
/// and oversized archives while applying OCI whiteouts across stacked layers.
pub fn unpack_oci_layer_safely(layer_bytes: &[u8], dest_dir: &Path) -> Result<(), CoreError> {
    fs::create_dir_all(dest_dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed creating layer destination '{}': {err}",
            dest_dir.display()
        ))
    })?;
    let canonical_root = fs::canonicalize(dest_dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed canonicalizing layer destination '{}': {err}",
            dest_dir.display()
        ))
    })?;

    let is_gzip = layer_bytes.len() >= 2 && layer_bytes[0] == 0x1f && layer_bytes[1] == 0x8b;
    if is_gzip {
        let decoder = GzDecoder::new(layer_bytes);
        unpack_tar_reader(decoder, &canonical_root)
    } else {
        unpack_tar_reader(layer_bytes, &canonical_root)
    }
}

fn unpack_tar_reader<R: Read>(reader: R, canonical_root: &Path) -> Result<(), CoreError> {
    let mut archive = Archive::new(reader);
    let entries = archive
        .entries()
        .map_err(|err| CoreError::Storage(format!("failed reading tar entries: {err}")))?;

    let mut entry_count: usize = 0;
    let mut total_extracted: u64 = 0;

    for entry_res in entries {
        entry_count = entry_count.saturating_add(1);
        if entry_count > MAX_LAYER_ENTRIES {
            return Err(CoreError::Storage(format!(
                "OCI layer exceeds maximum entry count ({MAX_LAYER_ENTRIES})"
            )));
        }

        let mut entry =
            entry_res.map_err(|err| CoreError::Storage(format!("corrupt tar entry: {err}")))?;
        let raw_path = entry
            .path()
            .map_err(|err| CoreError::Storage(format!("invalid tar entry path: {err}")))?
            .into_owned();
        let rel_path = sanitize_relative_path(&raw_path)?;
        if rel_path.as_os_str().is_empty() {
            continue;
        }

        // Handle OCI whiteouts before writing files.
        if let Some(name) = rel_path.file_name().and_then(|n| n.to_str()) {
            if name == OPAQUE_WHITEOUT {
                let parent_rel = rel_path.parent().unwrap_or_else(|| Path::new(""));
                let parent_dir = ensure_ancestors_within_root(canonical_root, parent_rel)?;
                if parent_dir.is_dir()
                    && !fs::symlink_metadata(&parent_dir)
                        .map(|m| m.file_type().is_symlink())
                        .unwrap_or(true)
                {
                    clear_dir_contents(&parent_dir)?;
                }
                continue;
            }
            if let Some(target_name) = name.strip_prefix(WHITEOUT_PREFIX) {
                if target_name.is_empty() || target_name == "." || target_name == ".." {
                    return Err(CoreError::Storage(format!(
                        "malformed OCI whiteout entry '{}' rejected",
                        rel_path.display()
                    )));
                }
                let parent_rel = rel_path.parent().unwrap_or_else(|| Path::new(""));
                let target_rel = parent_rel.join(target_name);
                let target_path = ensure_ancestors_within_root(canonical_root, &target_rel)?;
                if target_path == canonical_root {
                    return Err(CoreError::Storage(
                        "OCI whiteout attempted to delete extraction root".into(),
                    ));
                }
                remove_path_if_exists(&target_path)?;
                continue;
            }
        }

        let entry_type = entry.header().entry_type();
        let entry_size = entry.header().size().unwrap_or(0);
        if entry_size > MAX_ENTRY_BYTES {
            return Err(CoreError::Storage(format!(
                "tar entry '{}' exceeds max size ({MAX_ENTRY_BYTES} bytes)",
                rel_path.display()
            )));
        }

        let dest_path = ensure_ancestors_within_root(canonical_root, &rel_path)?;
        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                CoreError::Storage(format!(
                    "failed creating parent directory '{}': {err}",
                    parent.display()
                ))
            })?;
            let canonical_parent = fs::canonicalize(parent).map_err(|err| {
                CoreError::Storage(format!(
                    "failed canonicalizing parent '{}': {err}",
                    parent.display()
                ))
            })?;
            if !canonical_parent.starts_with(canonical_root) {
                return Err(CoreError::Storage(format!(
                    "parent directory '{}' escapes root",
                    parent.display()
                )));
            }
        }

        match entry_type {
            EntryType::Directory => {
                // Never follow an existing symlink at `dest_path` when creating a directory.
                if let Ok(meta) = fs::symlink_metadata(&dest_path) {
                    if !meta.file_type().is_dir() {
                        remove_path_if_exists(&dest_path)?;
                    }
                }
                fs::create_dir_all(&dest_path).map_err(|err| {
                    CoreError::Storage(format!(
                        "failed creating directory '{}': {err}",
                        dest_path.display()
                    ))
                })?;
            }
            EntryType::Regular | EntryType::Continuous => {
                remove_path_if_exists(&dest_path)?;
                let mut out = File::create(&dest_path).map_err(|err| {
                    CoreError::Storage(format!(
                        "failed creating file '{}': {err}",
                        dest_path.display()
                    ))
                })?;
                let remaining = MAX_LAYER_EXTRACTED_BYTES.saturating_sub(total_extracted);
                let cap = MAX_ENTRY_BYTES.min(remaining);
                let copied = io::copy(&mut (&mut entry).take(cap.saturating_add(1)), &mut out)
                    .map_err(|err| {
                        CoreError::Storage(format!(
                            "failed extracting file '{}': {err}",
                            dest_path.display()
                        ))
                    })?;
                if copied > cap {
                    let _ = fs::remove_file(&dest_path);
                    return Err(CoreError::Storage(format!(
                        "extracted entry '{}' exceeded layer or entry size limit",
                        rel_path.display()
                    )));
                }
                total_extracted = total_extracted.saturating_add(copied);
                #[cfg(unix)]
                if let Ok(mode) = entry.header().mode() {
                    use std::os::unix::fs::PermissionsExt;
                    // Strip setuid/setgid/sticky bits for safety on host extraction.
                    let safe_mode = mode & 0o0777;
                    let _ = fs::set_permissions(&dest_path, fs::Permissions::from_mode(safe_mode));
                }
            }
            EntryType::Symlink => {
                let link_target = entry
                    .link_name()
                    .map_err(|err| CoreError::Storage(format!("invalid symlink target: {err}")))?
                    .ok_or_else(|| {
                        CoreError::Storage(format!(
                            "symlink entry '{}' is missing link target",
                            rel_path.display()
                        ))
                    })?
                    .into_owned();
                validate_oci_symlink_target(canonical_root, &rel_path, &link_target)?;
                remove_path_if_exists(&dest_path)?;
                #[cfg(unix)]
                {
                    std::os::unix::fs::symlink(&link_target, &dest_path).map_err(|err| {
                        CoreError::Storage(format!(
                            "failed creating symlink '{}': {err}",
                            dest_path.display()
                        ))
                    })?;
                }
            }
            EntryType::Link => {
                let link_target = entry
                    .link_name()
                    .map_err(|err| CoreError::Storage(format!("invalid hardlink target: {err}")))?
                    .ok_or_else(|| {
                        CoreError::Storage(format!(
                            "hardlink entry '{}' is missing link target",
                            rel_path.display()
                        ))
                    })?
                    .into_owned();
                let target_rel = sanitize_relative_path(&link_target)?;
                let target_abs = ensure_ancestors_within_root(canonical_root, &target_rel)?;
                if fs::symlink_metadata(&target_abs)
                    .map(|m| m.file_type().is_symlink())
                    .unwrap_or(false)
                {
                    return Err(CoreError::Storage(format!(
                        "hardlink target '{}' must not be a symlink",
                        target_rel.display()
                    )));
                }
                remove_path_if_exists(&dest_path)?;
                fs::hard_link(&target_abs, &dest_path).map_err(|err| {
                    CoreError::Storage(format!(
                        "failed creating hardlink '{}' -> '{}': {err}",
                        dest_path.display(),
                        target_abs.display()
                    ))
                })?;
            }
            EntryType::Block | EntryType::Char | EntryType::Fifo => {
                return Err(CoreError::Storage(format!(
                    "unsafe special file type ({entry_type:?}) rejected for '{}'",
                    rel_path.display()
                )));
            }
            EntryType::XGlobalHeader
            | EntryType::XHeader
            | EntryType::GNULongName
            | EntryType::GNULongLink => {}
            other => {
                return Err(CoreError::Storage(format!(
                    "unsupported tar entry type ({other:?}) for '{}'",
                    rel_path.display()
                )));
            }
        }
    }

    Ok(())
}

pub(crate) fn remove_path_if_exists(path: &Path) -> Result<(), CoreError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => if meta.file_type().is_dir() {
            fs::remove_dir_all(path)
        } else {
            fs::remove_file(path)
        }
        .map_err(|err| CoreError::Storage(format!("failed removing '{}': {err}", path.display()))),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(CoreError::Storage(format!(
            "failed inspecting '{}': {err}",
            path.display()
        ))),
    }
}

fn clear_dir_contents(dir: &Path) -> Result<(), CoreError> {
    let entries = fs::read_dir(dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed listing directory '{}': {err}",
            dir.display()
        ))
    })?;
    for entry_res in entries {
        let entry = entry_res
            .map_err(|err| CoreError::Storage(format!("failed reading directory entry: {err}")))?;
        remove_path_if_exists(&entry.path())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::*;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn make_temp(prefix: &str) -> Result<TempDir, io::Error> {
        let dir = std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir)?;
        Ok(TempDir(dir))
    }

    fn build_tar_gz(configure: impl FnOnce(&mut tar::Builder<GzEncoder<Vec<u8>>>)) -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        configure(&mut builder);
        let encoder = builder.into_inner().unwrap_or_else(|_| unreachable!());
        encoder.finish().unwrap_or_else(|_| unreachable!())
    }

    #[test]
    fn rejects_parent_traversal_and_absolute_paths() {
        assert!(sanitize_relative_path(Path::new("../escape")).is_err());
        assert!(sanitize_relative_path(Path::new("a/../../escape")).is_err());
        assert!(sanitize_relative_path(Path::new("/etc/passwd")).is_err());
        assert!(sanitize_relative_path(Path::new("usr/bin/fleet")).is_ok());
    }

    #[test]
    fn rejects_escaping_symlink_in_tar_layer() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = make_temp("fleet-safe-path")?;

        let archive = build_tar_gz(|b| {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(EntryType::Symlink);
            header.set_size(0);
            header.set_cksum();
            let _ = b.append_link(&mut header, "bin/evil", "../../etc/passwd");
        });

        assert!(unpack_oci_layer_safely(&archive, &tmp.0).is_err());
        Ok(())
    }

    #[test]
    fn rejects_multi_layer_symlink_traversal_onto_host() -> Result<(), Box<dyn std::error::Error>> {
        let rootfs = make_temp("fleet-safe-multi")?;
        let victim = make_temp("fleet-safe-victim")?;

        let layer1 = build_tar_gz(|b| {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(EntryType::Symlink);
            header.set_size(0);
            header.set_cksum();
            let _ = b.append_link(&mut header, "etc", &victim.0);
        });
        let layer2 = build_tar_gz(|b| {
            let data = b"pwned";
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            let _ = b.append_data(&mut header, "etc/pwned", &data[..]);
        });

        unpack_oci_layer_safely(&layer1, &rootfs.0)?;
        assert!(unpack_oci_layer_safely(&layer2, &rootfs.0).is_err());
        assert!(!victim.0.join("pwned").exists());
        Ok(())
    }

    #[test]
    fn replaces_symlink_leaf_without_following_host_target()
    -> Result<(), Box<dyn std::error::Error>> {
        let rootfs = make_temp("fleet-safe-replace")?;
        let victim_dir = make_temp("fleet-safe-victim-file")?;
        let victim_file = victim_dir.0.join("secret.txt");
        fs::write(&victim_file, b"original")?;

        let layer1 = build_tar_gz(|b| {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(EntryType::Symlink);
            header.set_size(0);
            header.set_cksum();
            let _ = b.append_link(&mut header, "foo", &victim_file);
        });
        let layer2 = build_tar_gz(|b| {
            let data = b"overwritten";
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            let _ = b.append_data(&mut header, "foo", &data[..]);
        });

        unpack_oci_layer_safely(&layer1, &rootfs.0)?;
        unpack_oci_layer_safely(&layer2, &rootfs.0)?;
        assert_eq!(fs::read(&victim_file)?, b"original");
        assert_eq!(fs::read(rootfs.0.join("foo"))?, b"overwritten");
        Ok(())
    }

    #[test]
    fn rejects_malformed_root_deleting_whiteouts() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = make_temp("fleet-safe-wh")?;
        for bad in [".wh.", ".wh..", "etc/.wh."] {
            let archive = build_tar_gz(|b| {
                let mut wh = tar::Header::new_gnu();
                wh.set_size(0);
                wh.set_cksum();
                let _ = b.append_data(&mut wh, bad, io::empty());
            });
            assert!(
                unpack_oci_layer_safely(&archive, &tmp.0).is_err(),
                "expected rejection for whiteout '{bad}'"
            );
            assert!(tmp.0.exists(), "extraction root must never be deleted");
        }
        Ok(())
    }

    #[test]
    fn rejects_device_nodes_in_tar_layer() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = make_temp("fleet-safe-dev")?;

        let archive = build_tar_gz(|b| {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(EntryType::Fifo);
            header.set_size(0);
            header.set_cksum();
            let _ = b.append_data(&mut header, "dev/pipe", io::empty());
        });

        assert!(unpack_oci_layer_safely(&archive, &tmp.0).is_err());
        Ok(())
    }

    #[test]
    fn unpacks_valid_layer_and_applies_whiteout() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = make_temp("fleet-safe-ok")?;

        let layer1 = build_tar_gz(|b| {
            let data = b"hello";
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            let _ = b.append_data(&mut header, "etc/remove_me", &data[..]);

            let mut h2 = tar::Header::new_gnu();
            h2.set_size(data.len() as u64);
            h2.set_mode(0o644);
            h2.set_cksum();
            let _ = b.append_data(&mut h2, "etc/keep_me", &data[..]);
        });

        let layer2 = build_tar_gz(|b| {
            let mut wh = tar::Header::new_gnu();
            wh.set_size(0);
            wh.set_cksum();
            let _ = b.append_data(&mut wh, "etc/.wh.remove_me", io::empty());
        });

        unpack_oci_layer_safely(&layer1, &tmp.0)?;
        assert!(tmp.0.join("etc/remove_me").exists());
        unpack_oci_layer_safely(&layer2, &tmp.0)?;
        assert!(!tmp.0.join("etc/remove_me").exists());
        assert!(tmp.0.join("etc/keep_me").exists());
        Ok(())
    }
}
