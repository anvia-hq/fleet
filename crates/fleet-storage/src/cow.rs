use std::fs;
use std::path::Path;

use fleet_core::CoreError;
use tracing::debug;

use crate::safe_path::validate_relative_symlink_target;

/// Clones a directory tree using OS-native copy-on-write when available:
/// - macOS APFS: `clonefile(2)` with `CLONE_NOOWNERCOPY` (~1-5ms, zero extra initial disk bytes)
/// - Linux / non-APFS fallback: safe recursive file copy preserving permissions & intra-root symlinks
pub fn clone_tree(src: &Path, dst: &Path) -> Result<(), CoreError> {
    if !src.is_dir() {
        return Err(CoreError::Storage(format!(
            "source '{}' is not an existing directory",
            src.display()
        )));
    }
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            CoreError::Storage(format!(
                "failed creating parent directory '{}': {err}",
                parent.display()
            ))
        })?;
    }

    #[cfg(target_os = "macos")]
    {
        match macos_ffi::clone_path(src, dst) {
            Ok(()) => {
                debug!(src = %src.display(), dst = %dst.display(), "cloned tree via APFS clonefile");
                return Ok(());
            }
            Err(err) if is_cow_unsupported(&err) => {
                debug!(
                    src = %src.display(),
                    dst = %dst.display(),
                    error = %err,
                    "APFS clonefile unavailable on filesystem; falling back to recursive copy"
                );
            }
            Err(err) => {
                return Err(CoreError::Storage(format!(
                    "clonefile '{}' -> '{}' failed: {err}",
                    src.display(),
                    dst.display()
                )));
            }
        }
    }

    let canonical_src = fs::canonicalize(src).map_err(|err| {
        CoreError::Storage(format!(
            "failed canonicalizing source '{}': {err}",
            src.display()
        ))
    })?;
    copy_dir_recursive(&canonical_src, &canonical_src, dst)
}

/// Clones a single regular file using OS-native copy-on-write when available:
/// - macOS APFS: `clonefile(2)` (~1ms, zero initial extra disk space)
/// - Linux (Btrfs/XFS/etc.): `ioctl(FICLONE)` reflink with regular `fs::copy` fallback
pub fn clone_file(src: &Path, dst: &Path) -> Result<(), CoreError> {
    let meta = fs::symlink_metadata(src).map_err(|err| {
        CoreError::Storage(format!(
            "failed inspecting source file '{}': {err}",
            src.display()
        ))
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(CoreError::Storage(format!(
            "source '{}' must be a regular non-symlink file",
            src.display()
        )));
    }
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            CoreError::Storage(format!(
                "failed creating parent directory '{}': {err}",
                parent.display()
            ))
        })?;
    }
    if dst.exists() || fs::symlink_metadata(dst).is_ok() {
        fs::remove_file(dst).map_err(|err| {
            CoreError::Storage(format!(
                "failed removing pre-existing clone target '{}': {err}",
                dst.display()
            ))
        })?;
    }

    #[cfg(target_os = "macos")]
    {
        match macos_ffi::clone_path(src, dst) {
            Ok(()) => {
                debug!(src = %src.display(), dst = %dst.display(), "cloned file via APFS clonefile");
                return Ok(());
            }
            Err(err) if is_cow_unsupported(&err) => {
                debug!(
                    src = %src.display(),
                    dst = %dst.display(),
                    error = %err,
                    "APFS clonefile unavailable for file; falling back to copy"
                );
            }
            Err(err) => {
                return Err(CoreError::Storage(format!(
                    "clonefile '{}' -> '{}' failed: {err}",
                    src.display(),
                    dst.display()
                )));
            }
        }
    }

    #[cfg(target_os = "linux")]
    {
        if linux_ffi::reflink_file(src, dst).is_ok() {
            debug!(src = %src.display(), dst = %dst.display(), "cloned file via Linux FICLONE");
            return Ok(());
        }
    }

    fs::copy(src, dst).map_err(|err| {
        CoreError::Storage(format!(
            "failed copying '{}' -> '{}': {err}",
            src.display(),
            dst.display()
        ))
    })?;
    Ok(())
}

#[cfg(target_os = "macos")]
fn is_cow_unsupported(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(18 | 45) // EXDEV (18) or ENOTSUP (45) on macOS
    )
}

fn copy_dir_recursive(
    canonical_root: &Path,
    current_src: &Path,
    current_dst: &Path,
) -> Result<(), CoreError> {
    fs::create_dir_all(current_dst).map_err(|err| {
        CoreError::Storage(format!(
            "failed creating directory '{}': {err}",
            current_dst.display()
        ))
    })?;

    let entries = fs::read_dir(current_src).map_err(|err| {
        CoreError::Storage(format!(
            "failed reading directory '{}': {err}",
            current_src.display()
        ))
    })?;

    for entry_res in entries {
        let entry = entry_res
            .map_err(|err| CoreError::Storage(format!("failed reading directory entry: {err}")))?;
        let src_path = entry.path();
        let dst_path = current_dst.join(entry.file_name());
        let meta = fs::symlink_metadata(&src_path).map_err(|err| {
            CoreError::Storage(format!("failed inspecting '{}': {err}", src_path.display()))
        })?;

        let file_type = meta.file_type();
        if file_type.is_dir() {
            copy_dir_recursive(canonical_root, &src_path, &dst_path)?;
        } else if file_type.is_file() {
            fs::copy(&src_path, &dst_path).map_err(|err| {
                CoreError::Storage(format!(
                    "failed copying '{}' -> '{}': {err}",
                    src_path.display(),
                    dst_path.display()
                ))
            })?;
        } else if file_type.is_symlink() {
            let link_target = fs::read_link(&src_path).map_err(|err| {
                CoreError::Storage(format!(
                    "failed reading symlink '{}': {err}",
                    src_path.display()
                ))
            })?;
            let rel = src_path
                .strip_prefix(canonical_root)
                .unwrap_or(Path::new(""));
            if validate_relative_symlink_target(canonical_root, rel, &link_target).is_ok() {
                #[cfg(unix)]
                {
                    std::os::unix::fs::symlink(&link_target, &dst_path).map_err(|err| {
                        CoreError::Storage(format!(
                            "failed recreating symlink '{}': {err}",
                            dst_path.display()
                        ))
                    })?;
                }
            }
        }
        // Ignore special files (sockets/FIFOs/devices) if present in a host workspace.
    }

    Ok(())
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
mod macos_ffi {
    use std::ffi::{CString, c_char, c_int};
    use std::io;
    use std::path::Path;

    /// macOS `<sys/clonefile.h>` flag: do not copy file ownership (avoids EPERM on multi-user workspaces).
    const CLONE_NOOWNERCOPY: u32 = 0x0002;

    unsafe extern "C" {
        fn clonefile(src: *const c_char, dst: *const c_char, flags: u32) -> c_int;
    }

    pub(super) fn clone_path(src: &Path, dst: &Path) -> io::Result<()> {
        let src_c = path_to_cstring(src)?;
        let dst_c = path_to_cstring(dst)?;
        // SAFETY: Both `src_c` and `dst_c` are valid, NUL-terminated C strings alive for the call.
        let rc = unsafe { clonefile(src_c.as_ptr(), dst_c.as_ptr(), CLONE_NOOWNERCOPY) };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn path_to_cstring(path: &Path) -> io::Result<CString> {
        let raw = path.to_str().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "path is not valid UTF-8")
        })?;
        CString::new(raw)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL byte"))
    }
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
mod linux_ffi {
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    use std::path::Path;

    #[cfg(target_env = "musl")]
    type IoctlRequest = std::ffi::c_int;
    #[cfg(not(target_env = "musl"))]
    type IoctlRequest = std::ffi::c_ulong;

    /// Linux `FICLONE` ioctl request (`_IOW(0x94, 9, int)`).
    const FICLONE: IoctlRequest = 0x4004_9409 as IoctlRequest;

    unsafe extern "C" {
        fn ioctl(fd: std::ffi::c_int, request: IoctlRequest, ...) -> std::ffi::c_int;
    }

    pub(super) fn reflink_file(src: &Path, dst: &Path) -> io::Result<()> {
        let src_file = File::open(src)?;
        let dst_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dst)?;
        // SAFETY: Both descriptors are valid open files owned here. Both glibc and musl `ioctl`
        // read the variadic 3rd argument as a pointer-sized word (`void *` / `c_ulong`), so
        // widen `src_fd` to `c_ulong` to match the variadic ABI without UB on 64-bit targets.
        let src_arg = src_file.as_raw_fd() as std::ffi::c_ulong;
        let rc = unsafe { ioctl(dst_file.as_raw_fd(), FICLONE, src_arg) };
        if rc == 0 {
            Ok(())
        } else {
            let err = io::Error::last_os_error();
            drop(dst_file);
            let _ = std::fs::remove_file(dst);
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn clone_tree_isolates_mutations_from_source() -> Result<(), Box<dyn std::error::Error>> {
        let root =
            TempDir(std::env::temp_dir().join(format!("fleet-cow-{}", uuid::Uuid::new_v4())));
        let src = root.0.join("base");
        let dst = root.0.join("fork");
        fs::create_dir_all(src.join("nested"))?;
        fs::write(src.join("nested/file.txt"), b"original")?;

        clone_tree(&src, &dst)?;
        assert_eq!(fs::read(dst.join("nested/file.txt"))?, b"original");

        fs::write(dst.join("nested/file.txt"), b"mutated")?;
        assert_eq!(fs::read(src.join("nested/file.txt"))?, b"original");
        Ok(())
    }
}
