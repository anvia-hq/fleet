//! The exclusive lock on a sandbox directory's [`SHIM_LOCK_FILE`] (ADR 0014).
//!
//! A sandbox's shim holds this `flock` for as long as its VM runs. Storage takes the same lock
//! before it deletes or rewrites anything in the directory, so it never does so under a live VM,
//! and no shim can register (and boot) while storage is working on the directory.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;

use fleet_core::{CoreError, SHIM_LOCK_FILE};

/// Held for as long as the value lives; the kernel releases the lock when it is dropped.
#[derive(Debug)]
pub struct SandboxDirLock {
    _file: File,
}

/// Takes the directory's lock without waiting. Returns `Ok(None)` when the directory does not
/// exist (there is nothing to protect), and an error when a running VM holds the lock.
pub fn lock_sandbox_dir(dir: &Path) -> Result<Option<SandboxDirLock>, CoreError> {
    let path = dir.join(SHIM_LOCK_FILE);
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(CoreError::Storage(format!(
                "failed opening sandbox lock '{}': {err}",
                path.display()
            )));
        }
    };
    match try_lock_exclusive(&file) {
        Ok(true) => Ok(Some(SandboxDirLock { _file: file })),
        Ok(false) => Err(CoreError::Storage(format!(
            "sandbox directory '{}' is in use by a running VM; stop it first",
            dir.display()
        ))),
        Err(err) => Err(CoreError::Storage(format!(
            "failed locking sandbox lock '{}': {err}",
            path.display()
        ))),
    }
}

/// Non-blocking exclusive `flock`; `Ok(false)` when another open file holds it.
#[cfg(unix)]
fn try_lock_exclusive(file: &File) -> io::Result<bool> {
    match rustix::fs::flock(file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(true),
        Err(rustix::io::Errno::WOULDBLOCK) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

#[cfg(not(unix))]
fn try_lock_exclusive(_file: &File) -> io::Result<bool> {
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_held_lock_refuses_a_second_holder_until_released() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = std::env::temp_dir().join(format!("fleet-dirlock-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;

        assert!(lock_sandbox_dir(&dir.join("missing"))?.is_none());

        let first = lock_sandbox_dir(&dir)?;
        assert!(first.is_some());
        assert!(lock_sandbox_dir(&dir).is_err());
        drop(first);
        assert!(lock_sandbox_dir(&dir)?.is_some());

        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
