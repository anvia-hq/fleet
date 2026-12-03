//! Shim self-registration in the sandbox directory (ADR 0014).
//!
//! Before it boots a VM, `fleet-shim` takes an exclusive `flock` on `<sandbox_dir>/shim.lock`
//! and writes a [`ShimRegistration`] into it. It holds the lock for its whole life, and its VM
//! child process inherits the lock's descriptor, so the lock is held exactly while the VM may
//! run, including after the engine process that spawned it died. A held lock therefore means:
//! no second VM may boot on this directory, and nobody may delete it.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use fleet_core::SHIM_LOCK_FILE;
use serde::{Deserialize, Serialize};

/// Exit status of `fleet-shim` when another VM holds its sandbox directory.
pub const SHIM_EXIT_SANDBOX_LOCKED: i32 = 75;

/// What a shim records about itself while it holds the lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShimRegistration {
    /// The shim's pid, which is also its process group id (it is spawned with `process_group(0)`).
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_socket: Option<String>,
    pub started_at_ms: u64,
}

/// Who holds a sandbox directory's lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockState {
    /// No VM is registered (or the directory does not exist).
    Free,
    /// A VM is registered. The record is `None` while a shim is still writing it.
    Held(Option<ShimRegistration>),
}

#[derive(Debug)]
pub enum RegisterError {
    /// Another VM holds the directory.
    Held,
    Io(io::Error),
}

impl std::fmt::Display for RegisterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held => f.write_str("sandbox directory is held by another running VM"),
            Self::Io(err) => write!(f, "sandbox directory registration failed: {err}"),
        }
    }
}

impl std::error::Error for RegisterError {}

#[must_use]
pub fn lock_path(sandbox_dir: &Path) -> PathBuf {
    sandbox_dir.join(SHIM_LOCK_FILE)
}

/// Takes the lock and writes `registration`. The returned file holds the lock until it (and every
/// inherited copy of its descriptor) is closed. Fails with `RegisterError::Held` without waiting
/// when another VM holds it. The directory must already exist: a shim never creates it, so a
/// directory deleted by `destroy` cannot be registered in again.
pub fn register(
    sandbox_dir: &Path,
    registration: &ShimRegistration,
) -> Result<File, RegisterError> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path(sandbox_dir))
        .map_err(RegisterError::Io)?;
    if !try_lock_exclusive(&file).map_err(RegisterError::Io)? {
        return Err(RegisterError::Held);
    }
    let body = serde_json::to_vec(registration).map_err(|err| RegisterError::Io(err.into()))?;
    file.set_len(0).map_err(RegisterError::Io)?;
    file.seek(SeekFrom::Start(0)).map_err(RegisterError::Io)?;
    file.write_all(&body).map_err(RegisterError::Io)?;
    file.sync_all().map_err(RegisterError::Io)?;
    Ok(file)
}

/// Reports whether a VM holds the directory's lock, and what it registered.
pub fn probe(sandbox_dir: &Path) -> io::Result<LockState> {
    let mut file = match OpenOptions::new()
        .read(true)
        .write(true)
        .open(lock_path(sandbox_dir))
    {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(LockState::Free),
        Err(err) => return Err(err),
    };
    if try_lock_exclusive(&file)? {
        // Taken and released again at once when `file` drops: nobody held it.
        return Ok(LockState::Free);
    }
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    Ok(LockState::Held(serde_json::from_slice(&raw).ok()))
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

/// Lets VM child processes inherit the lock descriptor, so the lock outlives the shim for as long
/// as its VM child runs (a `kill -9` of the shim alone must not free the directory).
#[cfg(unix)]
pub fn make_inheritable(file: &File) -> io::Result<()> {
    rustix::io::fcntl_setfd(file, rustix::io::FdFlags::empty()).map_err(io::Error::from)
}

#[cfg(not(unix))]
pub fn make_inheritable(_file: &File) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> Result<PathBuf, io::Error> {
        let dir = std::env::temp_dir().join(format!("fleet-reg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    #[test]
    fn one_registration_per_directory_until_released() -> Result<(), Box<dyn std::error::Error>> {
        let dir = temp_dir()?;
        assert_eq!(probe(&dir)?, LockState::Free);

        let me = ShimRegistration {
            pid: 42,
            control_socket: Some("/tmp/s.sock".into()),
            started_at_ms: 7,
        };
        let held = register(&dir, &me)?;
        assert_eq!(probe(&dir)?, LockState::Held(Some(me.clone())));
        assert!(matches!(register(&dir, &me), Err(RegisterError::Held)));

        drop(held);
        assert_eq!(probe(&dir)?, LockState::Free);
        // The registration can be taken again, and rewrites the record.
        let again = ShimRegistration { pid: 43, ..me };
        let _held = register(&dir, &again)?;
        assert_eq!(probe(&dir)?, LockState::Held(Some(again)));

        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    #[test]
    fn a_missing_directory_is_free_and_cannot_be_registered_in()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = temp_dir()?.join("gone");
        assert_eq!(probe(&dir)?, LockState::Free);
        let me = ShimRegistration {
            pid: 1,
            control_socket: None,
            started_at_ms: 0,
        };
        assert!(matches!(register(&dir, &me), Err(RegisterError::Io(_))));
        Ok(())
    }
}
