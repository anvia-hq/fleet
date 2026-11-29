use std::path::PathBuf;

use tracing::info;

/// Default guest mount point for the isolated CoW workspace `virtiofs` share.
pub const GUEST_WORKSPACE_DIR: &str = "/workspace";

/// RAII guard tracking direct child PIDs owned by `handle_exec`/`run_sync_fs` so PID 1's
/// orphan zombie reaper never steals their exit status via `waitpid(-1)`.
pub struct OwnedPidGuard {
    #[cfg(target_os = "linux")]
    pid: i32,
}

impl OwnedPidGuard {
    #[must_use]
    pub fn track(pid: u32) -> Self {
        #[cfg(target_os = "linux")]
        {
            if let Ok(raw) = i32::try_from(pid) {
                linux_sys::register_owned_pid(raw);
                return Self { pid: raw };
            }
            Self { pid: 0 }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            Self {}
        }
    }
}

impl Drop for OwnedPidGuard {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        if self.pid > 0 {
            linux_sys::unregister_owned_pid(self.pid);
        }
    }
}

/// Performs guest PID 1 bootstrap inside Linux microVMs:
/// - Ensures core pseudo-filesystems (`/proc`, `/sys`, `/dev`, `/tmp`) are mounted
/// - Mounts the host `virtiofs` workspace share at `/workspace` when `workspace_tag` is set
///   (failing closed if an explicit workspace mount cannot be established)
/// - Returns `Ok(Some("/workspace"))` when mounted so exec defaults to `/workspace`
pub fn bootstrap_pid1(workspace_tag: Option<&str>) -> Result<Option<PathBuf>, String> {
    #[cfg(target_os = "linux")]
    {
        if std::process::id() == 1 {
            info!("fleet-agent initialized as guest PID 1");
            linux_sys::ensure_base_mounts();
        }
        // Ensure `/dev/pts` is mounted even when launched as PID 2 under libkrun's `/init.krun`
        // so interactive PTY allocation (`posix_openpt` / `/dev/pts/N`) always works.
        linux_sys::ensure_devpts_mount();
        if let Some(tag) = workspace_tag {
            linux_sys::mount_virtiofs(tag, GUEST_WORKSPACE_DIR).map_err(|err| {
                format!(
                    "failed mounting workspace virtiofs tag '{tag}' at '{GUEST_WORKSPACE_DIR}': {err}"
                )
            })?;
            info!(
                tag,
                target = GUEST_WORKSPACE_DIR,
                "mounted workspace virtiofs"
            );
            return Ok(Some(PathBuf::from(GUEST_WORKSPACE_DIR)));
        }
        Ok(None)
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = workspace_tag;
        info!("fleet-agent running in non-Linux host/dev mode");
        Ok(None)
    }
}

/// Spawns a background SIGCHLD orphan zombie reaper when running as Linux PID 1.
/// Uses `waitid(..., WNOWAIT)` to skip direct children owned by `OwnedPidGuard`.
pub fn spawn_zombie_reaper() {
    #[cfg(target_os = "linux")]
    {
        if std::process::id() == 1 {
            tokio::spawn(async move {
                if let Ok(mut sigchld) =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child())
                {
                    while sigchld.recv().await.is_some() {
                        linux_sys::reap_orphan_zombies();
                    }
                }
            });
        }
    }
}

/// When running as true Linux PID 1 (without an outer `/init.krun`), syncs filesystems and
/// issues `LINUX_REBOOT_CMD_POWER_OFF` so exiting `main()` does not trigger a kernel panic.
pub fn poweroff_if_pid1() {
    #[cfg(target_os = "linux")]
    {
        if std::process::id() == 1 {
            linux_sys::sync_and_poweroff();
        }
    }
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
mod linux_sys {
    use std::collections::HashSet;
    use std::ffi::CString;
    use std::fs;
    use std::io;
    use std::ptr;
    use std::sync::{Mutex, OnceLock};

    static OWNED_PIDS: OnceLock<Mutex<HashSet<i32>>> = OnceLock::new();

    fn owned_pids() -> &'static Mutex<HashSet<i32>> {
        OWNED_PIDS.get_or_init(|| Mutex::new(HashSet::new()))
    }

    pub(super) fn register_owned_pid(pid: i32) {
        if let Ok(mut guard) = owned_pids().lock() {
            guard.insert(pid);
        }
    }

    pub(super) fn unregister_owned_pid(pid: i32) {
        if let Ok(mut guard) = owned_pids().lock() {
            guard.remove(&pid);
        }
    }

    fn is_owned_pid(pid: i32) -> bool {
        owned_pids()
            .lock()
            .map(|guard| guard.contains(&pid))
            .unwrap_or(true)
    }

    pub(super) fn ensure_base_mounts() {
        let mounts = [
            ("proc", "/proc", "proc"),
            ("sysfs", "/sys", "sysfs"),
            ("devtmpfs", "/dev", "devtmpfs"),
            ("tmpfs", "/tmp", "tmpfs"),
        ];
        for (source, target, fstype) in mounts {
            let _ = fs::create_dir_all(target);
            let _ = do_mount(source, target, fstype);
        }
    }

    pub(super) fn ensure_devpts_mount() {
        let _ = fs::create_dir_all("/dev/pts");
        let _ = do_mount("devpts", "/dev/pts", "devpts");
    }

    pub(super) fn mount_virtiofs(tag: &str, target: &str) -> io::Result<()> {
        fs::create_dir_all(target)?;
        match do_mount(tag, target, "virtiofs") {
            Ok(()) => Ok(()),
            Err(err) if err.raw_os_error() == Some(libc::EBUSY) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Peeks exited children via `waitid(..., WNOHANG | WNOWAIT)` and reaps ONLY untracked
    /// orphaned processes so `tokio::process::Command` / `std::process::Command` never lose
    /// their direct child exit status to `ECHILD`.
    pub(super) fn reap_orphan_zombies() {
        for _ in 0..64 {
            // SAFETY: Zeroed `siginfo_t` is valid for `libc::waitid` output on Linux.
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            // SAFETY: Non-blocking peek (`WEXITED | WNOHANG | WNOWAIT`) inspects without reaping.
            let rc = unsafe {
                libc::waitid(
                    libc::P_ALL,
                    0,
                    &mut info,
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if rc != 0 {
                break;
            }
            // SAFETY: When `waitid` succeeds with `WEXITED`, `si_pid()` is valid.
            let pid = unsafe { info.si_pid() };
            if pid <= 0 || is_owned_pid(pid) {
                break;
            }
            let mut status: libc::c_int = 0;
            // SAFETY: `pid` is a verified untracked exited child.
            let reaped = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
            if reaped <= 0 {
                break;
            }
        }
    }

    pub(super) fn sync_and_poweroff() {
        // SAFETY: `sync()` and `reboot(RB_POWER_OFF)` are standard Linux PID 1 shutdown syscalls.
        unsafe {
            libc::sync();
            let _ = libc::reboot(libc::RB_POWER_OFF);
        }
    }

    fn do_mount(source: &str, target: &str, fstype: &str) -> io::Result<()> {
        let c_source = CString::new(source)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in mount source"))?;
        let c_target = CString::new(target)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in mount target"))?;
        let c_fstype = CString::new(fstype)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in mount fstype"))?;

        // SAFETY: All CStrings are NUL-terminated and live for the duration of `libc::mount`.
        let rc = unsafe {
            libc::mount(
                c_source.as_ptr(),
                c_target.as_ptr(),
                c_fstype.as_ptr(),
                0,
                ptr::null(),
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}
