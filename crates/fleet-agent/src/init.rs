use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use tracing::info;
#[cfg(target_os = "linux")]
use tracing::warn;

/// Default guest mount point for the isolated CoW workspace `virtiofs` share.
pub const GUEST_WORKSPACE_DIR: &str = "/workspace";

/// Default `PATH` exported to guest processes when PID 1 starts without one.
pub const DEFAULT_GUEST_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

#[cfg(target_os = "linux")]
const GUEST_HOSTS_PATH: &str = "/etc/hosts";

/// Ensures `path` (normally `/etc/hosts`) maps `localhost` to `127.0.0.1`.
///
/// Exported OCI rootfs images commonly ship an empty or absent `/etc/hosts` because container
/// runtimes bind-mount it at start time. Inside microVMs where raw UDP DNS is disabled, a missing
/// loopback entry causes `getaddrinfo("localhost")` / `dns.lookup("localhost")` to fail with
/// `EAI_AGAIN`. We intentionally do not alias `localhost` to `::1` because minimal Firecracker
/// kernels often disable IPv6 on `lo`, which makes `listen("localhost")` fail with `EADDRNOTAVAIL`
/// when `getaddrinfo` prefers `::1`.
pub fn ensure_hosts_file(path: &Path) -> io::Result<()> {
    let existing = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == io::ErrorKind::NotFound => String::new(),
        Err(err) => return Err(err),
    };

    let has_ipv4 = has_host_mapping(&existing, "127.0.0.1", "localhost");
    let has_ipv6 = has_host_mapping(&existing, "::1", "ip6-localhost");
    if has_ipv4 && has_ipv6 {
        return Ok(());
    }

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut updated = existing;
    if !updated.is_empty() && !updated.ends_with('\n') {
        updated.push('\n');
    }
    if !has_ipv4 {
        updated.push_str("127.0.0.1 localhost\n");
    }
    if !has_ipv6 {
        updated.push_str("::1 ip6-localhost ip6-loopback\n");
    }

    fs::write(path, updated)
}

fn has_host_mapping(contents: &str, expected_ip: &str, expected_host: &str) -> bool {
    contents.lines().any(|line| {
        let trimmed = line.split('#').next().unwrap_or("").trim();
        let mut fields = trimmed.split_whitespace();
        let Some(ip) = fields.next() else {
            return false;
        };
        ip == expected_ip && fields.any(|host| host.eq_ignore_ascii_case(expected_host))
    })
}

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
            if let Err(err) = linux_sys::ensure_loopback_up() {
                warn!(error = %err, "failed to bring up guest loopback interface");
            }
        }
        // Ensure `/dev/pts` is mounted even when launched as PID 2 under libkrun's `/init.krun`
        // so interactive PTY allocation (`posix_openpt` / `/dev/pts/N`) always works.
        linux_sys::ensure_devpts_mount();
        if let Err(err) = ensure_hosts_file(Path::new(GUEST_HOSTS_PATH)) {
            warn!(error = %err, path = GUEST_HOSTS_PATH, "failed to populate guest /etc/hosts");
        }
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

    pub(super) fn ensure_loopback_up() -> io::Result<()> {
        // SAFETY: Standard Linux `AF_INET` datagram socket used solely for `SIOCGIFFLAGS`/`SIOCSIFFLAGS`.
        let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }

        let res = (|| {
            // SAFETY: Zero-initialized `ifreq` is valid for ioctl interface flag queries.
            let mut ifr: libc::ifreq = unsafe { std::mem::zeroed() };
            ifr.ifr_name[0] = b'l' as libc::c_char;
            ifr.ifr_name[1] = b'o' as libc::c_char;

            // SAFETY: `fd` is a valid AF_INET socket and `ifr` points to a valid `ifreq`.
            #[allow(clippy::unnecessary_cast)]
            let get_rc = unsafe { libc::ioctl(fd, libc::SIOCGIFFLAGS as libc::Ioctl, &mut ifr) };
            if get_rc < 0 {
                return Err(io::Error::last_os_error());
            }

            // SAFETY: `ifr_ifru.ifru_flags` is the active union member after `SIOCGIFFLAGS`.
            let flags = unsafe { ifr.ifr_ifru.ifru_flags };
            if (i32::from(flags) & libc::IFF_UP) != 0 {
                return Ok(());
            }

            ifr.ifr_ifru.ifru_flags =
                (i32::from(flags) | libc::IFF_UP | libc::IFF_RUNNING) as libc::c_short;

            // SAFETY: `fd` is a valid AF_INET socket and `ifr` holds updated flags for `lo`.
            #[allow(clippy::unnecessary_cast)]
            let set_rc = unsafe { libc::ioctl(fd, libc::SIOCSIFFLAGS as libc::Ioctl, &ifr) };
            if set_rc < 0 {
                return Err(io::Error::last_os_error());
            }

            Ok(())
        })();

        // SAFETY: `fd` was opened above and is closed exactly once.
        unsafe {
            libc::close(fd);
        }
        res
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_hosts_path(label: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "fleet-agent-hosts-{label}-{}-{id}",
            std::process::id()
        ))
    }

    #[test]
    fn populates_empty_and_missing_hosts_file() -> io::Result<()> {
        let missing = temp_hosts_path("missing");
        let _ = fs::remove_file(&missing);
        ensure_hosts_file(&missing)?;
        let content = fs::read_to_string(&missing)?;
        assert!(content.contains("127.0.0.1 localhost\n"));
        assert!(content.contains("::1 ip6-localhost ip6-loopback\n"));
        let _ = fs::remove_file(&missing);

        let empty = temp_hosts_path("empty");
        fs::write(&empty, "")?;
        ensure_hosts_file(&empty)?;
        let content = fs::read_to_string(&empty)?;
        assert_eq!(
            content,
            "127.0.0.1 localhost\n::1 ip6-localhost ip6-loopback\n"
        );
        let _ = fs::remove_file(&empty);
        Ok(())
    }

    #[test]
    fn preserves_existing_entries_and_is_idempotent() -> io::Result<()> {
        let path = temp_hosts_path("preserve");
        fs::write(&path, "# 127.0.0.1 localhost\n10.0.0.5 custom.internal")?;

        ensure_hosts_file(&path)?;
        let once = fs::read_to_string(&path)?;
        assert_eq!(
            once,
            "# 127.0.0.1 localhost\n10.0.0.5 custom.internal\n127.0.0.1 localhost\n::1 ip6-localhost ip6-loopback\n"
        );

        ensure_hosts_file(&path)?;
        let twice = fs::read_to_string(&path)?;
        assert_eq!(twice, once);

        let _ = fs::remove_file(&path);
        Ok(())
    }

    #[test]
    fn adds_only_missing_address_family() -> io::Result<()> {
        let path = temp_hosts_path("v4only");
        fs::write(&path, "127.0.0.1\tlocalhost.localdomain localhost\n")?;

        ensure_hosts_file(&path)?;
        let content = fs::read_to_string(&path)?;
        assert_eq!(
            content,
            "127.0.0.1\tlocalhost.localdomain localhost\n::1 ip6-localhost ip6-loopback\n"
        );

        let _ = fs::remove_file(&path);
        Ok(())
    }
}
