use std::ffi::CString;
use std::path::PathBuf;

use fleet_core::CoreError;

/// Default guest `AF_VSOCK` port for `fleet-proto` control RPC (`fleet-agent`).
pub const DEFAULT_CONTROL_VSOCK_PORT: u32 = 5000;
/// Default host `AF_VSOCK` port for guest-to-host `fleet-net` egress proxy tunneling.
pub const DEFAULT_PROXY_VSOCK_PORT: u32 = 5001;

#[derive(Debug, Clone)]
pub struct LibkrunVmSpec {
    pub vcpus: u8,
    pub memory_mib: u32,
    pub rootfs_path: PathBuf,
    pub workspace_path: Option<PathBuf>,
    pub workspace_read_only: bool,
    pub init_binary: String,
    pub init_args: Vec<String>,
    pub init_env: Vec<String>,
    pub vsock_port: u32,
    pub vsock_unix_socket: PathBuf,
    pub proxy_vsock_port: Option<u32>,
    pub proxy_vsock_unix_socket: Option<PathBuf>,
    pub console_log_path: Option<PathBuf>,
}

/// Boots and enters a hardware-isolated `libkrun` microVM with TSI disabled (`tsi_features = 0`)
/// so the guest cannot bypass host egress/SSRF mediation.
///
/// MUST only be called from a dedicated isolated `fleet-shim --enter-krun` process because
/// `krun_start_enter` takes over the calling process (ADR 0002).
pub fn enter_vm(spec: &LibkrunVmSpec) -> Result<(), CoreError> {
    let canonical_rootfs = std::fs::canonicalize(&spec.rootfs_path).map_err(|err| {
        CoreError::Driver(format!(
            "failed canonicalizing libkrun rootfs '{}': {err}",
            spec.rootfs_path.display()
        ))
    })?;
    let rootfs = path_to_cstring(&canonical_rootfs, "rootfs_path")?;
    let workspace = match &spec.workspace_path {
        Some(path) => {
            let canonical_ws = std::fs::canonicalize(path).map_err(|err| {
                CoreError::Driver(format!(
                    "failed canonicalizing libkrun workspace '{}': {err}",
                    path.display()
                ))
            })?;
            Some(path_to_cstring(&canonical_ws, "workspace_path")?)
        }
        None => None,
    };
    let init_bin = str_to_cstring(&spec.init_binary, "init_binary")?;
    let vsock_sock = path_to_cstring(&spec.vsock_unix_socket, "vsock_unix_socket")?;
    let proxy_vsock = match (spec.proxy_vsock_port, &spec.proxy_vsock_unix_socket) {
        (Some(port), Some(path)) => Some((port, path_to_cstring(path, "proxy_vsock_unix_socket")?)),
        (None, None) => None,
        _ => {
            return Err(CoreError::InvalidConfig(
                "proxy_vsock_port and proxy_vsock_unix_socket must both be set or both omitted",
            ));
        }
    };
    let console_log = match &spec.console_log_path {
        Some(path) => Some(path_to_cstring(path, "console_log_path")?),
        None => None,
    };

    let mut c_args = Vec::with_capacity(spec.init_args.len());
    for arg in &spec.init_args {
        c_args.push(str_to_cstring(arg, "init_args")?);
    }

    let mut c_env = Vec::with_capacity(spec.init_env.len());
    for entry in &spec.init_env {
        c_env.push(str_to_cstring(entry, "init_env")?);
    }

    ffi::start_vm(ffi::StartVmArgs {
        vcpus: spec.vcpus,
        memory_mib: spec.memory_mib,
        rootfs: &rootfs,
        workspace: workspace.as_ref(),
        workspace_read_only: spec.workspace_read_only,
        init_bin: &init_bin,
        args: &c_args,
        env: &c_env,
        vsock_port: spec.vsock_port,
        vsock_sock: &vsock_sock,
        proxy_vsock: proxy_vsock.as_ref().map(|(p, s)| (*p, s)),
        console_log: console_log.as_ref(),
    })
}

fn str_to_cstring(value: &str, field: &'static str) -> Result<CString, CoreError> {
    CString::new(value).map_err(|_| {
        CoreError::Driver(format!(
            "libkrun field '{field}' contains interior NUL byte"
        ))
    })
}

fn path_to_cstring(path: &std::path::Path, field: &'static str) -> Result<CString, CoreError> {
    let raw = path
        .to_str()
        .ok_or_else(|| CoreError::Driver(format!("libkrun field '{field}' is not valid UTF-8")))?;
    str_to_cstring(raw, field)
}

#[allow(unsafe_code)]
mod ffi {
    use std::ffi::{CString, c_char};
    use std::ptr;

    use fleet_core::CoreError;

    const KRUN_LOG_LEVEL_WARN: u32 = 2;
    const KRUN_TSI_NONE: u32 = 0;

    pub(super) struct StartVmArgs<'a> {
        pub vcpus: u8,
        pub memory_mib: u32,
        pub rootfs: &'a CString,
        pub workspace: Option<&'a CString>,
        pub workspace_read_only: bool,
        pub init_bin: &'a CString,
        pub args: &'a [CString],
        pub env: &'a [CString],
        pub vsock_port: u32,
        pub vsock_sock: &'a CString,
        pub proxy_vsock: Option<(u32, &'a CString)>,
        pub console_log: Option<&'a CString>,
    }

    #[link(name = "krun")]
    unsafe extern "C" {
        fn krun_set_log_level(level: u32) -> i32;
        fn krun_create_ctx() -> i32;
        fn krun_free_ctx(ctx_id: u32) -> i32;
        fn krun_set_vm_config(ctx_id: u32, num_vcpus: u8, ram_mib: u32) -> i32;
        fn krun_set_root(ctx_id: u32, root_path: *const c_char) -> i32;
        fn krun_add_virtiofs3(
            ctx_id: u32,
            c_tag: *const c_char,
            c_path: *const c_char,
            shm_size: u64,
            read_only: bool,
        ) -> i32;
        fn krun_disable_implicit_vsock(ctx_id: u32) -> i32;
        fn krun_add_vsock(ctx_id: u32, tsi_features: u32) -> i32;
        fn krun_add_vsock_port2(
            ctx_id: u32,
            port: u32,
            filepath: *const c_char,
            listen: bool,
        ) -> i32;
        fn krun_set_workdir(ctx_id: u32, workdir_path: *const c_char) -> i32;
        fn krun_set_exec(
            ctx_id: u32,
            exec_path: *const c_char,
            argv: *const *const c_char,
            envp: *const *const c_char,
        ) -> i32;
        fn krun_set_console_output(ctx_id: u32, c_filepath: *const c_char) -> i32;
        fn krun_start_enter(ctx_id: u32) -> i32;
    }

    struct CtxGuard(u32);

    impl Drop for CtxGuard {
        fn drop(&mut self) {
            // SAFETY: `self.0` was created by `krun_create_ctx` and has not been freed yet.
            unsafe {
                let _ = krun_free_ctx(self.0);
            }
        }
    }

    pub(super) fn start_vm(args: StartVmArgs<'_>) -> Result<(), CoreError> {
        // SAFETY: `krun_set_log_level` accepts a plain integer log level.
        let _ = unsafe { krun_set_log_level(KRUN_LOG_LEVEL_WARN) };

        // SAFETY: `krun_create_ctx` takes no pointers and returns a new context id or negative errno.
        let raw_ctx = unsafe { krun_create_ctx() };
        let ctx_id = u32::try_from(raw_ctx).map_err(|_| {
            CoreError::Driver(format!("krun_create_ctx failed with code {raw_ctx}"))
        })?;
        let _guard = CtxGuard(ctx_id);

        // SAFETY: `ctx_id` is a valid live libkrun context.
        check_krun("krun_set_vm_config", unsafe {
            krun_set_vm_config(ctx_id, args.vcpus, args.memory_mib)
        })?;

        // SAFETY: `rootfs` is a NUL-terminated CString alive for the duration of the call.
        check_krun("krun_set_root", unsafe {
            krun_set_root(ctx_id, args.rootfs.as_ptr())
        })?;

        if let Some(workspace_path) = args.workspace {
            let tag = CString::new("workspace")
                .map_err(|_| CoreError::Driver("invalid virtiofs tag".into()))?;
            // SAFETY: `tag` and `workspace_path` are valid NUL-terminated CStrings.
            check_krun("krun_add_virtiofs3", unsafe {
                krun_add_virtiofs3(
                    ctx_id,
                    tag.as_ptr(),
                    workspace_path.as_ptr(),
                    0,
                    args.workspace_read_only,
                )
            })?;
        }

        // CRITICAL SECURITY: Disable libkrun's implicit TSI vsock device and attach an explicit
        // vsock device with `tsi_features = 0` so the guest CANNOT hijack host AF_INET/AF_UNIX
        // sockets and bypass `fleet-net` egress/SSRF policies (ADR 0006).
        // SAFETY: `ctx_id` is a valid live libkrun context.
        check_krun("krun_disable_implicit_vsock", unsafe {
            krun_disable_implicit_vsock(ctx_id)
        })?;
        // SAFETY: `ctx_id` is a valid live libkrun context; `KRUN_TSI_NONE` disables all TSI hijacking.
        check_krun("krun_add_vsock", unsafe {
            krun_add_vsock(ctx_id, KRUN_TSI_NONE)
        })?;

        // Control plane vsock (`listen = true`: host connects to `vsock_sock`, guest listens on port).
        // SAFETY: `vsock_sock` is a valid NUL-terminated CString.
        check_krun("krun_add_vsock_port2(control)", unsafe {
            krun_add_vsock_port2(ctx_id, args.vsock_port, args.vsock_sock.as_ptr(), true)
        })?;

        // Optional egress proxy vsock (`listen = false`: guest connects to host CID=2 port, libkrun connects to `proxy_sock`).
        if let Some((proxy_port, proxy_sock)) = args.proxy_vsock {
            // SAFETY: `proxy_sock` is a valid NUL-terminated CString.
            check_krun("krun_add_vsock_port2(proxy)", unsafe {
                krun_add_vsock_port2(ctx_id, proxy_port, proxy_sock.as_ptr(), false)
            })?;
        }

        let workdir = CString::new("/").map_err(|_| CoreError::Driver("invalid workdir".into()))?;
        // SAFETY: `workdir` is a valid NUL-terminated CString.
        check_krun("krun_set_workdir", unsafe {
            krun_set_workdir(ctx_id, workdir.as_ptr())
        })?;

        let mut argv_ptrs: Vec<*const c_char> = args.args.iter().map(|s| s.as_ptr()).collect();
        argv_ptrs.push(ptr::null());

        // Pass an explicit non-NULL `envp` (even when empty: `[NULL]`) so libkrun NEVER
        // auto-collects host process environment variables into the guest.
        let mut envp_ptrs: Vec<*const c_char> = args.env.iter().map(|s| s.as_ptr()).collect();
        envp_ptrs.push(ptr::null());

        // SAFETY: `init_bin`, `argv_ptrs`, and `envp_ptrs` all reference live NUL-terminated
        // CStrings for the duration of `krun_set_exec`.
        check_krun("krun_set_exec", unsafe {
            krun_set_exec(
                ctx_id,
                args.init_bin.as_ptr(),
                argv_ptrs.as_ptr(),
                envp_ptrs.as_ptr(),
            )
        })?;

        if let Some(console_log) = args.console_log {
            // SAFETY: `console_log` is a valid NUL-terminated CString.
            check_krun("krun_set_console_output", unsafe {
                krun_set_console_output(ctx_id, console_log.as_ptr())
            })?;
        }

        // SAFETY: All required VM configuration calls succeeded on `ctx_id`.
        check_krun("krun_start_enter", unsafe { krun_start_enter(ctx_id) })
    }

    fn check_krun(op: &'static str, rc: i32) -> Result<(), CoreError> {
        if rc == 0 {
            Ok(())
        } else {
            Err(CoreError::Driver(format!("{op} failed with code {rc}")))
        }
    }
}
