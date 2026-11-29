use std::ffi::CString;
use std::path::PathBuf;

use fleet_core::CoreError;

#[derive(Debug, Clone)]
pub struct LibkrunVmSpec {
    pub vcpus: u8,
    pub memory_mib: u32,
    pub rootfs_path: PathBuf,
    pub init_binary: String,
    pub init_args: Vec<String>,
    pub vsock_port: u32,
    pub vsock_unix_socket: PathBuf,
}

/// Boots and enters a `libkrun` microVM.
///
/// MUST only be called from an isolated `fleet-shim` process because
/// `krun_start_enter` takes over the calling process (ADR 0002).
pub fn enter_vm(spec: &LibkrunVmSpec) -> Result<(), CoreError> {
    let rootfs = path_to_cstring(&spec.rootfs_path, "rootfs_path")?;
    let init_bin = str_to_cstring(&spec.init_binary, "init_binary")?;
    let vsock_sock = path_to_cstring(&spec.vsock_unix_socket, "vsock_unix_socket")?;
    let mut c_args = Vec::with_capacity(spec.init_args.len());
    for arg in &spec.init_args {
        c_args.push(str_to_cstring(arg, "init_args")?);
    }

    ffi::start_vm(
        spec.vcpus,
        spec.memory_mib,
        &rootfs,
        &init_bin,
        &c_args,
        spec.vsock_port,
        &vsock_sock,
    )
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
    use std::ffi::{CString, c_char, c_int};
    use std::ptr;

    use fleet_core::CoreError;

    #[link(name = "krun")]
    unsafe extern "C" {
        fn krun_create_ctx() -> i32;
        fn krun_free_ctx(ctx_id: u32) -> i32;
        fn krun_set_vm_config(ctx_id: u32, num_vcpus: u8, ram_mib: u32) -> i32;
        fn krun_set_root(ctx_id: u32, root_path: *const c_char) -> i32;
        fn krun_set_exec(
            ctx_id: u32,
            exec_path: *const c_char,
            argv: *const *const c_char,
            envp: *const *const c_char,
        ) -> i32;
        fn krun_add_vsock_port2(
            ctx_id: u32,
            port: u32,
            filepath: *const c_char,
            listen: bool,
        ) -> i32;
        fn krun_start_enter(ctx_id: u32) -> c_int;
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

    pub(super) fn start_vm(
        vcpus: u8,
        memory_mib: u32,
        rootfs: &CString,
        init_bin: &CString,
        args: &[CString],
        vsock_port: u32,
        vsock_sock: &CString,
    ) -> Result<(), CoreError> {
        // SAFETY: `krun_create_ctx` takes no pointers and returns a new context id or negative errno.
        let raw_ctx = unsafe { krun_create_ctx() };
        let ctx_id = u32::try_from(raw_ctx).map_err(|_| {
            CoreError::Driver(format!("krun_create_ctx failed with code {raw_ctx}"))
        })?;
        let _guard = CtxGuard(ctx_id);

        // SAFETY: `ctx_id` is a valid live libkrun context.
        check_krun("krun_set_vm_config", unsafe {
            krun_set_vm_config(ctx_id, vcpus, memory_mib)
        })?;

        // SAFETY: `rootfs` is a NUL-terminated CString alive for the duration of the call.
        check_krun("krun_set_root", unsafe {
            krun_set_root(ctx_id, rootfs.as_ptr())
        })?;

        let mut argv_ptrs: Vec<*const c_char> = args.iter().map(|s| s.as_ptr()).collect();
        argv_ptrs.push(ptr::null());
        let envp_ptrs: [*const c_char; 1] = [ptr::null()];

        // SAFETY: `init_bin`, every entry of `args`, `argv_ptrs`, and `envp_ptrs` remain valid
        // and NUL-terminated for the duration of `krun_set_exec`.
        check_krun("krun_set_exec", unsafe {
            krun_set_exec(
                ctx_id,
                init_bin.as_ptr(),
                argv_ptrs.as_ptr(),
                envp_ptrs.as_ptr(),
            )
        })?;

        // SAFETY: `vsock_sock` is a valid NUL-terminated CString for the duration of the call.
        check_krun("krun_add_vsock_port2", unsafe {
            krun_add_vsock_port2(ctx_id, vsock_port, vsock_sock.as_ptr(), true)
        })?;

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
