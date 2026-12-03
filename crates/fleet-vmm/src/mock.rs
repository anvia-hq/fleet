use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use async_trait::async_trait;
use fleet_core::{
    BackendAbiVersion, CoreError, ExecChunkSink, ExecOutcome, MemoryRestoreSpec, MemorySnapshotRef,
    PtyOutputEvent, PtyReader, PtySession, PtyWriter, SandboxConfig, VmCapabilities, VmDriver,
    VmHandle,
};
use fleet_proto::{
    ExecOutputChunk, ExecRequest, ExecResult, MAX_PTY_DIMENSION, OutputStream, PtyOpenRequest,
    SandboxId,
};
use tokio::sync::{RwLock, mpsc};

use crate::registration::{RegisterError, ShimRegistration, register};

pub type MockExecHandler =
    Arc<dyn Fn(&SandboxConfig, &ExecRequest) -> Result<ExecOutcome, CoreError> + Send + Sync>;

struct MockInstance {
    config: SandboxConfig,
    alive: bool,
    sync_count: u32,
    restored_from: Option<MemoryRestoreSpec>,
    /// The sandbox-directory lock a real shim would hold while this VM runs (ADR 0014).
    registration: Option<std::fs::File>,
}

impl MockInstance {
    fn halt(&mut self) {
        self.alive = false;
        self.registration = None;
    }

    fn sandbox_dir(&self) -> Option<&str> {
        self.config
            .launch_spec
            .as_ref()
            .and_then(|spec| spec.sandbox_dir.as_deref())
    }
}

/// Deterministic in-memory `VmDriver` for unit, engine, and CI tests without KVM/HVF.
pub struct MockVmDriver {
    instances: RwLock<HashMap<SandboxId, MockInstance>>,
    next_pid: AtomicU32,
    fail_next_start: AtomicBool,
    live_memory_snapshots: bool,
    exec_handler: MockExecHandler,
}

impl Default for MockVmDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl MockVmDriver {
    #[must_use]
    pub fn new() -> Self {
        Self::with_exec_handler(Arc::new(default_mock_exec))
    }

    #[must_use]
    pub fn with_memory_snapshots() -> Self {
        Self {
            instances: RwLock::new(HashMap::new()),
            next_pid: AtomicU32::new(10_000),
            fail_next_start: AtomicBool::new(false),
            live_memory_snapshots: true,
            exec_handler: Arc::new(default_mock_exec),
        }
    }

    #[must_use]
    pub fn with_exec_handler(exec_handler: MockExecHandler) -> Self {
        Self {
            instances: RwLock::new(HashMap::new()),
            next_pid: AtomicU32::new(10_000),
            fail_next_start: AtomicBool::new(false),
            live_memory_snapshots: false,
            exec_handler,
        }
    }

    pub fn fail_next_start(&self) {
        self.fail_next_start.store(true, Ordering::SeqCst);
    }

    /// Simulates an unexpected VM/shim crash so reconciler paths can be tested deterministically.
    pub async fn simulate_crash(&self, sandbox_id: &SandboxId) -> bool {
        let mut guard = self.instances.write().await;
        if let Some(instance) = guard.get_mut(sandbox_id) {
            // A crashed shim's process exits, so the kernel releases its directory lock.
            instance.halt();
            true
        } else {
            false
        }
    }

    pub async fn sync_count(&self, sandbox_id: &SandboxId) -> u32 {
        let guard = self.instances.read().await;
        guard.get(sandbox_id).map_or(0, |i| i.sync_count)
    }

    /// Returns the Tier 3 `MemoryRestoreSpec` used when starting `sandbox_id`, if any.
    pub async fn restored_from(&self, sandbox_id: &SandboxId) -> Option<MemoryRestoreSpec> {
        let guard = self.instances.read().await;
        guard.get(sandbox_id).and_then(|i| i.restored_from.clone())
    }
}

fn default_mock_exec(config: &SandboxConfig, req: &ExecRequest) -> Result<ExecOutcome, CoreError> {
    let Some(program) = req.command.first().map(String::as_str) else {
        return Err(CoreError::Driver("exec command must not be empty".into()));
    };
    let args = &req.command[1..];
    let (exit_code, stdout, stderr) = match program {
        "echo" => (0, format!("{}\n", args.join(" ")).into_bytes(), Vec::new()),
        "true" => (0, Vec::new(), Vec::new()),
        "false" => (1, Vec::new(), Vec::new()),
        "pwd" => {
            let dir = req.cwd.as_deref().unwrap_or("/workspace");
            (0, format!("{dir}\n").into_bytes(), Vec::new())
        }
        "env" => {
            let mut merged = config.env.clone();
            for (k, v) in &req.env {
                merged.insert(k.clone(), v.clone());
            }
            for secret in &config.secrets {
                merged.insert(secret.env_var.clone(), secret.placeholder.clone());
            }
            let out = merged
                .into_iter()
                .map(|(k, v)| format!("{k}={v}\n"))
                .collect::<String>();
            (0, out.into_bytes(), Vec::new())
        }
        other => (
            0,
            format!("mock:{other} {}\n", args.join(" "))
                .trim_end()
                .as_bytes()
                .iter()
                .copied()
                .chain(std::iter::once(b'\n'))
                .collect(),
            Vec::new(),
        ),
    };

    Ok(ExecOutcome {
        exit_code,
        stdout,
        stderr,
        duration_ms: 1,
        timed_out: false,
    })
}

#[async_trait]
impl VmDriver for MockVmDriver {
    fn name(&self) -> &'static str {
        "mock"
    }

    fn capabilities(&self) -> VmCapabilities {
        VmCapabilities {
            disk_snapshot: true,
            live_memory_snapshot: self.live_memory_snapshots,
            warm_pool: false,
        }
    }

    fn backend_abi(&self) -> BackendAbiVersion {
        BackendAbiVersion {
            driver: self.name().to_string(),
            abi: if self.live_memory_snapshots {
                format!("mock-mem-v1+proto-v{}", fleet_proto::PROTOCOL_VERSION)
            } else {
                format!("proto-v{}", fleet_proto::PROTOCOL_VERSION)
            },
        }
    }

    async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError> {
        if self.fail_next_start.swap(false, Ordering::SeqCst) {
            return Err(CoreError::Driver("injected mock start failure".into()));
        }

        let restored_from = config
            .launch_spec
            .as_ref()
            .and_then(|spec| spec.restore_memory.clone());

        let pid = self.next_pid.fetch_add(1, Ordering::Relaxed);
        // Like a real shim, register in the sandbox directory before booting, and refuse to boot
        // while another VM holds it.
        let registration = match config
            .launch_spec
            .as_ref()
            .and_then(|spec| spec.sandbox_dir.as_deref())
        {
            Some(dir) => {
                let record = ShimRegistration {
                    pid,
                    control_socket: None,
                    started_at_ms: 0,
                };
                match register(std::path::Path::new(dir), &record) {
                    Ok(file) => Some(file),
                    Err(RegisterError::Held) => {
                        return Err(CoreError::ConcurrentModification {
                            sandbox_id: config.id.clone(),
                        });
                    }
                    Err(err) => return Err(CoreError::Driver(err.to_string())),
                }
            }
            None => None,
        };
        let mut guard = self.instances.write().await;
        guard.insert(
            config.id.clone(),
            MockInstance {
                config: config.clone(),
                alive: true,
                sync_count: 0,
                restored_from,
                registration,
            },
        );

        Ok(VmHandle {
            sandbox_id: config.id.clone(),
            driver: self.name().to_string(),
            pid: Some(pid),
            control_socket: None,
        })
    }

    async fn exec(&self, handle: &VmHandle, req: &ExecRequest) -> Result<ExecOutcome, CoreError> {
        let config = {
            let guard = self.instances.read().await;
            let instance = guard
                .get(&handle.sandbox_id)
                .ok_or_else(|| CoreError::SandboxNotFound(handle.sandbox_id.clone()))?;
            if !instance.alive {
                return Err(CoreError::Driver(format!(
                    "mock sandbox '{}' is not running",
                    handle.sandbox_id
                )));
            }
            instance.config.clone()
        };
        (self.exec_handler)(&config, req)
    }

    async fn exec_stream(
        &self,
        handle: &VmHandle,
        req: &ExecRequest,
        on_chunk: ExecChunkSink,
    ) -> Result<ExecResult, CoreError> {
        let outcome = self.exec(handle, req).await?;
        if !outcome.stdout.is_empty() {
            on_chunk(ExecOutputChunk {
                stream: OutputStream::Stdout,
                data: outcome.stdout,
            });
        }
        if !outcome.stderr.is_empty() {
            on_chunk(ExecOutputChunk {
                stream: OutputStream::Stderr,
                data: outcome.stderr,
            });
        }
        Ok(ExecResult {
            exit_code: outcome.exit_code,
            duration_ms: outcome.duration_ms,
            timed_out: outcome.timed_out,
        })
    }

    async fn open_pty(
        &self,
        handle: &VmHandle,
        req: &PtyOpenRequest,
    ) -> Result<PtySession, CoreError> {
        let config = {
            let guard = self.instances.read().await;
            let instance = guard
                .get(&handle.sandbox_id)
                .ok_or_else(|| CoreError::SandboxNotFound(handle.sandbox_id.clone()))?;
            if !instance.alive {
                return Err(CoreError::Driver(format!(
                    "mock sandbox '{}' is not running",
                    handle.sandbox_id
                )));
            }
            instance.config.clone()
        };

        let normalized = req.clone().normalized();
        let (cmd_tx, cmd_rx) = mpsc::channel::<MockPtyCmd>(32);
        let (out_tx, out_rx) = mpsc::channel::<PtyOutputEvent>(32);

        tokio::spawn(run_mock_pty(config, normalized, cmd_rx, out_tx));

        Ok(PtySession {
            writer: Arc::new(MockPtyWriter { tx: cmd_tx }),
            reader: Box::new(MockPtyReader { rx: out_rx }),
        })
    }

    async fn sync_fs(&self, handle: &VmHandle) -> Result<(), CoreError> {
        let mut guard = self.instances.write().await;
        let instance = guard
            .get_mut(&handle.sandbox_id)
            .ok_or_else(|| CoreError::SandboxNotFound(handle.sandbox_id.clone()))?;
        if !instance.alive {
            return Err(CoreError::Driver(format!(
                "mock sandbox '{}' is not running",
                handle.sandbox_id
            )));
        }
        instance.sync_count = instance.sync_count.saturating_add(1);
        Ok(())
    }

    async fn snapshot_memory(
        &self,
        handle: &VmHandle,
        state_path: &str,
        mem_path: &str,
        disk_path: Option<&str>,
    ) -> Result<MemorySnapshotRef, CoreError> {
        if !self.live_memory_snapshots {
            return Err(CoreError::UnsupportedCapability(
                "mock driver was not configured with live memory snapshot support",
            ));
        }
        let guard = self.instances.read().await;
        let instance = guard
            .get(&handle.sandbox_id)
            .ok_or_else(|| CoreError::SandboxNotFound(handle.sandbox_id.clone()))?;
        if !instance.alive {
            return Err(CoreError::Driver(format!(
                "mock sandbox '{}' is not running",
                handle.sandbox_id
            )));
        }
        let state_bytes = format!(
            "mock-vmstate:id={}:vcpus={}:mem_mib={}",
            handle.sandbox_id, instance.config.limits.vcpus, instance.config.limits.memory_mib
        )
        .into_bytes();
        let mem_bytes = format!("mock-ram:id={}:pages=ok", handle.sandbox_id).into_bytes();
        let disk_bytes = format!("mock-ext4:id={}", handle.sandbox_id).into_bytes();
        drop(guard);

        tokio::fs::write(state_path, &state_bytes)
            .await
            .map_err(|err| CoreError::Driver(format!("failed writing mock vmstate: {err}")))?;
        tokio::fs::write(mem_path, &mem_bytes)
            .await
            .map_err(|err| CoreError::Driver(format!("failed writing mock mem file: {err}")))?;
        let mut total = state_bytes.len() + mem_bytes.len();
        if let Some(dp) = disk_path {
            tokio::fs::write(dp, &disk_bytes).await.map_err(|err| {
                CoreError::Driver(format!("failed writing mock disk file: {err}"))
            })?;
            total += disk_bytes.len();
        }

        Ok(MemorySnapshotRef {
            digest: String::new(),
            size_bytes: total as u64,
        })
    }

    async fn stop(&self, handle: &VmHandle) -> Result<(), CoreError> {
        let mut guard = self.instances.write().await;
        if let Some(instance) = guard.get_mut(&handle.sandbox_id) {
            instance.halt();
        }
        Ok(())
    }

    async fn is_alive(&self, handle: &VmHandle) -> Result<bool, CoreError> {
        let guard = self.instances.read().await;
        Ok(guard.get(&handle.sandbox_id).is_some_and(|i| i.alive))
    }

    async fn stop_registered(&self, sandbox_dir: &str) -> Result<(), CoreError> {
        let mut guard = self.instances.write().await;
        for instance in guard.values_mut() {
            if instance.alive && instance.sandbox_dir() == Some(sandbox_dir) {
                instance.halt();
            }
        }
        Ok(())
    }
}

enum MockPtyCmd {
    Input(Vec<u8>),
    Resize { cols: u16, rows: u16 },
    Close,
}

struct MockPtyWriter {
    tx: mpsc::Sender<MockPtyCmd>,
}

#[async_trait]
impl PtyWriter for MockPtyWriter {
    async fn write_input(&self, data: Vec<u8>) -> Result<(), CoreError> {
        self.tx
            .send(MockPtyCmd::Input(data))
            .await
            .map_err(|_| CoreError::Driver("mock PTY session closed".into()))
    }

    async fn resize(&self, cols: u16, rows: u16) -> Result<(), CoreError> {
        self.tx
            .send(MockPtyCmd::Resize { cols, rows })
            .await
            .map_err(|_| CoreError::Driver("mock PTY session closed".into()))
    }

    async fn close(&self) -> Result<(), CoreError> {
        let _ = self.tx.send(MockPtyCmd::Close).await;
        Ok(())
    }
}

struct MockPtyReader {
    rx: mpsc::Receiver<PtyOutputEvent>,
}

#[async_trait]
impl PtyReader for MockPtyReader {
    async fn next_event(&mut self) -> Result<Option<PtyOutputEvent>, CoreError> {
        Ok(self.rx.recv().await)
    }
}

async fn run_mock_pty(
    config: SandboxConfig,
    req: PtyOpenRequest,
    mut cmd_rx: mpsc::Receiver<MockPtyCmd>,
    out_tx: mpsc::Sender<PtyOutputEvent>,
) {
    let mut cols = req.cols;
    let mut rows = req.rows;
    let cwd = req.cwd.unwrap_or_else(|| "/workspace".into());
    let mut line_buf = String::new();

    while let Some(cmd) = cmd_rx.recv().await {
        match cmd {
            MockPtyCmd::Resize {
                cols: new_cols,
                rows: new_rows,
            } => {
                cols = new_cols.clamp(1, MAX_PTY_DIMENSION);
                rows = new_rows.clamp(1, MAX_PTY_DIMENSION);
            }
            MockPtyCmd::Close => {
                let _ = out_tx.send(PtyOutputEvent::Exit { exit_code: 0 }).await;
                return;
            }
            MockPtyCmd::Input(bytes) => {
                let text = String::from_utf8_lossy(&bytes);
                for ch in text.chars() {
                    if ch == '\n' || ch == '\r' {
                        let line = line_buf.trim().to_string();
                        line_buf.clear();
                        if line.is_empty() {
                            continue;
                        }
                        if line == "exit" || line.starts_with("exit ") {
                            let code = line
                                .strip_prefix("exit")
                                .and_then(|rest| rest.trim().parse::<i32>().ok())
                                .unwrap_or(0);
                            let _ = out_tx.send(PtyOutputEvent::Exit { exit_code: code }).await;
                            return;
                        }
                        let response = if line == "stty size" {
                            format!("{rows} {cols}\r\n")
                        } else if line == "pwd" {
                            format!("{cwd}\r\n")
                        } else if let Some(rest) = line.strip_prefix("echo ") {
                            format!("{rest}\r\n")
                        } else if line == "env" {
                            let mut merged = config.env.clone();
                            for (k, v) in &req.env {
                                merged.insert(k.clone(), v.clone());
                            }
                            for secret in &config.secrets {
                                merged.insert(secret.env_var.clone(), secret.placeholder.clone());
                            }
                            if let Some(term) = &req.term {
                                merged.entry("TERM".into()).or_insert_with(|| term.clone());
                            }
                            merged
                                .into_iter()
                                .map(|(k, v)| format!("{k}={v}\r\n"))
                                .collect()
                        } else {
                            format!("mock-pty:{line}\r\n")
                        };
                        if out_tx
                            .send(PtyOutputEvent::Data(response.into_bytes()))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    } else {
                        line_buf.push(ch);
                    }
                }
            }
        }
    }

    let _ = out_tx.send(PtyOutputEvent::Exit { exit_code: 0 }).await;
}
