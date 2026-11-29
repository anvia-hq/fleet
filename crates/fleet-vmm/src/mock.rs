use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use async_trait::async_trait;
use fleet_core::{
    CoreError, ExecChunkSink, ExecOutcome, SandboxConfig, VmCapabilities, VmDriver, VmHandle,
};
use fleet_proto::{ExecOutputChunk, ExecRequest, ExecResult, OutputStream, SandboxId};
use tokio::sync::RwLock;

pub type MockExecHandler =
    Arc<dyn Fn(&SandboxConfig, &ExecRequest) -> Result<ExecOutcome, CoreError> + Send + Sync>;

struct MockInstance {
    config: SandboxConfig,
    alive: bool,
    sync_count: u32,
}

/// Deterministic in-memory `VmDriver` for unit, engine, and CI tests without KVM/HVF.
pub struct MockVmDriver {
    instances: RwLock<HashMap<SandboxId, MockInstance>>,
    next_pid: AtomicU32,
    fail_next_start: AtomicBool,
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
    pub fn with_exec_handler(exec_handler: MockExecHandler) -> Self {
        Self {
            instances: RwLock::new(HashMap::new()),
            next_pid: AtomicU32::new(10_000),
            fail_next_start: AtomicBool::new(false),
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
            instance.alive = false;
            true
        } else {
            false
        }
    }

    pub async fn sync_count(&self, sandbox_id: &SandboxId) -> u32 {
        let guard = self.instances.read().await;
        guard.get(sandbox_id).map_or(0, |i| i.sync_count)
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
            live_memory_snapshot: false,
            warm_pool: false,
        }
    }

    async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError> {
        if self.fail_next_start.swap(false, Ordering::SeqCst) {
            return Err(CoreError::Driver("injected mock start failure".into()));
        }

        let pid = self.next_pid.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.instances.write().await;
        guard.insert(
            config.id.clone(),
            MockInstance {
                config: config.clone(),
                alive: true,
                sync_count: 0,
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

    async fn stop(&self, handle: &VmHandle) -> Result<(), CoreError> {
        let mut guard = self.instances.write().await;
        if let Some(instance) = guard.get_mut(&handle.sandbox_id) {
            instance.alive = false;
        }
        Ok(())
    }

    async fn is_alive(&self, handle: &VmHandle) -> Result<bool, CoreError> {
        let guard = self.instances.read().await;
        Ok(guard.get(&handle.sandbox_id).is_some_and(|i| i.alive))
    }
}
