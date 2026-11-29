use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use fleet_core::{CoreError, ResourceLimits, SandboxConfig, SandboxSource, VmDriver};
use fleet_engine::FleetEngine;
use fleet_proto::{ExecRequest, OwnerId, SandboxId, WorkspaceId};
use fleet_vmm::{MockVmDriver, ShimDriverConfig, ShimVmDriver};
use serde::Serialize;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliDriver {
    Mock,
    Shim,
}

#[derive(Debug, Parser)]
#[command(
    name = "fleet",
    version,
    about = "Fast microVM sandbox runtime for local and cloud coding agents"
)]
struct Cli {
    /// Emit structured JSON output for agent and script consumption.
    #[arg(long, global = true)]
    json: bool,

    /// VMM driver backend to use.
    #[arg(long, global = true, value_enum, default_value_t = CliDriver::Mock, env = "FLEET_DRIVER")]
    driver: CliDriver,

    /// Path to the `fleet-shim` binary (used when `--driver shim`).
    #[arg(long, global = true, env = "FLEET_SHIM_BIN")]
    shim_bin: Option<PathBuf>,

    /// Runtime directory for per-VM shim Unix control sockets.
    #[arg(long, global = true, env = "FLEET_RUN_DIR")]
    run_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show runtime and active VMM driver capabilities.
    Info,

    /// Create an ephemeral sandbox, run a command, and tear the sandbox down cleanly.
    Run {
        #[arg(long, default_value = "ghcr.io/fleet/dev:latest")]
        image: String,

        #[arg(long)]
        id: Option<SandboxId>,

        #[arg(long, default_value = "default")]
        workspace: WorkspaceId,

        /// Sandbox owner identifier (defaults to sanitized `$USER` or `local`).
        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long, default_value_t = 2)]
        cpu: u8,

        #[arg(long, default_value_t = 512)]
        mem: u32,

        #[arg(long)]
        cwd: Option<String>,

        /// Environment variables in KEY=VALUE format (repeatable).
        #[arg(long = "env", value_parser = parse_env_pair)]
        env_vars: Vec<(String, String)>,

        #[arg(long)]
        timeout_ms: Option<u64>,

        /// Command and arguments to execute inside the sandbox.
        #[arg(required = true, last = true)]
        cmd: Vec<String>,
    },
}

#[derive(Debug, Serialize)]
struct InfoOutput {
    version: &'static str,
    driver: &'static str,
    capabilities: fleet_core::VmCapabilities,
}

#[derive(Debug, Serialize)]
struct RunOutput {
    sandbox_id: SandboxId,
    driver: String,
    exit_code: i32,
    duration_ms: u64,
    timed_out: bool,
    stdout: String,
    stderr: String,
}

#[derive(Debug, Serialize)]
struct ErrorOutput {
    error: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let json_mode = cli.json;

    match run_cli(cli).await {
        Ok(code) => code,
        Err(err) => {
            if json_mode {
                let payload = ErrorOutput {
                    error: err.to_string(),
                };
                if let Ok(text) = serde_json::to_string(&payload) {
                    eprintln!("{text}");
                } else {
                    eprintln!("{{\"error\":\"internal serialization failure\"}}");
                }
            } else {
                eprintln!("error: {err}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run_cli(cli: Cli) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let engine = build_engine(cli.driver, cli.shim_bin, cli.run_dir)?;

    match cli.command {
        Command::Info => {
            let info = InfoOutput {
                version: env!("CARGO_PKG_VERSION"),
                driver: engine.driver_name(),
                capabilities: engine.driver_capabilities(),
            };
            if cli.json {
                println!("{}", serde_json::to_string(&info)?);
            } else {
                println!("fleet {} (driver: {})", info.version, info.driver);
                println!(
                    "capabilities: disk_snapshot={} live_memory_snapshot={} warm_pool={}",
                    info.capabilities.disk_snapshot,
                    info.capabilities.live_memory_snapshot,
                    info.capabilities.warm_pool
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Run {
            image,
            id,
            workspace,
            owner,
            cpu,
            mem,
            cwd,
            env_vars,
            timeout_ms,
            cmd,
        } => {
            let owner = match owner {
                Some(explicit) => explicit,
                None => default_owner_id()?,
            };
            let sandbox_id = match id {
                Some(id) => id,
                None => generate_sandbox_id()?,
            };
            let mut config = SandboxConfig::new(
                sandbox_id,
                workspace,
                owner.clone(),
                SandboxSource::Image { reference: image },
            );
            config.limits = ResourceLimits {
                vcpus: cpu,
                memory_mib: mem,
                ..ResourceLimits::default()
            };

            let record = engine.create(config).await?;
            let exec_req = build_exec_request(cmd, cwd, env_vars, timeout_ms);

            let exec_outcome = tokio::select! {
                res = engine.exec(&record.id, Some(&owner), exec_req) => Some(res),
                _ = tokio::signal::ctrl_c() => None,
            };

            if let Err(teardown_err) = engine.destroy(&record.id, Some(&owner), true).await {
                eprintln!(
                    "warning: failed to destroy ephemeral sandbox '{}': {teardown_err}",
                    record.id
                );
            }

            let Some(exec_result) = exec_outcome else {
                return Ok(ExitCode::from(130));
            };
            let outcome = exec_result?;
            render_run_outcome(cli.json, record.id, record.driver, &outcome)?;
            Ok(exit_code_from_i32(outcome.exit_code))
        }
    }
}

fn build_engine(
    driver: CliDriver,
    shim_bin: Option<PathBuf>,
    run_dir: Option<PathBuf>,
) -> Result<FleetEngine, CoreError> {
    let vm_driver: Arc<dyn VmDriver> = match driver {
        CliDriver::Mock => Arc::new(MockVmDriver::new()),
        CliDriver::Shim => {
            let binary = resolve_shim_binary(shim_bin)?;
            let dir = run_dir.unwrap_or_else(default_run_dir);
            Arc::new(ShimVmDriver::new(ShimDriverConfig::new(
                binary, dir, "mock",
            )))
        }
    };
    Ok(FleetEngine::new(vm_driver))
}

/// Picks a short, user-scoped runtime directory that fits well under macOS's 104-byte `sun_path` cap.
fn default_run_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
        let candidate = PathBuf::from(xdg).join("fleet");
        if candidate.as_os_str().len() <= 64 {
            return candidate;
        }
    }
    let user_slug = sanitize_id_fragment(&std::env::var("USER").unwrap_or_default());
    let suffix = if user_slug.is_empty() {
        "local".to_string()
    } else {
        user_slug
    };
    PathBuf::from(format!("/tmp/fleet-{suffix}"))
}

fn default_owner_id() -> Result<OwnerId, CoreError> {
    let sanitized = sanitize_id_fragment(&std::env::var("USER").unwrap_or_default());
    let candidate = if sanitized.is_empty() {
        "local".to_string()
    } else {
        sanitized
    };
    Ok(OwnerId::new(candidate)?)
}

fn sanitize_id_fragment(raw: &str) -> String {
    let mapped: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = mapped.trim_start_matches(|c: char| !c.is_ascii_alphanumeric());
    trimmed.chars().take(32).collect()
}

fn resolve_shim_binary(explicit: Option<PathBuf>) -> Result<PathBuf, CoreError> {
    if let Some(path) = explicit {
        return Ok(path);
    }
    let current = std::env::current_exe()
        .map_err(|err| CoreError::Driver(format!("unable to locate current executable: {err}")))?;
    let sibling = current
        .parent()
        .map(|dir| dir.join("fleet-shim"))
        .unwrap_or_else(|| PathBuf::from("fleet-shim"));
    Ok(sibling)
}

fn generate_sandbox_id() -> Result<SandboxId, CoreError> {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    Ok(SandboxId::new(format!("sbx-{}", &raw[..12]))?)
}

fn build_exec_request(
    cmd: Vec<String>,
    cwd: Option<String>,
    env_vars: Vec<(String, String)>,
    timeout_ms: Option<u64>,
) -> ExecRequest {
    let mut req = ExecRequest::new(cmd);
    req.cwd = cwd;
    req.env = env_vars.into_iter().collect::<BTreeMap<_, _>>();
    req.timeout_ms = timeout_ms;
    req
}

fn render_run_outcome(
    json: bool,
    sandbox_id: SandboxId,
    driver: String,
    outcome: &fleet_core::ExecOutcome,
) -> Result<(), Box<dyn std::error::Error>> {
    if json {
        let payload = RunOutput {
            sandbox_id,
            driver,
            exit_code: outcome.exit_code,
            duration_ms: outcome.duration_ms,
            timed_out: outcome.timed_out,
            stdout: String::from_utf8_lossy(&outcome.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&outcome.stderr).into_owned(),
        };
        println!("{}", serde_json::to_string(&payload)?);
    } else {
        let mut stdout = std::io::stdout().lock();
        stdout.write_all(&outcome.stdout)?;
        let mut stderr = std::io::stderr().lock();
        stderr.write_all(&outcome.stderr)?;
    }
    Ok(())
}

fn exit_code_from_i32(code: i32) -> ExitCode {
    u8::try_from(code).map_or(ExitCode::FAILURE, ExitCode::from)
}

fn parse_env_pair(raw: &str) -> Result<(String, String), String> {
    let Some((k, v)) = raw.split_once('=') else {
        return Err(format!("expected KEY=VALUE, got '{raw}'"));
    };
    if k.is_empty() {
        return Err("environment variable key must not be empty".into());
    }
    Ok((k.to_string(), v.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_dotted_usernames_for_owner_id() -> Result<(), Box<dyn std::error::Error>> {
        let cleaned = sanitize_id_fragment("alice.smith");
        assert_eq!(cleaned, "alice-smith");
        let owner = OwnerId::new(cleaned)?;
        assert_eq!(owner.as_str(), "alice-smith");
        Ok(())
    }
}
