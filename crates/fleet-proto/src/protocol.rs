use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::SandboxId;

/// Current wire protocol version negotiated during the initial handshake.
pub const PROTOCOL_VERSION: u16 = 1;

/// Maximum permitted length of a single framed payload (4 MiB).
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecRequest {
    pub command: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl ExecRequest {
    #[must_use]
    pub fn new(command: Vec<String>) -> Self {
        Self {
            command,
            cwd: None,
            env: BTreeMap::new(),
            timeout_ms: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputStream {
    Stdout,
    Stderr,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecOutputChunk {
    pub stream: OutputStream,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecResult {
    pub exit_code: i32,
    pub duration_ms: u64,
    pub timed_out: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtoErrorCode {
    UnsupportedVersion,
    InvalidRequest,
    ExecFailed,
    Internal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentRequest {
    Hello { protocol_version: u16 },
    Health,
    Exec(ExecRequest),
    SyncFs,
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentResponse {
    HelloAck {
        protocol_version: u16,
        agent_version: String,
    },
    HealthOk {
        uptime_ms: u64,
    },
    ExecStream(ExecOutputChunk),
    ExecDone(ExecResult),
    SyncFsOk,
    ShutdownAck,
    Error {
        code: ProtoErrorCode,
        message: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ShimRequest {
    Status,
    Exec(ExecRequest),
    SyncFs,
    Stop,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ShimResponse {
    Status {
        sandbox_id: SandboxId,
        pid: u32,
        driver: String,
        protocol_version: u16,
    },
    ExecStream(ExecOutputChunk),
    ExecDone(ExecResult),
    SyncFsOk,
    StopAck,
    Error {
        code: ProtoErrorCode,
        message: String,
    },
}
