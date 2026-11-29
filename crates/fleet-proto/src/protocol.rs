use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::SandboxId;

/// Current wire protocol version negotiated during the initial handshake.
pub const PROTOCOL_VERSION: u16 = 1;

/// Maximum permitted length of a single framed payload (4 MiB).
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Maximum file payload bytes for a single `FsRead`/`FsWrite` RPC (512 KiB, fitting safely within `MAX_FRAME_BYTES`).
pub const MAX_FS_PAYLOAD_BYTES: usize = 512 * 1024;

/// Maximum directory entries returned in a single `FsList` response so frames stay well below `MAX_FRAME_BYTES`.
pub const MAX_FS_LIST_ENTRIES: usize = 2_000;

/// Maximum raw byte payload for a single interactive PTY input/output frame (64 KiB).
pub const MAX_PTY_CHUNK_BYTES: usize = 64 * 1024;

/// Default terminal geometry when callers omit explicit PTY dimensions.
pub const DEFAULT_PTY_COLS: u16 = 80;
pub const DEFAULT_PTY_ROWS: u16 = 24;

/// Maximum permitted PTY grid dimension (columns or rows).
pub const MAX_PTY_DIMENSION: u16 = 1_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PtyOpenRequest {
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_pty_cols")]
    pub cols: u16,
    #[serde(default = "default_pty_rows")]
    pub rows: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub term: Option<String>,
}

const fn default_pty_cols() -> u16 {
    DEFAULT_PTY_COLS
}

const fn default_pty_rows() -> u16 {
    DEFAULT_PTY_ROWS
}

impl PtyOpenRequest {
    #[must_use]
    pub fn new_shell(cols: u16, rows: u16) -> Self {
        Self {
            command: vec!["/bin/sh".into()],
            cwd: None,
            env: BTreeMap::new(),
            cols: cols.clamp(1, MAX_PTY_DIMENSION),
            rows: rows.clamp(1, MAX_PTY_DIMENSION),
            term: Some("xterm-256color".into()),
        }
    }

    /// Normalizes geometry bounds and applies the default `/bin/sh` shell when command is empty.
    #[must_use]
    pub fn normalized(mut self) -> Self {
        if self.command.is_empty() {
            self.command.push("/bin/sh".into());
        }
        self.cols = self.cols.clamp(1, MAX_PTY_DIMENSION);
        self.rows = self.rows.clamp(1, MAX_PTY_DIMENSION);
        if self.term.as_deref().is_none_or(str::is_empty) {
            self.term = Some("xterm-256color".into());
        }
        self
    }
}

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

/// NDJSON event emitted by streaming `exec --ndjson` CLI and future SSE/WS APIs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum ExecEvent {
    Chunk { stream: OutputStream, data: String },
    Done(ExecResult),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FsEntryKind {
    File,
    Directory,
    Symlink,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsEntry {
    pub name: String,
    pub kind: FsEntryKind,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsStat {
    pub kind: FsEntryKind,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtoErrorCode {
    UnsupportedVersion,
    InvalidRequest,
    NotFound,
    ExecFailed,
    Internal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentRequest {
    Hello { protocol_version: u16 },
    Health,
    Exec(ExecRequest),
    PtyOpen(PtyOpenRequest),
    PtyInput { data: Vec<u8> },
    PtyResize { cols: u16, rows: u16 },
    PtyClose,
    FsRead { path: String },
    FsWrite { path: String, data: Vec<u8> },
    FsList { path: String },
    FsStat { path: String },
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
    PtyOpened,
    PtyOutput {
        data: Vec<u8>,
    },
    PtyExit {
        exit_code: i32,
    },
    FsReadOk {
        data: Vec<u8>,
    },
    FsWriteOk {
        bytes_written: usize,
    },
    FsListOk {
        entries: Vec<FsEntry>,
    },
    FsStatOk(FsStat),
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
    PtyOpen(PtyOpenRequest),
    PtyInput {
        data: Vec<u8>,
    },
    PtyResize {
        cols: u16,
        rows: u16,
    },
    PtyClose,
    SyncFs,
    MemorySnapshot {
        state_path: String,
        mem_path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        disk_path: Option<String>,
    },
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
    PtyOpened,
    PtyOutput {
        data: Vec<u8>,
    },
    PtyExit {
        exit_code: i32,
    },
    SyncFsOk,
    MemorySnapshotOk {
        state_bytes: u64,
        mem_bytes: u64,
    },
    StopAck,
    Error {
        code: ProtoErrorCode,
        message: String,
    },
}
