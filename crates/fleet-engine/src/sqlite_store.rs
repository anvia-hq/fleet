use std::fs::{self, DirBuilder};
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use fleet_core::{
    BackendAbiVersion, CoreError, DiskSnapshotRef, EventKind, EventLog, MemorySnapshotRef,
    NewEvent, SandboxEvent, SandboxRecord, SandboxSource, SandboxState, Snapshot, SnapshotStore,
    StoredRuntimeConfig, VmHandle, WorkspaceMountMode,
};
use fleet_proto::{OwnerId, SandboxId, SnapshotId, WorkspaceId};
use rusqlite::{Connection, ErrorCode, TransactionBehavior, params};

use crate::store::{
    LeaseChange, RowPatch, SandboxStore, StoredSandbox, apply_lease_change, apply_lifecycle_write,
    check_non_lifecycle_update, lease_editable,
};

/// Frozen v1 schema as originally shipped in Phase 2 (never mutated in place).
const SCHEMA_V1: &str = r#"
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sandboxes (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    source_json TEXT NOT NULL,
    state TEXT NOT NULL,
    driver TEXT NOT NULL,
    shim_pid INTEGER,
    control_socket TEXT,
    rootfs_path TEXT,
    workspace_path TEXT,
    workspace_mount TEXT NOT NULL DEFAULT 'cow_fork',
    workspace_fork_path TEXT,
    default_exec_timeout_ms INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    last_active_at_ms INTEGER NOT NULL,
    ttl_ms INTEGER NOT NULL,
    idle_timeout_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sandboxes_owner ON sandboxes(owner_id);
CREATE INDEX IF NOT EXISTS idx_sandboxes_state ON sandboxes(state);

CREATE TABLE IF NOT EXISTS snapshots (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    parent_id TEXT,
    disk_digest TEXT NOT NULL,
    disk_size_bytes INTEGER NOT NULL,
    workspace_digest TEXT,
    workspace_size_bytes INTEGER,
    memory_digest TEXT,
    memory_size_bytes INTEGER,
    backend_driver TEXT NOT NULL,
    backend_abi TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    FOREIGN KEY (parent_id) REFERENCES snapshots(id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS image_refs (
    reference TEXT PRIMARY KEY,
    digest TEXT NOT NULL,
    layer_count INTEGER NOT NULL,
    total_bytes INTEGER NOT NULL,
    pulled_at_ms INTEGER NOT NULL
);
"#;

/// Forward-only v2 migration adding snapshot lineage on sandboxes, transition timestamps,
/// and snapshot lookup indexes.
const SCHEMA_V2: &str = r#"
ALTER TABLE sandboxes ADD COLUMN parent_snapshot TEXT;
ALTER TABLE sandboxes ADD COLUMN state_updated_at_ms INTEGER NOT NULL DEFAULT 0;
UPDATE sandboxes SET state_updated_at_ms = last_active_at_ms WHERE state_updated_at_ms = 0;
CREATE INDEX IF NOT EXISTS idx_sandboxes_parent_snapshot ON sandboxes(parent_snapshot);
CREATE INDEX IF NOT EXISTS idx_snapshots_owner ON snapshots(owner_id);
CREATE INDEX IF NOT EXISTS idx_snapshots_parent ON snapshots(parent_id);
"#;

/// Forward-only v3 migration persisting non-secret runtime config so stopped sandboxes can be
/// started again. `idle_timeout_ms = 0` now means "idle reaping disabled".
const SCHEMA_V3: &str = r#"
ALTER TABLE sandboxes ADD COLUMN config_json TEXT;
"#;

/// Forward-only v4 migration adding the append-only activity log (ADR 0012).
const SCHEMA_V4: &str = r#"
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms INTEGER NOT NULL,
    owner_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_owner ON events(owner_id, id);
"#;

/// Forward-only v5 migration adding the lifecycle version used for compare-and-swap writes
/// (ADR 0013). Versions come from a single store-wide counter so a sandbox id that is destroyed
/// and reused never sees a version an operation on the old sandbox still holds.
const SCHEMA_V5: &str = r#"
ALTER TABLE sandboxes ADD COLUMN version INTEGER NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS lifecycle_version (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO lifecycle_version (id, value) VALUES (1, 0);
"#;

/// Most recent events kept; older rows are pruned on insert so the log cannot grow without bound.
pub const MAX_STORED_EVENTS: i64 = 5_000;

/// SQLite WAL-backed `SandboxStore` + `SnapshotStore` supporting concurrent CLI invocations
/// and crash recovery (ADR 0005).
#[derive(Clone)]
pub struct SqliteSandboxStore {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteSandboxStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CoreError> {
        let path = path.as_ref();
        ensure_safe_db_path(path)?;

        let mut conn = Connection::open(path).map_err(|err| {
            CoreError::Storage(format!(
                "failed opening SQLite database '{}': {err}",
                path.display()
            ))
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }
        configure_and_migrate(&mut conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn open_in_memory() -> Result<Self, CoreError> {
        let mut conn = Connection::open_in_memory().map_err(|err| {
            CoreError::Storage(format!("failed opening in-memory SQLite database: {err}"))
        })?;
        configure_and_migrate(&mut conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    async fn with_conn<T, F>(&self, op: F) -> Result<T, CoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, CoreError> + Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut guard = conn
                .lock()
                .map_err(|_| CoreError::Storage("SQLite connection mutex poisoned".into()))?;
            op(&mut guard)
        })
        .await
        .map_err(|err| CoreError::Storage(format!("SQLite task panicked: {err}")))?
    }
}

fn ensure_safe_db_path(path: &Path) -> Result<(), CoreError> {
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() || meta.is_dir() {
            return Err(CoreError::Storage(format!(
                "database path '{}' must not be a symlink or directory",
                path.display()
            )));
        }
    }

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            match fs::symlink_metadata(parent) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() || !meta.is_dir() {
                        return Err(CoreError::Storage(format!(
                            "database directory '{}' must be a real directory, not a symlink or file",
                            parent.display()
                        )));
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    let mut builder = DirBuilder::new();
                    builder.recursive(true);
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::DirBuilderExt;
                        builder.mode(0o700);
                    }
                    builder.create(parent).map_err(|create_err| {
                        CoreError::Storage(format!(
                            "failed creating database directory '{}': {create_err}",
                            parent.display()
                        ))
                    })?;
                }
                Err(err) => {
                    return Err(CoreError::Storage(format!(
                        "failed inspecting database directory '{}': {err}",
                        parent.display()
                    )));
                }
            }
        }
    }
    Ok(())
}

fn configure_and_migrate(conn: &mut Connection) -> Result<(), CoreError> {
    conn.execute_batch(
        "PRAGMA busy_timeout = 5000;
         PRAGMA journal_mode = WAL;
         PRAGMA foreign_keys = ON;
         PRAGMA synchronous = NORMAL;",
    )
    .map_err(|err| CoreError::Storage(format!("failed configuring SQLite pragmas: {err}")))?;

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|err| CoreError::Storage(format!("failed starting migration tx: {err}")))?;

    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
             version INTEGER PRIMARY KEY,
             applied_at_ms INTEGER NOT NULL
         );",
    )
    .map_err(|err| CoreError::Storage(format!("failed creating schema_migrations table: {err}")))?;

    let current_version: i64 = tx
        .query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |row| row.get(0),
        )
        .map_err(|err| CoreError::Storage(format!("failed querying schema_migrations: {err}")))?;

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));

    if current_version < 1 {
        tx.execute_batch(SCHEMA_V1).map_err(|err| {
            CoreError::Storage(format!("failed applying SQLite schema v1: {err}"))
        })?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (1, ?1)",
            params![now_ms],
        )
        .map_err(|err| CoreError::Storage(format!("failed recording schema v1: {err}")))?;
    }

    if current_version < 2 {
        tx.execute_batch(SCHEMA_V2).map_err(|err| {
            CoreError::Storage(format!("failed applying SQLite schema v2: {err}"))
        })?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (2, ?1)",
            params![now_ms],
        )
        .map_err(|err| CoreError::Storage(format!("failed recording schema v2: {err}")))?;
    }

    if current_version < 3 {
        tx.execute_batch(SCHEMA_V3).map_err(|err| {
            CoreError::Storage(format!("failed applying SQLite schema v3: {err}"))
        })?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (3, ?1)",
            params![now_ms],
        )
        .map_err(|err| CoreError::Storage(format!("failed recording schema v3: {err}")))?;
    }

    if current_version < 4 {
        tx.execute_batch(SCHEMA_V4).map_err(|err| {
            CoreError::Storage(format!("failed applying SQLite schema v4: {err}"))
        })?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (4, ?1)",
            params![now_ms],
        )
        .map_err(|err| CoreError::Storage(format!("failed recording schema v4: {err}")))?;
    }

    if current_version < 5 {
        tx.execute_batch(SCHEMA_V5).map_err(|err| {
            CoreError::Storage(format!("failed applying SQLite schema v5: {err}"))
        })?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (5, ?1)",
            params![now_ms],
        )
        .map_err(|err| CoreError::Storage(format!("failed recording schema v5: {err}")))?;
    }

    tx.commit()
        .map_err(|err| CoreError::Storage(format!("failed committing migration tx: {err}")))?;

    Ok(())
}

fn state_to_str(state: SandboxState) -> &'static str {
    match state {
        SandboxState::Creating => "creating",
        SandboxState::Starting => "starting",
        SandboxState::Running => "running",
        SandboxState::Snapshotting => "snapshotting",
        SandboxState::Stopping => "stopping",
        SandboxState::Stopped => "stopped",
        SandboxState::Failed => "failed",
        SandboxState::Destroyed => "destroyed",
    }
}

fn state_from_str(raw: &str) -> Result<SandboxState, CoreError> {
    match raw {
        "creating" => Ok(SandboxState::Creating),
        "starting" => Ok(SandboxState::Starting),
        "running" => Ok(SandboxState::Running),
        "snapshotting" => Ok(SandboxState::Snapshotting),
        "stopping" => Ok(SandboxState::Stopping),
        "stopped" => Ok(SandboxState::Stopped),
        "failed" => Ok(SandboxState::Failed),
        "destroyed" => Ok(SandboxState::Destroyed),
        other => Err(CoreError::Storage(format!(
            "unknown persisted sandbox state '{other}'"
        ))),
    }
}

fn mount_to_str(mode: WorkspaceMountMode) -> &'static str {
    match mode {
        WorkspaceMountMode::CowFork => "cow_fork",
        WorkspaceMountMode::ReadOnly => "read_only",
        WorkspaceMountMode::ExplicitReadWrite => "explicit_read_write",
    }
}

fn mount_from_str(raw: &str) -> Result<WorkspaceMountMode, CoreError> {
    match raw {
        "cow_fork" => Ok(WorkspaceMountMode::CowFork),
        "read_only" => Ok(WorkspaceMountMode::ReadOnly),
        "explicit_read_write" => Ok(WorkspaceMountMode::ExplicitReadWrite),
        other => Err(CoreError::Storage(format!(
            "unknown persisted workspace_mount '{other}'"
        ))),
    }
}

fn u64_to_i64(value: u64, field: &'static str) -> Result<i64, CoreError> {
    i64::try_from(value)
        .map_err(|_| CoreError::Storage(format!("field '{field}' overflows SQLite i64")))
}

fn i64_to_u64(value: i64, field: &'static str) -> Result<u64, CoreError> {
    u64::try_from(value)
        .map_err(|_| CoreError::Storage(format!("negative SQLite value in '{field}'")))
}

fn config_to_json(config: Option<&StoredRuntimeConfig>) -> Result<Option<String>, CoreError> {
    config
        .map(|cfg| {
            serde_json::to_string(cfg)
                .map_err(|e| CoreError::Storage(format!("serialize runtime config failed: {e}")))
        })
        .transpose()
}

fn row_to_stored(row: &rusqlite::Row<'_>) -> Result<StoredSandbox, CoreError> {
    let raw_id: String = row
        .get(0)
        .map_err(|e| CoreError::Storage(format!("column id: {e}")))?;
    let raw_ws: String = row
        .get(1)
        .map_err(|e| CoreError::Storage(format!("column workspace_id: {e}")))?;
    let raw_owner: String = row
        .get(2)
        .map_err(|e| CoreError::Storage(format!("column owner_id: {e}")))?;
    let source_json: String = row
        .get(3)
        .map_err(|e| CoreError::Storage(format!("column source_json: {e}")))?;
    let state_raw: String = row
        .get(4)
        .map_err(|e| CoreError::Storage(format!("column state: {e}")))?;
    let driver: String = row
        .get(5)
        .map_err(|e| CoreError::Storage(format!("column driver: {e}")))?;
    let shim_pid_i64: Option<i64> = row
        .get(6)
        .map_err(|e| CoreError::Storage(format!("column shim_pid: {e}")))?;
    let control_socket: Option<String> = row
        .get(7)
        .map_err(|e| CoreError::Storage(format!("column control_socket: {e}")))?;
    let rootfs_path: Option<String> = row
        .get(8)
        .map_err(|e| CoreError::Storage(format!("column rootfs_path: {e}")))?;
    let workspace_path: Option<String> = row
        .get(9)
        .map_err(|e| CoreError::Storage(format!("column workspace_path: {e}")))?;
    let workspace_mount_raw: String = row
        .get(10)
        .map_err(|e| CoreError::Storage(format!("column workspace_mount: {e}")))?;
    let workspace_fork_path: Option<String> = row
        .get(11)
        .map_err(|e| CoreError::Storage(format!("column workspace_fork_path: {e}")))?;
    let parent_snapshot_raw: Option<String> = row
        .get(12)
        .map_err(|e| CoreError::Storage(format!("column parent_snapshot: {e}")))?;
    let default_exec_timeout_i64: i64 = row
        .get(13)
        .map_err(|e| CoreError::Storage(format!("column default_exec_timeout_ms: {e}")))?;
    let state_updated_i64: i64 = row
        .get(14)
        .map_err(|e| CoreError::Storage(format!("column state_updated_at_ms: {e}")))?;
    let created_i64: i64 = row
        .get(15)
        .map_err(|e| CoreError::Storage(format!("column created_at_ms: {e}")))?;
    let active_i64: i64 = row
        .get(16)
        .map_err(|e| CoreError::Storage(format!("column last_active_at_ms: {e}")))?;
    let ttl_i64: i64 = row
        .get(17)
        .map_err(|e| CoreError::Storage(format!("column ttl_ms: {e}")))?;
    let idle_i64: i64 = row
        .get(18)
        .map_err(|e| CoreError::Storage(format!("column idle_timeout_ms: {e}")))?;
    let config_raw: Option<String> = row
        .get(19)
        .map_err(|e| CoreError::Storage(format!("column config_json: {e}")))?;
    let version_i64: i64 = row
        .get(20)
        .map_err(|e| CoreError::Storage(format!("column version: {e}")))?;

    let id = SandboxId::new(raw_id)?;
    let workspace_id = WorkspaceId::new(raw_ws)?;
    let owner_id = OwnerId::new(raw_owner)?;
    let source: SandboxSource = serde_json::from_str(&source_json)
        .map_err(|e| CoreError::Storage(format!("corrupt source_json: {e}")))?;
    let state = state_from_str(&state_raw)?;
    let workspace_mount = mount_from_str(&workspace_mount_raw)?;
    let parent_snapshot = match parent_snapshot_raw {
        Some(raw) => Some(SnapshotId::new(raw)?),
        None => None,
    };
    let shim_pid = match shim_pid_i64 {
        Some(v) => Some(
            u32::try_from(v)
                .map_err(|_| CoreError::Storage("invalid shim_pid in SQLite".into()))?,
        ),
        None => None,
    };

    let handle = if shim_pid.is_some() || control_socket.is_some() {
        Some(VmHandle {
            sandbox_id: id.clone(),
            driver: driver.clone(),
            pid: shim_pid,
            control_socket: control_socket.clone(),
        })
    } else {
        None
    };

    Ok(StoredSandbox {
        record: SandboxRecord {
            id,
            workspace_id,
            owner_id,
            source,
            state,
            driver,
            shim_pid,
            control_socket,
            rootfs_path,
            workspace_path,
            workspace_mount,
            workspace_fork_path,
            parent_snapshot,
            created_at_ms: i64_to_u64(created_i64, "created_at_ms")?,
            last_active_at_ms: i64_to_u64(active_i64, "last_active_at_ms")?,
            ttl_ms: i64_to_u64(ttl_i64, "ttl_ms")?,
            idle_timeout_ms: match i64_to_u64(idle_i64, "idle_timeout_ms")? {
                0 => None,
                ms => Some(ms),
            },
        },
        default_exec_timeout_ms: i64_to_u64(default_exec_timeout_i64, "default_exec_timeout_ms")?,
        state_updated_at_ms: i64_to_u64(state_updated_i64, "state_updated_at_ms")?,
        handle,
        config: config_raw
            .map(|raw| {
                serde_json::from_str::<StoredRuntimeConfig>(&raw)
                    .map_err(|e| CoreError::Storage(format!("corrupt config_json: {e}")))
            })
            .transpose()?,
        version: i64_to_u64(version_i64, "version")?,
    })
}

fn row_to_snapshot(row: &rusqlite::Row<'_>) -> Result<Snapshot, CoreError> {
    let raw_id: String = row
        .get(0)
        .map_err(|e| CoreError::Storage(format!("snapshot id: {e}")))?;
    let raw_ws: String = row
        .get(1)
        .map_err(|e| CoreError::Storage(format!("snapshot workspace_id: {e}")))?;
    let raw_owner: String = row
        .get(2)
        .map_err(|e| CoreError::Storage(format!("snapshot owner_id: {e}")))?;
    let raw_parent: Option<String> = row
        .get(3)
        .map_err(|e| CoreError::Storage(format!("snapshot parent_id: {e}")))?;
    let disk_digest: String = row
        .get(4)
        .map_err(|e| CoreError::Storage(format!("snapshot disk_digest: {e}")))?;
    let disk_size_i64: i64 = row
        .get(5)
        .map_err(|e| CoreError::Storage(format!("snapshot disk_size_bytes: {e}")))?;
    let ws_digest: Option<String> = row
        .get(6)
        .map_err(|e| CoreError::Storage(format!("snapshot workspace_digest: {e}")))?;
    let ws_size_i64: Option<i64> = row
        .get(7)
        .map_err(|e| CoreError::Storage(format!("snapshot workspace_size_bytes: {e}")))?;
    let mem_digest: Option<String> = row
        .get(8)
        .map_err(|e| CoreError::Storage(format!("snapshot memory_digest: {e}")))?;
    let mem_size_i64: Option<i64> = row
        .get(9)
        .map_err(|e| CoreError::Storage(format!("snapshot memory_size_bytes: {e}")))?;
    let backend_driver: String = row
        .get(10)
        .map_err(|e| CoreError::Storage(format!("snapshot backend_driver: {e}")))?;
    let backend_abi: String = row
        .get(11)
        .map_err(|e| CoreError::Storage(format!("snapshot backend_abi: {e}")))?;
    let created_i64: i64 = row
        .get(12)
        .map_err(|e| CoreError::Storage(format!("snapshot created_at_ms: {e}")))?;

    let workspace_disk = match (ws_digest, ws_size_i64) {
        (Some(digest), Some(size)) => Some(DiskSnapshotRef {
            digest,
            size_bytes: i64_to_u64(size, "workspace_size_bytes")?,
        }),
        _ => None,
    };
    let memory = match (mem_digest, mem_size_i64) {
        (Some(digest), Some(size)) => Some(MemorySnapshotRef {
            digest,
            size_bytes: i64_to_u64(size, "memory_size_bytes")?,
        }),
        _ => None,
    };

    Ok(Snapshot {
        id: SnapshotId::new(raw_id)?,
        workspace_id: WorkspaceId::new(raw_ws)?,
        owner_id: OwnerId::new(raw_owner)?,
        parent: match raw_parent {
            Some(p) => Some(SnapshotId::new(p)?),
            None => None,
        },
        disk: DiskSnapshotRef {
            digest: disk_digest,
            size_bytes: i64_to_u64(disk_size_i64, "disk_size_bytes")?,
        },
        workspace_disk,
        memory,
        backend_abi: BackendAbiVersion {
            driver: backend_driver,
            abi: backend_abi,
        },
        created_at_ms: i64_to_u64(created_i64, "created_at_ms")?,
    })
}

const SELECT_COLUMNS: &str = "id, workspace_id, owner_id, source_json, state, driver, \
    shim_pid, control_socket, rootfs_path, workspace_path, workspace_mount, workspace_fork_path, \
    parent_snapshot, default_exec_timeout_ms, state_updated_at_ms, created_at_ms, \
    last_active_at_ms, ttl_ms, idle_timeout_ms, config_json, version";

const SNAPSHOT_COLUMNS: &str = "id, workspace_id, owner_id, parent_id, disk_digest, \
    disk_size_bytes, workspace_digest, workspace_size_bytes, memory_digest, memory_size_bytes, \
    backend_driver, backend_abi, created_at_ms";

fn write_sandbox_row(conn: &Connection, entry: &StoredSandbox) -> Result<usize, CoreError> {
    let source_json = serde_json::to_string(&entry.record.source)
        .map_err(|e| CoreError::Storage(format!("serialize source failed: {e}")))?;
    let config_json = config_to_json(entry.config.as_ref())?;
    let changed = conn
        .execute(
            "UPDATE sandboxes SET
                        workspace_id = ?2,
                        owner_id = ?3,
                        source_json = ?4,
                        state = ?5,
                        driver = ?6,
                        shim_pid = ?7,
                        control_socket = ?8,
                        rootfs_path = ?9,
                        workspace_path = ?10,
                        workspace_mount = ?11,
                        workspace_fork_path = ?12,
                        parent_snapshot = ?13,
                        default_exec_timeout_ms = ?14,
                        state_updated_at_ms = ?15,
                        created_at_ms = ?16,
                        last_active_at_ms = ?17,
                        ttl_ms = ?18,
                        idle_timeout_ms = ?19,
                        config_json = ?20,
                        version = ?21
                     WHERE id = ?1",
            params![
                entry.record.id.as_str(),
                entry.record.workspace_id.as_str(),
                entry.record.owner_id.as_str(),
                source_json,
                state_to_str(entry.record.state),
                entry.record.driver,
                entry.record.shim_pid.map(i64::from),
                entry.record.control_socket,
                entry.record.rootfs_path,
                entry.record.workspace_path,
                mount_to_str(entry.record.workspace_mount),
                entry.record.workspace_fork_path,
                entry
                    .record
                    .parent_snapshot
                    .as_ref()
                    .map(SnapshotId::as_str),
                u64_to_i64(entry.default_exec_timeout_ms, "default_exec_timeout_ms")?,
                u64_to_i64(entry.state_updated_at_ms, "state_updated_at_ms")?,
                u64_to_i64(entry.record.created_at_ms, "created_at_ms")?,
                u64_to_i64(entry.record.last_active_at_ms, "last_active_at_ms")?,
                u64_to_i64(entry.record.ttl_ms, "ttl_ms")?,
                u64_to_i64(entry.record.idle_timeout_ms.unwrap_or(0), "idle_timeout_ms")?,
                config_json,
                u64_to_i64(entry.version, "version")?,
            ],
        )
        .map_err(|err| CoreError::Storage(format!("update sandbox failed: {err}")))?;
    Ok(changed)
}

/// Hands out the next store-wide lifecycle version; call inside the write's transaction.
fn next_version(conn: &Connection) -> Result<u64, CoreError> {
    conn.execute(
        "UPDATE lifecycle_version SET value = value + 1 WHERE id = 1",
        [],
    )
    .map_err(|e| CoreError::Storage(format!("advance lifecycle version failed: {e}")))?;
    let value: i64 = conn
        .query_row(
            "SELECT value FROM lifecycle_version WHERE id = 1",
            [],
            |row| row.get(0),
        )
        .map_err(|e| CoreError::Storage(format!("read lifecycle version failed: {e}")))?;
    i64_to_u64(value, "lifecycle_version")
}

/// One lifecycle write (`transition_if_state` / `transition_if_version`) in an immediate
/// transaction, using the same rule as the in-memory store.
fn lifecycle_write(
    conn: &mut Connection,
    id: &SandboxId,
    expected_version: Option<u64>,
    expected: SandboxState,
    next: SandboxState,
    patch: &RowPatch,
    now_ms: u64,
) -> Result<Option<StoredSandbox>, CoreError> {
    let _ = expected.transition_to(next)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| CoreError::Storage(format!("begin immediate tx failed: {e}")))?;
    let Some(mut entry) = fetch_one(&tx, id)? else {
        return Ok(None);
    };
    if !apply_lifecycle_write(&mut entry, expected_version, expected, next, patch, now_ms)? {
        return Ok(None);
    }
    entry.version = next_version(&tx)?;
    write_sandbox_row(&tx, &entry)?;
    tx.commit()
        .map_err(|e| CoreError::Storage(format!("commit tx failed: {e}")))?;
    Ok(Some(entry))
}

fn fetch_one(conn: &Connection, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
    let sql = format!("SELECT {SELECT_COLUMNS} FROM sandboxes WHERE id = ?1");
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| CoreError::Storage(format!("prepare select failed: {e}")))?;
    let mut rows = stmt
        .query(params![id.as_str()])
        .map_err(|e| CoreError::Storage(format!("query select failed: {e}")))?;
    match rows
        .next()
        .map_err(|e| CoreError::Storage(format!("row fetch failed: {e}")))?
    {
        Some(row) => Ok(Some(row_to_stored(row)?)),
        None => Ok(None),
    }
}

fn fetch_one_snapshot(conn: &Connection, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError> {
    let sql = format!("SELECT {SNAPSHOT_COLUMNS} FROM snapshots WHERE id = ?1");
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| CoreError::Storage(format!("prepare snapshot select failed: {e}")))?;
    let mut rows = stmt
        .query(params![id.as_str()])
        .map_err(|e| CoreError::Storage(format!("query snapshot select failed: {e}")))?;
    match rows
        .next()
        .map_err(|e| CoreError::Storage(format!("snapshot row fetch failed: {e}")))?
    {
        Some(row) => Ok(Some(row_to_snapshot(row)?)),
        None => Ok(None),
    }
}

#[async_trait]
impl SandboxStore for SqliteSandboxStore {
    async fn insert(&self, mut entry: StoredSandbox) -> Result<StoredSandbox, CoreError> {
        self.with_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin immediate tx failed: {e}")))?;
            entry.version = next_version(&tx)?;
            let source_json = serde_json::to_string(&entry.record.source)
                .map_err(|e| CoreError::Storage(format!("serialize source failed: {e}")))?;
            let config_json = config_to_json(entry.config.as_ref())?;
            let res = tx.execute(
                "INSERT INTO sandboxes (
                    id, workspace_id, owner_id, source_json, state, driver,
                    shim_pid, control_socket, rootfs_path, workspace_path, workspace_mount,
                    workspace_fork_path, parent_snapshot,
                    default_exec_timeout_ms, state_updated_at_ms, created_at_ms,
                    last_active_at_ms, ttl_ms, idle_timeout_ms, config_json, version
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)",
                params![
                    entry.record.id.as_str(),
                    entry.record.workspace_id.as_str(),
                    entry.record.owner_id.as_str(),
                    source_json,
                    state_to_str(entry.record.state),
                    entry.record.driver,
                    entry.record.shim_pid.map(i64::from),
                    entry.record.control_socket,
                    entry.record.rootfs_path,
                    entry.record.workspace_path,
                    mount_to_str(entry.record.workspace_mount),
                    entry.record.workspace_fork_path,
                    entry.record.parent_snapshot.as_ref().map(SnapshotId::as_str),
                    u64_to_i64(entry.default_exec_timeout_ms, "default_exec_timeout_ms")?,
                    u64_to_i64(entry.state_updated_at_ms, "state_updated_at_ms")?,
                    u64_to_i64(entry.record.created_at_ms, "created_at_ms")?,
                    u64_to_i64(entry.record.last_active_at_ms, "last_active_at_ms")?,
                    u64_to_i64(entry.record.ttl_ms, "ttl_ms")?,
                    u64_to_i64(entry.record.idle_timeout_ms.unwrap_or(0), "idle_timeout_ms")?,
                    config_json,
                    u64_to_i64(entry.version, "version")?,
                ],
            );
            match res {
                Ok(_) => {
                    tx.commit()
                        .map_err(|e| CoreError::Storage(format!("commit insert failed: {e}")))?;
                    Ok(entry)
                }
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == ErrorCode::ConstraintViolation =>
                {
                    Err(CoreError::SandboxAlreadyExists(entry.record.id))
                }
                Err(err) => Err(CoreError::Storage(format!("insert sandbox failed: {err}"))),
            }
        })
        .await
    }

    async fn get(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
        let id = id.clone();
        self.with_conn(move |conn| fetch_one(conn, &id)).await
    }

    async fn update(&self, mut entry: StoredSandbox) -> Result<(), CoreError> {
        self.with_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin immediate tx failed: {e}")))?;
            let Some(current) = fetch_one(&tx, &entry.record.id)? else {
                return Err(CoreError::SandboxNotFound(entry.record.id));
            };
            check_non_lifecycle_update(&current, &entry)?;
            entry.version = current.version;
            write_sandbox_row(&tx, &entry)?;
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit tx failed: {e}")))?;
            Ok(())
        })
        .await
    }

    async fn touch_last_active(&self, id: &SandboxId, now_ms: u64) -> Result<bool, CoreError> {
        let id = id.clone();
        self.with_conn(move |conn| {
            let now_i64 = u64_to_i64(now_ms, "last_active_at_ms")?;
            let changed = conn
                .execute(
                    "UPDATE sandboxes
                     SET last_active_at_ms = MAX(last_active_at_ms, ?1)
                     WHERE id = ?2 AND state = 'running'",
                    params![now_i64, id.as_str()],
                )
                .map_err(|err| CoreError::Storage(format!("touch_last_active failed: {err}")))?;
            Ok(changed > 0)
        })
        .await
    }

    async fn update_lease(
        &self,
        id: &SandboxId,
        change: LeaseChange,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        let id = id.clone();
        self.with_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin immediate tx failed: {e}")))?;
            let Some(mut entry) = fetch_one(&tx, &id)? else {
                return Ok(None);
            };
            if !lease_editable(entry.record.state) {
                return Ok(None);
            }
            apply_lease_change(&mut entry.record, change, now_ms);
            // A restart grants the most recently requested TTL window, not the creation one.
            if let (Some(ttl), Some(config)) = (change.ttl_from_now_ms, entry.config.as_mut()) {
                config.ttl_ms = ttl;
            }
            let config_json = config_to_json(entry.config.as_ref())?;
            tx.execute(
                "UPDATE sandboxes
                 SET ttl_ms = ?1, idle_timeout_ms = ?2, last_active_at_ms = ?3, config_json = ?4
                 WHERE id = ?5",
                params![
                    u64_to_i64(entry.record.ttl_ms, "ttl_ms")?,
                    u64_to_i64(entry.record.idle_timeout_ms.unwrap_or(0), "idle_timeout_ms")?,
                    u64_to_i64(entry.record.last_active_at_ms, "last_active_at_ms")?,
                    config_json,
                    id.as_str(),
                ],
            )
            .map_err(|e| CoreError::Storage(format!("update lease failed: {e}")))?;
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit lease update failed: {e}")))?;
            Ok(Some(entry))
        })
        .await
    }

    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
        now_ms: u64,
        clear_runtime: bool,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        let id = id.clone();
        let patch = if clear_runtime {
            RowPatch::clear_runtime()
        } else {
            RowPatch::default()
        };
        self.with_conn(move |conn| lifecycle_write(conn, &id, None, expected, next, &patch, now_ms))
            .await
    }

    async fn transition_if_version(
        &self,
        id: &SandboxId,
        expected_version: u64,
        expected: SandboxState,
        next: SandboxState,
        patch: RowPatch,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        let id = id.clone();
        self.with_conn(move |conn| {
            lifecycle_write(
                conn,
                &id,
                Some(expected_version),
                expected,
                next,
                &patch,
                now_ms,
            )
        })
        .await
    }

    async fn list(&self, owner: Option<&OwnerId>) -> Result<Vec<StoredSandbox>, CoreError> {
        let owner = owner.cloned();
        self.with_conn(move |conn| {
            let mut results = Vec::new();
            if let Some(owner_id) = owner {
                let sql = format!(
                    "SELECT {SELECT_COLUMNS} FROM sandboxes
                     WHERE owner_id = ?1
                     ORDER BY created_at_ms ASC, id ASC"
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| CoreError::Storage(format!("prepare list failed: {e}")))?;
                let mut rows = stmt
                    .query(params![owner_id.as_str()])
                    .map_err(|e| CoreError::Storage(format!("query list failed: {e}")))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| CoreError::Storage(format!("row fetch failed: {e}")))?
                {
                    results.push(row_to_stored(row)?);
                }
            } else {
                let sql = format!(
                    "SELECT {SELECT_COLUMNS} FROM sandboxes
                     ORDER BY created_at_ms ASC, id ASC"
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| CoreError::Storage(format!("prepare list failed: {e}")))?;
                let mut rows = stmt
                    .query([])
                    .map_err(|e| CoreError::Storage(format!("query list failed: {e}")))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| CoreError::Storage(format!("row fetch failed: {e}")))?
                {
                    results.push(row_to_stored(row)?);
                }
            }
            Ok(results)
        })
        .await
    }

    async fn remove(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
        let id = id.clone();
        self.with_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin immediate tx failed: {e}")))?;
            let existing = fetch_one(&tx, &id)?;
            if existing.is_some() {
                tx.execute("DELETE FROM sandboxes WHERE id = ?1", params![id.as_str()])
                    .map_err(|e| CoreError::Storage(format!("delete sandbox failed: {e}")))?;
            }
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit tx failed: {e}")))?;
            Ok(existing)
        })
        .await
    }
}

#[async_trait]
impl SnapshotStore for SqliteSandboxStore {
    async fn insert_snapshot(&self, snapshot: Snapshot) -> Result<(), CoreError> {
        self.with_conn(move |conn| {
            let ws_digest = snapshot.workspace_disk.as_ref().map(|w| w.digest.as_str());
            let ws_size = match &snapshot.workspace_disk {
                Some(w) => Some(u64_to_i64(w.size_bytes, "workspace_size_bytes")?),
                None => None,
            };
            let mem_digest = snapshot.memory.as_ref().map(|m| m.digest.as_str());
            let mem_size = match &snapshot.memory {
                Some(m) => Some(u64_to_i64(m.size_bytes, "memory_size_bytes")?),
                None => None,
            };

            let res = conn.execute(
                "INSERT INTO snapshots (
                    id, workspace_id, owner_id, parent_id, disk_digest, disk_size_bytes,
                    workspace_digest, workspace_size_bytes, memory_digest, memory_size_bytes,
                    backend_driver, backend_abi, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    snapshot.id.as_str(),
                    snapshot.workspace_id.as_str(),
                    snapshot.owner_id.as_str(),
                    snapshot.parent.as_ref().map(SnapshotId::as_str),
                    snapshot.disk.digest,
                    u64_to_i64(snapshot.disk.size_bytes, "disk_size_bytes")?,
                    ws_digest,
                    ws_size,
                    mem_digest,
                    mem_size,
                    snapshot.backend_abi.driver,
                    snapshot.backend_abi.abi,
                    u64_to_i64(snapshot.created_at_ms, "created_at_ms")?,
                ],
            );
            match res {
                Ok(_) => Ok(()),
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == ErrorCode::ConstraintViolation =>
                {
                    if fetch_one_snapshot(conn, &snapshot.id)?.is_some() {
                        Err(CoreError::SnapshotAlreadyExists(snapshot.id))
                    } else if let Some(parent_id) = snapshot.parent {
                        Err(CoreError::SnapshotNotFound(parent_id))
                    } else {
                        Err(CoreError::SnapshotAlreadyExists(snapshot.id))
                    }
                }
                Err(err) => Err(CoreError::Storage(format!("insert snapshot failed: {err}"))),
            }
        })
        .await
    }

    async fn get_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError> {
        let id = id.clone();
        self.with_conn(move |conn| fetch_one_snapshot(conn, &id))
            .await
    }

    async fn list_snapshots(&self, owner: Option<&OwnerId>) -> Result<Vec<Snapshot>, CoreError> {
        let owner = owner.cloned();
        self.with_conn(move |conn| {
            let mut results = Vec::new();
            if let Some(owner_id) = owner {
                let sql = format!(
                    "SELECT {SNAPSHOT_COLUMNS} FROM snapshots
                     WHERE owner_id = ?1
                     ORDER BY created_at_ms ASC, id ASC"
                );
                let mut stmt = conn.prepare(&sql).map_err(|e| {
                    CoreError::Storage(format!("prepare snapshot list failed: {e}"))
                })?;
                let mut rows = stmt
                    .query(params![owner_id.as_str()])
                    .map_err(|e| CoreError::Storage(format!("query snapshot list failed: {e}")))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| CoreError::Storage(format!("snapshot row fetch failed: {e}")))?
                {
                    results.push(row_to_snapshot(row)?);
                }
            } else {
                let sql = format!(
                    "SELECT {SNAPSHOT_COLUMNS} FROM snapshots
                     ORDER BY created_at_ms ASC, id ASC"
                );
                let mut stmt = conn.prepare(&sql).map_err(|e| {
                    CoreError::Storage(format!("prepare snapshot list failed: {e}"))
                })?;
                let mut rows = stmt
                    .query([])
                    .map_err(|e| CoreError::Storage(format!("query snapshot list failed: {e}")))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| CoreError::Storage(format!("snapshot row fetch failed: {e}")))?
                {
                    results.push(row_to_snapshot(row)?);
                }
            }
            Ok(results)
        })
        .await
    }

    async fn remove_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError> {
        let id = id.clone();
        self.with_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin immediate tx failed: {e}")))?;
            let existing = fetch_one_snapshot(&tx, &id)?;
            if let Some(snapshot) = &existing {
                if snapshot.memory.is_some() {
                    let mapped_by_live_vm: bool = tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM sandboxes
                             WHERE parent_snapshot = ?1
                               AND state IN ('creating', 'starting', 'running', 'snapshotting', 'stopping'))",
                            params![id.as_str()],
                            |row| row.get(0),
                        )
                        .map_err(|e| {
                            CoreError::Storage(format!("check snapshot sandbox refs failed: {e}"))
                        })?;
                    if mapped_by_live_vm {
                        return Err(CoreError::SnapshotInUse(id));
                    }
                }

                // Forks and child snapshots own cloned copies; they only lose the lineage link.
                tx.execute(
                    "UPDATE sandboxes SET parent_snapshot = NULL WHERE parent_snapshot = ?1",
                    params![id.as_str()],
                )
                .map_err(|e| CoreError::Storage(format!("detach forked sandboxes failed: {e}")))?;
                tx.execute(
                    "UPDATE snapshots SET parent_id = NULL WHERE parent_id = ?1",
                    params![id.as_str()],
                )
                .map_err(|e| CoreError::Storage(format!("detach child snapshots failed: {e}")))?;
                tx.execute("DELETE FROM snapshots WHERE id = ?1", params![id.as_str()])
                    .map_err(|err| CoreError::Storage(format!("delete snapshot failed: {err}")))?;
            }
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit tx failed: {e}")))?;
            Ok(existing)
        })
        .await
    }
}

#[async_trait]
impl EventLog for SqliteSandboxStore {
    async fn record_event(&self, event: NewEvent) -> Result<(), CoreError> {
        self.with_conn(move |conn| {
            let at_ms = u64_to_i64(event.at_ms, "at_ms")?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("event tx failed: {e}")))?;
            tx.execute(
                "INSERT INTO events (at_ms, owner_id, kind, subject, message)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    at_ms,
                    event.owner_id.as_str(),
                    event.kind.as_str(),
                    event.subject,
                    event.message
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert event failed: {e}")))?;
            tx.execute(
                "DELETE FROM events WHERE id <= (SELECT MAX(id) FROM events) - ?1",
                params![MAX_STORED_EVENTS],
            )
            .map_err(|e| CoreError::Storage(format!("prune events failed: {e}")))?;
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("event commit failed: {e}")))?;
            Ok(())
        })
        .await
    }

    async fn list_events(
        &self,
        owner: Option<&OwnerId>,
        after_id: Option<i64>,
        limit: usize,
    ) -> Result<Vec<SandboxEvent>, CoreError> {
        let owner = owner.map(|o| o.as_str().to_string());
        let limit = i64::try_from(limit)
            .unwrap_or(MAX_STORED_EVENTS)
            .min(MAX_STORED_EVENTS);
        self.with_conn(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT id, at_ms, owner_id, kind, subject, message FROM (
                         SELECT id, at_ms, owner_id, kind, subject, message FROM events
                         WHERE (?1 IS NULL OR owner_id = ?1) AND id > ?2
                         ORDER BY id DESC LIMIT ?3
                     ) ORDER BY id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare events query failed: {e}")))?;
            let rows = stmt
                .query_map(params![owner, after_id.unwrap_or(0), limit], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(format!("events query failed: {e}")))?;
            let mut out = Vec::new();
            for row in rows {
                let (id, at_ms, owner_id, kind, subject, message) =
                    row.map_err(|e| CoreError::Storage(format!("events row failed: {e}")))?;
                // Skip rows written by a newer fleet with kinds this build does not know.
                let Some(kind) = EventKind::parse(&kind) else {
                    continue;
                };
                out.push(SandboxEvent {
                    id,
                    at_ms: i64_to_u64(at_ms, "at_ms")?,
                    owner_id: OwnerId::new(owner_id)?,
                    kind,
                    subject,
                    message,
                });
            }
            Ok(out)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use fleet_core::{SandboxConfig, SandboxSource};

    use super::*;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn sample_stored(id: &str, owner: &str) -> Result<StoredSandbox, CoreError> {
        let cfg = SandboxConfig::new(
            SandboxId::new(id)?,
            WorkspaceId::new("ws_1")?,
            OwnerId::new(owner)?,
            SandboxSource::Image {
                reference: "alpine:3.20".into(),
            },
        );
        Ok(StoredSandbox {
            record: SandboxRecord {
                id: cfg.id,
                workspace_id: cfg.workspace_id,
                owner_id: cfg.owner_id,
                source: cfg.source,
                state: SandboxState::Running,
                driver: "shim:mock".into(),
                shim_pid: Some(4242),
                control_socket: Some("/tmp/fleet-test/s.sock".into()),
                rootfs_path: Some("/tmp/rootfs".into()),
                workspace_path: Some("/tmp/ws".into()),
                workspace_mount: WorkspaceMountMode::CowFork,
                workspace_fork_path: Some("/tmp/ws-fork".into()),
                parent_snapshot: None,
                created_at_ms: 1_000,
                last_active_at_ms: 1_000,
                ttl_ms: 60_000,
                idle_timeout_ms: Some(30_000),
            },
            default_exec_timeout_ms: 15_000,
            state_updated_at_ms: 1_000,
            handle: Some(VmHandle {
                sandbox_id: SandboxId::new(id)?,
                driver: "shim:mock".into(),
                pid: Some(4242),
                control_socket: Some("/tmp/fleet-test/s.sock".into()),
            }),
            config: None,
            version: 0,
        })
    }

    fn ev(at_ms: u64, owner: &str, kind: EventKind, subject: &str) -> Result<NewEvent, CoreError> {
        Ok(NewEvent::new(
            at_ms,
            OwnerId::new(owner)?,
            kind,
            subject,
            "m",
        ))
    }

    #[tokio::test]
    async fn events_persist_across_reopen_filter_by_owner_and_page_by_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TempDir(std::env::temp_dir().join(format!("fleet-ev-{}", uuid::Uuid::new_v4())));
        fs::create_dir_all(&dir.0)?;
        let db_path = dir.0.join("state.db");
        {
            let store = SqliteSandboxStore::open(&db_path)?;
            store
                .record_event(ev(10, "alice", EventKind::SandboxCreated, "a1")?)
                .await?;
            store
                .record_event(ev(20, "bob", EventKind::SandboxFailed, "b1")?)
                .await?;
            store
                .record_event(ev(30, "alice", EventKind::SandboxStopped, "a1")?)
                .await?;
        }
        // A second process (reopen) sees what the first recorded.
        let store = SqliteSandboxStore::open(&db_path)?;
        let alice = OwnerId::new("alice")?;
        let mine = store.list_events(Some(&alice), None, 10).await?;
        assert_eq!(
            mine.iter().map(|e| e.kind).collect::<Vec<_>>(),
            vec![EventKind::SandboxCreated, EventKind::SandboxStopped]
        );
        let everyone = store.list_events(None, None, 10).await?;
        assert_eq!(everyone.len(), 3);
        let newer = store.list_events(None, Some(everyone[0].id), 10).await?;
        assert_eq!(newer.len(), 2);
        let last = store.list_events(None, None, 1).await?;
        assert_eq!(last[0].at_ms, 30);
        Ok(())
    }

    #[tokio::test]
    async fn events_are_pruned_to_the_most_recent_bound() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = TempDir(std::env::temp_dir().join(format!("fleet-ev-{}", uuid::Uuid::new_v4())));
        fs::create_dir_all(&dir.0)?;
        let store = SqliteSandboxStore::open(dir.0.join("state.db"))?;
        let total = MAX_STORED_EVENTS + 3;
        for i in 0..total {
            store
                .record_event(ev(
                    u64::try_from(i)?,
                    "alice",
                    EventKind::LeaseUpdated,
                    "s",
                )?)
                .await?;
        }
        let kept = store
            .list_events(None, None, usize::try_from(total)?)
            .await?;
        assert_eq!(i64::try_from(kept.len())?, MAX_STORED_EVENTS);
        assert_eq!(kept.first().map(|e| e.at_ms), Some(3));
        assert_eq!(
            kept.last().map(|e| e.at_ms),
            Some(u64::try_from(total - 1)?)
        );
        Ok(())
    }

    #[tokio::test]
    async fn opening_a_pre_v4_database_creates_the_events_table()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TempDir(std::env::temp_dir().join(format!("fleet-mig-{}", uuid::Uuid::new_v4())));
        fs::create_dir_all(&dir.0)?;
        let db_path = dir.0.join("state.db");
        {
            let store = SqliteSandboxStore::open(&db_path)?;
            drop(store);
            let conn = Connection::open(&db_path)?;
            conn.execute_batch(
                "DROP TABLE events; DROP TABLE lifecycle_version;
                 ALTER TABLE sandboxes DROP COLUMN version;
                 DELETE FROM schema_migrations WHERE version >= 4;",
            )?;
        }
        let store = SqliteSandboxStore::open(&db_path)?;
        assert!(store.list_events(None, None, 10).await?.is_empty());
        store
            .record_event(ev(1, "alice", EventKind::SnapshotCreated, "s1")?)
            .await?;
        assert_eq!(store.list_events(None, None, 10).await?.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn migrates_v1_database_forward_to_v2_preserving_existing_rows()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TempDir(std::env::temp_dir().join(format!("fleet-mig-{}", uuid::Uuid::new_v4())));
        fs::create_dir_all(&dir.0)?;
        let db_path = dir.0.join("state.db");

        // Seed a Phase 2 v1 database (without `parent_snapshot` or `state_updated_at_ms`).
        {
            let conn = Connection::open(&db_path)?;
            conn.execute_batch(SCHEMA_V1)?;
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (1, 1000)",
                [],
            )?;
            conn.execute(
                "INSERT INTO sandboxes (
                    id, workspace_id, owner_id, source_json, state, driver,
                    default_exec_timeout_ms, created_at_ms, last_active_at_ms, ttl_ms, idle_timeout_ms
                 ) VALUES (
                    'sbx_v1', 'ws_1', 'alice', '{\"kind\":\"image\",\"reference\":\"alpine:3.20\"}',
                    'stopped', 'mock', 60000, 1000, 2000, 60000, 30000
                 )",
                [],
            )?;
        }

        // Opening with SqliteSandboxStore must transparently migrate v1 -> v2.
        let store = SqliteSandboxStore::open(&db_path)?;
        let legacy = store
            .get(&SandboxId::new("sbx_v1")?)
            .await?
            .ok_or("expected migrated v1 sandbox row")?;
        assert_eq!(legacy.record.state, SandboxState::Stopped);
        assert_eq!(legacy.record.parent_snapshot, None);
        assert_eq!(legacy.state_updated_at_ms, 2_000);

        // Inserting new v2 rows works cleanly.
        let mut new_row = sample_stored("sbx_v2", "alice")?;
        new_row.record.parent_snapshot = Some(SnapshotId::new("snap_1")?);
        store.insert(new_row).await?;
        assert_eq!(
            store
                .get(&SandboxId::new("sbx_v2")?)
                .await?
                .and_then(|s| s.record.parent_snapshot),
            Some(SnapshotId::new("snap_1")?)
        );
        Ok(())
    }

    #[tokio::test]
    async fn persists_across_reopen_and_enforces_wal_atomicity()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir =
            TempDir(std::env::temp_dir().join(format!("fleet-sqlite-{}", uuid::Uuid::new_v4())));
        let db_path = dir.0.join("state.db");

        {
            let store = SqliteSandboxStore::open(&db_path)?;
            let entry = sample_stored("sbx_persist", "alice")?;
            store.insert(entry.clone()).await?;
            assert!(store.insert(entry).await.is_err());

            assert!(
                store
                    .touch_last_active(&SandboxId::new("sbx_persist")?, 2_500)
                    .await?
            );
        }

        let reopened = SqliteSandboxStore::open(&db_path)?;
        let id = SandboxId::new("sbx_persist")?;
        let loaded = reopened
            .get(&id)
            .await?
            .ok_or("expected persisted sandbox")?;
        assert_eq!(loaded.record.last_active_at_ms, 2_500);
        assert_eq!(loaded.record.shim_pid, Some(4242));
        assert_eq!(loaded.default_exec_timeout_ms, 15_000);

        let stopped = reopened
            .transition_if_state(
                &id,
                SandboxState::Running,
                SandboxState::Stopping,
                3_000,
                false,
            )
            .await?
            .ok_or("expected Stopping transition")?;
        assert_eq!(stopped.record.state, SandboxState::Stopping);
        assert_eq!(stopped.state_updated_at_ms, 3_000);

        assert!(!reopened.touch_last_active(&id, 9_999).await?);

        let final_stopped = reopened
            .transition_if_state(
                &id,
                SandboxState::Stopping,
                SandboxState::Stopped,
                3_100,
                true,
            )
            .await?
            .ok_or("expected Stopped transition")?;
        assert!(final_stopped.record.shim_pid.is_none());
        assert!(final_stopped.record.control_socket.is_none());
        assert!(final_stopped.handle.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn enforces_snapshot_lineage_foreign_key_on_delete()
    -> Result<(), Box<dyn std::error::Error>> {
        let store = SqliteSandboxStore::open_in_memory()?;
        let parent_id = SnapshotId::new("snap_parent")?;
        let child_id = SnapshotId::new("snap_child")?;

        let parent = Snapshot {
            id: parent_id.clone(),
            workspace_id: WorkspaceId::new("ws_1")?,
            owner_id: OwnerId::new("alice")?,
            parent: None,
            disk: DiskSnapshotRef {
                digest: format!("sha256:{}", "a".repeat(64)),
                size_bytes: 100,
            },
            workspace_disk: None,
            memory: None,
            backend_abi: BackendAbiVersion {
                driver: "mock".into(),
                abi: "v1".into(),
            },
            created_at_ms: 1_000,
        };
        let mut child = parent.clone();
        child.id = child_id.clone();
        child.parent = Some(parent_id.clone());

        store.insert_snapshot(parent).await?;
        store.insert_snapshot(child).await?;

        // Deleting the parent detaches the child instead of being refused.
        assert!(store.remove_snapshot(&parent_id).await?.is_some());
        let orphan = store
            .get_snapshot(&child_id)
            .await?
            .ok_or_else(|| CoreError::SnapshotNotFound(child_id.clone()))?;
        assert_eq!(orphan.parent, None);
        assert!(store.remove_snapshot(&child_id).await?.is_some());
        assert!(store.remove_snapshot(&child_id).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn memory_snapshots_stay_protected_while_a_live_vm_maps_them()
    -> Result<(), Box<dyn std::error::Error>> {
        let store = SqliteSandboxStore::open_in_memory()?;
        let snap_id = SnapshotId::new("snap_mem")?;
        let snapshot = Snapshot {
            id: snap_id.clone(),
            workspace_id: WorkspaceId::new("ws_1")?,
            owner_id: OwnerId::new("alice")?,
            parent: None,
            disk: DiskSnapshotRef {
                digest: format!("sha256:{}", "a".repeat(64)),
                size_bytes: 100,
            },
            workspace_disk: None,
            memory: Some(MemorySnapshotRef {
                digest: format!("sha256:{}", "b".repeat(64)),
                size_bytes: 4096,
            }),
            backend_abi: BackendAbiVersion {
                driver: "firecracker".into(),
                abi: "v1".into(),
            },
            created_at_ms: 1_000,
        };
        store.insert_snapshot(snapshot).await?;

        let mut fork = sample_stored("fork_live", "alice")?;
        fork.record.parent_snapshot = Some(snap_id.clone());
        store.insert(fork.clone()).await?;

        // A running fork maps the snapshot's mem.bin, so deletion is refused.
        assert!(matches!(
            store.remove_snapshot(&snap_id).await,
            Err(CoreError::SnapshotInUse(_))
        ));

        // Once the fork stops it no longer maps anything and the snapshot can go.
        store
            .transition_if_state(
                &fork.record.id,
                SandboxState::Running,
                SandboxState::Stopping,
                2_000,
                false,
            )
            .await?;
        assert!(matches!(
            store.remove_snapshot(&snap_id).await,
            Err(CoreError::SnapshotInUse(_))
        ));
        store
            .transition_if_state(
                &fork.record.id,
                SandboxState::Stopping,
                SandboxState::Stopped,
                3_000,
                true,
            )
            .await?;
        assert!(store.remove_snapshot(&snap_id).await?.is_some());
        let detached = store.get(&fork.record.id).await?.ok_or("fork missing")?;
        assert_eq!(detached.record.parent_snapshot, None);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_wal_connections_handle_interleaved_writes()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TempDir(
            std::env::temp_dir().join(format!("fleet-sqlite-conc-{}", uuid::Uuid::new_v4())),
        );
        let db_path = dir.0.join("state.db");

        let mut handles = Vec::new();
        for worker in 0..8u32 {
            let path = db_path.clone();
            handles.push(tokio::spawn(async move {
                let store = SqliteSandboxStore::open(&path)?;
                let id_str = format!("sbx-worker-{worker}");
                let entry = sample_stored(&id_str, "alice")?;
                let id = entry.record.id.clone();
                store.insert(entry).await?;
                let _ = store
                    .touch_last_active(&id, 5_000 + u64::from(worker))
                    .await?;
                let _ = store
                    .transition_if_state(
                        &id,
                        SandboxState::Running,
                        SandboxState::Stopping,
                        5_100,
                        false,
                    )
                    .await?;
                let _ = store
                    .transition_if_state(
                        &id,
                        SandboxState::Stopping,
                        SandboxState::Stopped,
                        5_200,
                        true,
                    )
                    .await?;
                let removed = store.remove(&id).await?;
                assert!(removed.is_some());
                Ok::<(), CoreError>(())
            }));
        }

        for h in handles {
            h.await??;
        }

        let verifier = SqliteSandboxStore::open(&db_path)?;
        assert!(verifier.list(None).await?.is_empty());
        Ok(())
    }
}
