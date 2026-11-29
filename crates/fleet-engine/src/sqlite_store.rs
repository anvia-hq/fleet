use std::fs::{self, DirBuilder};
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use fleet_core::{
    CoreError, SandboxRecord, SandboxSource, SandboxState, VmHandle, WorkspaceMountMode,
};
use fleet_proto::{OwnerId, SandboxId, WorkspaceId};
use rusqlite::{Connection, ErrorCode, OptionalExtension, TransactionBehavior, params};

use crate::store::{SandboxStore, StoredSandbox};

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

/// SQLite WAL-backed `SandboxStore` supporting concurrent CLI invocations and crash recovery (ADR 0005).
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
    // Set busy_timeout FIRST so concurrent opens wait before switching journal_mode to WAL.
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

    tx.execute_batch(SCHEMA_V1)
        .map_err(|err| CoreError::Storage(format!("failed applying SQLite schema v1: {err}")))?;

    let applied: Option<i64> = tx
        .query_row(
            "SELECT version FROM schema_migrations WHERE version = 1",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|err| CoreError::Storage(format!("failed checking schema_migrations: {err}")))?;

    if applied.is_none() {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (1, ?1)",
            params![now_ms],
        )
        .map_err(|err| CoreError::Storage(format!("failed recording schema v1: {err}")))?;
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
    let default_exec_timeout_i64: i64 = row
        .get(12)
        .map_err(|e| CoreError::Storage(format!("column default_exec_timeout_ms: {e}")))?;
    let created_i64: i64 = row
        .get(13)
        .map_err(|e| CoreError::Storage(format!("column created_at_ms: {e}")))?;
    let active_i64: i64 = row
        .get(14)
        .map_err(|e| CoreError::Storage(format!("column last_active_at_ms: {e}")))?;
    let ttl_i64: i64 = row
        .get(15)
        .map_err(|e| CoreError::Storage(format!("column ttl_ms: {e}")))?;
    let idle_i64: i64 = row
        .get(16)
        .map_err(|e| CoreError::Storage(format!("column idle_timeout_ms: {e}")))?;

    let id = SandboxId::new(raw_id)?;
    let workspace_id = WorkspaceId::new(raw_ws)?;
    let owner_id = OwnerId::new(raw_owner)?;
    let source: SandboxSource = serde_json::from_str(&source_json)
        .map_err(|e| CoreError::Storage(format!("corrupt source_json: {e}")))?;
    let state = state_from_str(&state_raw)?;
    let workspace_mount = mount_from_str(&workspace_mount_raw)?;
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
            created_at_ms: i64_to_u64(created_i64, "created_at_ms")?,
            last_active_at_ms: i64_to_u64(active_i64, "last_active_at_ms")?,
            ttl_ms: i64_to_u64(ttl_i64, "ttl_ms")?,
            idle_timeout_ms: i64_to_u64(idle_i64, "idle_timeout_ms")?,
        },
        default_exec_timeout_ms: i64_to_u64(default_exec_timeout_i64, "default_exec_timeout_ms")?,
        handle,
    })
}

const SELECT_COLUMNS: &str = "id, workspace_id, owner_id, source_json, state, driver, \
    shim_pid, control_socket, rootfs_path, workspace_path, workspace_mount, workspace_fork_path, \
    default_exec_timeout_ms, created_at_ms, last_active_at_ms, ttl_ms, idle_timeout_ms";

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

#[async_trait]
impl SandboxStore for SqliteSandboxStore {
    async fn insert(&self, entry: StoredSandbox) -> Result<(), CoreError> {
        self.with_conn(move |conn| {
            let source_json = serde_json::to_string(&entry.record.source)
                .map_err(|e| CoreError::Storage(format!("serialize source failed: {e}")))?;
            let res = conn.execute(
                "INSERT INTO sandboxes (
                    id, workspace_id, owner_id, source_json, state, driver,
                    shim_pid, control_socket, rootfs_path, workspace_path, workspace_mount, workspace_fork_path,
                    default_exec_timeout_ms, created_at_ms, last_active_at_ms, ttl_ms, idle_timeout_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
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
                    u64_to_i64(entry.default_exec_timeout_ms, "default_exec_timeout_ms")?,
                    u64_to_i64(entry.record.created_at_ms, "created_at_ms")?,
                    u64_to_i64(entry.record.last_active_at_ms, "last_active_at_ms")?,
                    u64_to_i64(entry.record.ttl_ms, "ttl_ms")?,
                    u64_to_i64(entry.record.idle_timeout_ms, "idle_timeout_ms")?,
                ],
            );
            match res {
                Ok(_) => Ok(()),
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

    async fn update(&self, entry: StoredSandbox) -> Result<(), CoreError> {
        self.with_conn(move |conn| {
            let source_json = serde_json::to_string(&entry.record.source)
                .map_err(|e| CoreError::Storage(format!("serialize source failed: {e}")))?;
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
                        default_exec_timeout_ms = ?13,
                        created_at_ms = ?14,
                        last_active_at_ms = ?15,
                        ttl_ms = ?16,
                        idle_timeout_ms = ?17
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
                        u64_to_i64(entry.default_exec_timeout_ms, "default_exec_timeout_ms")?,
                        u64_to_i64(entry.record.created_at_ms, "created_at_ms")?,
                        u64_to_i64(entry.record.last_active_at_ms, "last_active_at_ms")?,
                        u64_to_i64(entry.record.ttl_ms, "ttl_ms")?,
                        u64_to_i64(entry.record.idle_timeout_ms, "idle_timeout_ms")?,
                    ],
                )
                .map_err(|err| CoreError::Storage(format!("update sandbox failed: {err}")))?;
            if changed == 0 {
                return Err(CoreError::SandboxNotFound(entry.record.id));
            }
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

    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
        clear_runtime: bool,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        let _ = expected.transition_to(next)?;
        let id = id.clone();
        self.with_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin immediate tx failed: {e}")))?;
            let sql = if clear_runtime {
                "UPDATE sandboxes
                 SET state = ?1, shim_pid = NULL, control_socket = NULL
                 WHERE id = ?2 AND state = ?3"
            } else {
                "UPDATE sandboxes
                 SET state = ?1
                 WHERE id = ?2 AND state = ?3"
            };
            let changed = tx
                .execute(
                    sql,
                    params![state_to_str(next), id.as_str(), state_to_str(expected)],
                )
                .map_err(|e| CoreError::Storage(format!("conditional transition failed: {e}")))?;

            let updated = if changed > 0 {
                fetch_one(&tx, &id)?
            } else {
                None
            };
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit tx failed: {e}")))?;
            Ok(updated)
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
                created_at_ms: 1_000,
                last_active_at_ms: 1_000,
                ttl_ms: 60_000,
                idle_timeout_ms: 30_000,
            },
            default_exec_timeout_ms: 15_000,
            handle: Some(VmHandle {
                sandbox_id: SandboxId::new(id)?,
                driver: "shim:mock".into(),
                pid: Some(4242),
                control_socket: Some("/tmp/fleet-test/s.sock".into()),
            }),
        })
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
            .transition_if_state(&id, SandboxState::Running, SandboxState::Stopping, false)
            .await?
            .ok_or("expected Stopping transition")?;
        assert_eq!(stopped.record.state, SandboxState::Stopping);

        assert!(!reopened.touch_last_active(&id, 9_999).await?);

        let final_stopped = reopened
            .transition_if_state(&id, SandboxState::Stopping, SandboxState::Stopped, true)
            .await?
            .ok_or("expected Stopped transition")?;
        assert!(final_stopped.record.shim_pid.is_none());
        assert!(final_stopped.record.control_socket.is_none());
        assert!(final_stopped.handle.is_none());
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
                    .transition_if_state(&id, SandboxState::Running, SandboxState::Stopping, false)
                    .await?;
                let _ = store
                    .transition_if_state(&id, SandboxState::Stopping, SandboxState::Stopped, true)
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
