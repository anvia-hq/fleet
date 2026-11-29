use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use fleet_core::{CoreError, DiffEntry, DiffKind, WorkspaceDiff};

use crate::safe_path::{
    ensure_ancestors_within_root, remove_path_if_exists, validate_relative_symlink_target,
};
use crate::store::sha256_file_streaming;

#[derive(Debug, Clone, PartialEq, Eq)]
enum EntryMeta {
    File { size: u64 },
    Symlink { target: PathBuf },
}

/// Computes a deterministic, sorted diff of files between `base_dir` and `fork_dir`.
///
/// Uses metadata first and streams SHA-256 hashes only when a regular file exists in both
/// trees with the same byte length, avoiding loading large repositories into memory.
pub fn diff_trees(base_dir: &Path, fork_dir: &Path) -> Result<WorkspaceDiff, CoreError> {
    let (canonical_base, base_index) = index_tree(base_dir)?;
    let (canonical_fork, fork_index) = index_tree(fork_dir)?;

    let mut entries = Vec::new();
    for (rel, fork_meta) in &fork_index {
        match base_index.get(rel) {
            None => entries.push(DiffEntry {
                path: rel.clone(),
                kind: DiffKind::Added,
            }),
            Some(base_meta) => match (base_meta, fork_meta) {
                (EntryMeta::File { size: s1 }, EntryMeta::File { size: s2 }) if s1 == s2 => {
                    let h1 = sha256_file_streaming(&canonical_base.join(rel))?;
                    let h2 = sha256_file_streaming(&canonical_fork.join(rel))?;
                    if h1 != h2 {
                        entries.push(DiffEntry {
                            path: rel.clone(),
                            kind: DiffKind::Modified,
                        });
                    }
                }
                (a, b) if a != b => entries.push(DiffEntry {
                    path: rel.clone(),
                    kind: DiffKind::Modified,
                }),
                _ => {}
            },
        }
    }
    for rel in base_index.keys() {
        if !fork_index.contains_key(rel) {
            entries.push(DiffEntry {
                path: rel.clone(),
                kind: DiffKind::Deleted,
            });
        }
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(WorkspaceDiff { entries })
}

/// Exports `Added`, `Modified`, and `Deleted` changes from `fork_dir` (relative to `base_dir`)
/// into `dest_dir`, strictly guarding against path traversal, absolute symlinks, and symlink following.
pub fn export_changes(
    base_dir: &Path,
    fork_dir: &Path,
    dest_dir: &Path,
) -> Result<WorkspaceDiff, CoreError> {
    fs::create_dir_all(dest_dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed creating export destination '{}': {err}",
            dest_dir.display()
        ))
    })?;
    let canonical_dest = fs::canonicalize(dest_dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed canonicalizing export destination '{}': {err}",
            dest_dir.display()
        ))
    })?;
    let canonical_fork = fs::canonicalize(fork_dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed canonicalizing workspace fork '{}': {err}",
            fork_dir.display()
        ))
    })?;

    let diff = diff_trees(base_dir, fork_dir)?;

    // Apply deletions first (deepest paths first) so replacing a directory with a regular file succeeds.
    let mut deletions: Vec<&DiffEntry> = diff
        .entries
        .iter()
        .filter(|e| e.kind == DiffKind::Deleted)
        .collect();
    deletions.sort_by(|a, b| {
        b.path
            .len()
            .cmp(&a.path.len())
            .then_with(|| b.path.cmp(&a.path))
    });

    for entry in deletions {
        let rel = Path::new(&entry.path);
        let target = ensure_ancestors_within_root(&canonical_dest, rel)?;
        remove_path_if_exists(&target)?;
    }

    for entry in diff.entries.iter().filter(|e| e.kind != DiffKind::Deleted) {
        let rel = Path::new(&entry.path);
        let target = ensure_ancestors_within_root(&canonical_dest, rel)?;
        let source = ensure_ancestors_within_root(&canonical_fork, rel)?;

        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                CoreError::Storage(format!(
                    "failed creating export parent '{}': {err}",
                    parent.display()
                ))
            })?;
        }

        let meta = fs::symlink_metadata(&source).map_err(|err| {
            CoreError::Storage(format!(
                "failed inspecting fork entry '{}': {err}",
                source.display()
            ))
        })?;

        if meta.file_type().is_symlink() {
            let link_target = fs::read_link(&source).map_err(|err| {
                CoreError::Storage(format!(
                    "failed reading symlink '{}': {err}",
                    source.display()
                ))
            })?;
            // Host workspace exports strictly forbid absolute symlinks.
            validate_relative_symlink_target(&canonical_dest, rel, &link_target)?;
            remove_path_if_exists(&target)?;
            #[cfg(unix)]
            std::os::unix::fs::symlink(&link_target, &target).map_err(|err| {
                CoreError::Storage(format!(
                    "failed exporting symlink '{}': {err}",
                    target.display()
                ))
            })?;
        } else {
            // Remove any existing symlink or directory at `target` so `fs::copy` never follows it.
            remove_path_if_exists(&target)?;
            fs::copy(&source, &target).map_err(|err| {
                CoreError::Storage(format!(
                    "failed exporting '{}' -> '{}': {err}",
                    source.display(),
                    target.display()
                ))
            })?;
        }
    }

    Ok(diff)
}

fn index_tree(root: &Path) -> Result<(PathBuf, BTreeMap<String, EntryMeta>), CoreError> {
    if !root.is_dir() {
        return Err(CoreError::Storage(format!(
            "workspace directory '{}' does not exist",
            root.display()
        )));
    }
    let canonical_root = fs::canonicalize(root).map_err(|err| {
        CoreError::Storage(format!(
            "failed canonicalizing workspace '{}': {err}",
            root.display()
        ))
    })?;
    let mut out = BTreeMap::new();
    walk_dir(&canonical_root, &canonical_root, &mut out)?;
    Ok((canonical_root, out))
}

fn walk_dir(
    canonical_root: &Path,
    dir: &Path,
    out: &mut BTreeMap<String, EntryMeta>,
) -> Result<(), CoreError> {
    let entries = fs::read_dir(dir).map_err(|err| {
        CoreError::Storage(format!(
            "failed reading directory '{}': {err}",
            dir.display()
        ))
    })?;

    for entry_res in entries {
        let entry = entry_res
            .map_err(|err| CoreError::Storage(format!("failed reading dir entry: {err}")))?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path).map_err(|err| {
            CoreError::Storage(format!("failed inspecting '{}': {err}", path.display()))
        })?;
        let rel = path
            .strip_prefix(canonical_root)
            .map_err(|err| CoreError::Storage(format!("failed stripping root prefix: {err}")))?;
        let rel_str = rel.to_string_lossy().replace('\\', "/");

        if meta.file_type().is_dir() {
            walk_dir(canonical_root, &path, out)?;
        } else if meta.file_type().is_file() {
            out.insert(rel_str, EntryMeta::File { size: meta.len() });
        } else if meta.file_type().is_symlink() {
            let target = fs::read_link(&path).map_err(|err| {
                CoreError::Storage(format!(
                    "failed reading symlink '{}': {err}",
                    path.display()
                ))
            })?;
            out.insert(rel_str, EntryMeta::Symlink { target });
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cow::clone_tree;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn diffs_and_exports_workspace_changes() -> Result<(), Box<dyn std::error::Error>> {
        let root =
            TempDir(std::env::temp_dir().join(format!("fleet-diff-{}", uuid::Uuid::new_v4())));
        let base = root.0.join("base");
        let fork = root.0.join("fork");
        let export = root.0.join("export");

        fs::create_dir_all(base.join("src"))?;
        fs::write(base.join("src/keep.rs"), b"fn keep() {}")?;
        fs::write(base.join("src/edit.rs"), b"v1")?;
        fs::write(base.join("src/delete.rs"), b"old")?;

        clone_tree(&base, &fork)?;
        fs::write(fork.join("src/edit.rs"), b"v2")?;
        fs::write(fork.join("src/add.rs"), b"new")?;
        fs::remove_file(fork.join("src/delete.rs"))?;

        let diff = diff_trees(&base, &fork)?;
        assert_eq!(
            diff.entries,
            vec![
                DiffEntry {
                    path: "src/add.rs".into(),
                    kind: DiffKind::Added,
                },
                DiffEntry {
                    path: "src/delete.rs".into(),
                    kind: DiffKind::Deleted,
                },
                DiffEntry {
                    path: "src/edit.rs".into(),
                    kind: DiffKind::Modified,
                },
            ]
        );

        clone_tree(&base, &export)?;
        let applied = export_changes(&base, &fork, &export)?;
        assert_eq!(applied, diff);
        assert_eq!(fs::read(export.join("src/edit.rs"))?, b"v2");
        assert_eq!(fs::read(export.join("src/add.rs"))?, b"new");
        assert!(!export.join("src/delete.rs").exists());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn export_rejects_absolute_symlinks_and_does_not_follow_dest_symlinks()
    -> Result<(), Box<dyn std::error::Error>> {
        let root =
            TempDir(std::env::temp_dir().join(format!("fleet-exp-sec-{}", uuid::Uuid::new_v4())));
        let base = root.0.join("base");
        let fork = root.0.join("fork");
        let export = root.0.join("export");
        fs::create_dir_all(&base)?;
        fs::create_dir_all(&export)?;

        // 1. Absolute symlink in fork must be rejected on export.
        clone_tree(&base, &fork)?;
        std::os::unix::fs::symlink("/etc/passwd", fork.join("abs_link"))?;
        assert!(export_changes(&base, &fork, &export).is_err());

        // 2. Replacing an existing symlink in dest with a regular file must unlink symlink first.
        fs::remove_file(fork.join("abs_link"))?;
        fs::write(export.join("victim.txt"), b"untouched")?;
        std::os::unix::fs::symlink("victim.txt", export.join("target.txt"))?;
        fs::write(fork.join("target.txt"), b"replacement")?;

        let _ = export_changes(&base, &fork, &export)?;
        assert_eq!(fs::read(export.join("victim.txt"))?, b"untouched");
        assert_eq!(fs::read(export.join("target.txt"))?, b"replacement");
        Ok(())
    }

    #[test]
    fn export_replaces_directory_with_regular_file() -> Result<(), Box<dyn std::error::Error>> {
        let root =
            TempDir(std::env::temp_dir().join(format!("fleet-exp-dir-{}", uuid::Uuid::new_v4())));
        let base = root.0.join("base");
        let fork = root.0.join("fork");
        let export = root.0.join("export");

        fs::create_dir_all(base.join("foo"))?;
        fs::write(base.join("foo/bar.txt"), b"nested")?;
        clone_tree(&base, &fork)?;
        clone_tree(&base, &export)?;

        fs::remove_dir_all(fork.join("foo"))?;
        fs::write(fork.join("foo"), b"now-a-file")?;

        let _ = export_changes(&base, &fork, &export)?;
        assert_eq!(fs::read(export.join("foo"))?, b"now-a-file");
        Ok(())
    }
}
