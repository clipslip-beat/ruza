//! File snapshots taken before the agent changes files, so a run's edits can be undone.
//!
//! The first time a run writes a file, its original content (or the fact that it did not exist)
//! is staged under `<dir>/<run id>/` and committed only once the file modification succeeds.
//! [`Checkpoints::undo`] restores every file the run touched.

use crate::{fs::MAX_FILE_BYTES, workspace::Workspace};
use std::{
    collections::BTreeMap,
    io::{self, Write as _},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::SystemTime,
};

const MANIFEST: &str = "manifest.json";
const MAX_RUN_CHECKPOINTS: usize = 50;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
pub struct Checkpoints {
    dir: PathBuf,
}

/// An uncommitted backup for a single file edit or write.
///
/// If dropped without calling [`StagedCheckpoint::commit`], any newly created `.orig` snapshot is
/// removed and `manifest.json` is left untouched so failed edits never poison `/undo`.
pub(crate) struct StagedCheckpoint {
    dir: PathBuf,
    key: String,
    backup: Option<String>,
    committed: bool,
}

impl StagedCheckpoint {
    pub(crate) fn commit(mut self) -> io::Result<()> {
        let mut manifest = Checkpoints::manifest(&self.dir)?;
        if !manifest.contains_key(&self.key) {
            manifest.insert(self.key.clone(), self.backup.clone());
            write_manifest_atomic(&self.dir, &manifest)?;
        } else if let Some(unused) = &self.backup {
            let _ = std::fs::remove_file(self.dir.join(unused));
        }
        self.committed = true;
        Ok(())
    }
}

impl Drop for StagedCheckpoint {
    fn drop(&mut self) {
        if !self.committed {
            if let Some(backup) = &self.backup {
                let _ = std::fs::remove_file(self.dir.join(backup));
            }
            if !self.dir.join(MANIFEST).exists() {
                let _ = std::fs::remove_dir(&self.dir);
            }
        }
    }
}

impl Checkpoints {
    pub fn new(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        ensure_private_dir(&dir)?;
        Ok(Self { dir })
    }

    fn run_dir(&self, run_id: &str) -> io::Result<PathBuf> {
        if run_id.is_empty()
            || !run_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid run id",
            ));
        }
        Ok(self.dir.join(run_id))
    }

    /// Removes the copies kept for a run, whose edits can then no longer be undone.
    pub fn forget(&self, run_id: &str) -> io::Result<()> {
        match std::fs::remove_dir_all(self.run_dir(run_id)?) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            done => done,
        }
    }

    fn manifest(dir: &Path) -> io::Result<BTreeMap<String, Option<String>>> {
        match std::fs::read(dir.join(MANIFEST)) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(io::Error::other),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(error) => Err(error),
        }
    }

    /// Stages a backup of `path` for `run_id` unless this run already saved it.
    ///
    /// Refuses files larger than [`MAX_FILE_BYTES`] (10 MiB). Call [`StagedCheckpoint::commit`]
    /// only after the target file write succeeds.
    pub(crate) fn stage(
        &self,
        run_id: &str,
        workspace: &Workspace,
        path: &Path,
    ) -> io::Result<Option<StagedCheckpoint>> {
        let mut source = match workspace.open_existing(path) {
            Ok(file) => {
                let meta = file.metadata()?;
                if meta.is_dir() {
                    return Err(io::Error::new(
                        io::ErrorKind::IsADirectory,
                        "cannot checkpoint a directory",
                    ));
                }
                if meta.len() > MAX_FILE_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "file exceeds maximum checkpoint size of {} MiB",
                            MAX_FILE_BYTES / 1024 / 1024
                        ),
                    ));
                }
                Some(file)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };

        let dir = self.run_dir(run_id)?;
        let manifest = Self::manifest(&dir)?;
        let key = workspace.display(path);
        if manifest.contains_key(&key) {
            return Ok(None);
        }

        ensure_private_dir(&dir)?;
        self.prune_old_runs(run_id);

        let backup = if let Some(ref mut source) = source {
            let name = copy_private_backup(source, &dir, manifest.len())?;
            Some(name)
        } else {
            None
        };

        Ok(Some(StagedCheckpoint {
            dir,
            key,
            backup,
            committed: false,
        }))
    }

    /// Saves the original of `path` for `run_id` unless this run already saved it.
    pub fn save(&self, run_id: &str, workspace: &Workspace, path: &Path) -> io::Result<()> {
        if let Some(staged) = self.stage(run_id, workspace, path)? {
            staged.commit()?;
        }
        Ok(())
    }

    fn prune_old_runs(&self, active_run_id: &str) {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return;
        };
        let mut dirs: Vec<(SystemTime, String, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if !kind.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') {
                continue;
            }
            let path = entry.path();
            let modified = std::fs::metadata(path.join(MANIFEST))
                .or_else(|_| entry.metadata())
                .and_then(|meta| meta.modified())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            dirs.push((modified, name, path));
        }
        if dirs.len() <= MAX_RUN_CHECKPOINTS {
            return;
        }
        dirs.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        let mut to_remove = dirs.len() - MAX_RUN_CHECKPOINTS;
        for (_, name, path) in dirs {
            if to_remove == 0 {
                break;
            }
            if name == active_run_id {
                continue;
            }
            if std::fs::remove_dir_all(&path).is_ok() {
                to_remove -= 1;
            }
        }
    }

    /// Restores every file `run_id` changed and returns their paths. Files the run created are removed.
    pub fn undo(&self, workspace: &Workspace, run_id: &str) -> io::Result<Vec<String>> {
        let dir = self.run_dir(run_id)?;
        let manifest = Self::manifest(&dir)?;
        let mut restored = Vec::new();
        for (relative, backup) in &manifest {
            let target = workspace
                .resolve(relative)
                .map_err(|error| io::Error::new(io::ErrorKind::PermissionDenied, error))?;
            match backup {
                Some(name) => {
                    workspace.ensure_parent(&target)?;
                    let mut source = std::fs::File::open(dir.join(name))?;
                    let mut destination = workspace.open_for_write(&target)?;
                    io::copy(&mut source, &mut destination)?;
                }
                None => match workspace.remove_file(&target) {
                    Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                    _ => {}
                },
            }
            restored.push(relative.clone());
        }
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        Ok(restored)
    }
}

fn ensure_private_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(path)
    }
}

fn set_private_file_permissions(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn open_private_new(path: &Path) -> io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn copy_private_backup(
    src_file: &mut std::fs::File,
    dir: &Path,
    start_index: usize,
) -> io::Result<String> {
    let mut idx = start_index;
    loop {
        let name = format!("{idx}.orig");
        let dst_path = dir.join(&name);
        match open_private_new(&dst_path) {
            Ok(mut dst_file) => {
                if let Err(error) = io::copy(&mut *src_file, &mut dst_file)
                    .and_then(|_| dst_file.sync_all())
                    .and_then(|_| set_private_file_permissions(&dst_path))
                {
                    let _ = std::fs::remove_file(&dst_path);
                    return Err(error);
                }
                return Ok(name);
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                idx += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

fn write_manifest_atomic(
    dir: &Path,
    manifest: &BTreeMap<String, Option<String>>,
) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(manifest).map_err(io::Error::other)?;
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".manifest.json.tmp.{}.{seq}", std::process::id()));
    let write_result = (|| -> io::Result<()> {
        let mut file = open_private_new(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        set_private_file_permissions(&tmp)?;
        std::fs::rename(&tmp, dir.join(MANIFEST))
    })();
    if write_result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn undo_restores_edits_recreates_parents_and_removes_created_files() {
        let project = tempfile::tempdir().unwrap();
        let store = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(project.path()).unwrap();
        let checkpoints = Checkpoints::new(store.path()).unwrap();
        let existing = workspace.root().join("nested/dir/a.txt");
        std::fs::create_dir_all(existing.parent().unwrap()).unwrap();
        std::fs::write(&existing, "original").unwrap();
        let created = workspace.root().join("new/b.txt");

        checkpoints.save("run_1", &workspace, &existing).unwrap();
        std::fs::write(&existing, "changed").unwrap();
        checkpoints.save("run_1", &workspace, &existing).unwrap();
        // Simulate a command deleting both the file and its parent directory during the run.
        std::fs::remove_dir_all(workspace.root().join("nested")).unwrap();

        checkpoints.save("run_1", &workspace, &created).unwrap();
        std::fs::create_dir_all(created.parent().unwrap()).unwrap();
        std::fs::write(&created, "new").unwrap();

        let mut restored = checkpoints.undo(&workspace, "run_1").unwrap();
        restored.sort();
        assert_eq!(restored, ["nested/dir/a.txt", "new/b.txt"]);
        assert_eq!(std::fs::read_to_string(&existing).unwrap(), "original");
        assert!(!created.exists());
        assert!(checkpoints.undo(&workspace, "run_1").unwrap().is_empty());
        assert!(checkpoints.save("../x", &workspace, &existing).is_err());
    }

    #[test]
    fn uncommitted_staged_checkpoint_leaves_undo_clean() {
        let project = tempfile::tempdir().unwrap();
        let store = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(project.path()).unwrap();
        let checkpoints = Checkpoints::new(store.path()).unwrap();
        let existing = workspace.root().join("a.txt");
        std::fs::write(&existing, "unchanged").unwrap();

        {
            let staged = checkpoints
                .stage("run_aborted", &workspace, &existing)
                .unwrap();
            assert!(staged.is_some());
            // Drop without committing.
        }

        assert!(
            checkpoints
                .undo(&workspace, "run_aborted")
                .unwrap()
                .is_empty()
        );
        assert!(!store.path().join("run_aborted").exists());
    }

    #[test]
    fn prunes_oldest_runs_past_fifty_and_enforces_limits() {
        let project = tempfile::tempdir().unwrap();
        let store = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(project.path()).unwrap();
        let checkpoints = Checkpoints::new(store.path()).unwrap();
        let file = workspace.root().join("a.txt");
        std::fs::write(&file, "v1").unwrap();

        for i in 1..=55 {
            let run_id = format!("run_{i:03}");
            checkpoints.save(&run_id, &workspace, &file).unwrap();
        }

        let remaining: Vec<String> = std::fs::read_dir(store.path())
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(remaining.len(), MAX_RUN_CHECKPOINTS);
        assert!(store.path().join("run_055").exists());
        assert!(!store.path().join("run_001").exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let root_mode = std::fs::metadata(store.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let run_mode = std::fs::metadata(store.path().join("run_055"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let manifest_mode = std::fs::metadata(store.path().join("run_055").join(MANIFEST))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let orig_mode = std::fs::metadata(store.path().join("run_055").join("0.orig"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(root_mode, 0o700);
            assert_eq!(run_mode, 0o700);
            assert_eq!(manifest_mode, 0o600);
            assert_eq!(orig_mode, 0o600);
        }
    }
}
