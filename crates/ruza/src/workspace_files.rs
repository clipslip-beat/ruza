//! Workspace file protection: tighten permissions before handing off to SQLite; locking never relies on deletable sidecar files.
use crate::{Error, Result};
use std::{
    fs::{File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

pub(crate) struct WorkspaceFiles {
    pub(crate) path: PathBuf,
    _database: File,
    _lock: File,
}

fn appended(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

fn conflict(message: &str) -> Error {
    Error::Conflict(message.into())
}

/// Waits until a dropped runtime has released the exclusive workspace lock.
///
/// The lock is released only after in-flight background tasks drop their last handle, so a test
/// that reopens the same database in-process right away can race them on a loaded machine.
#[cfg(test)]
pub(crate) async fn wait_for_release(database: &Path) {
    let database = std::fs::canonicalize(database).expect("workspace database must exist");
    let lockfile = appended(&database, ".lockfile");
    for _ in 0..500 {
        let probe = File::open(&lockfile).expect("workspace lockfile must exist after open");
        match probe.try_lock() {
            // Dropping the probe releases the lock again before the real reopen.
            Ok(()) => return,
            Err(std::fs::TryLockError::WouldBlock) => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(std::fs::TryLockError::Error(error)) => {
                panic!("cannot probe workspace lock: {error}")
            }
        }
    }
    panic!("workspace lock is still held 5s after the runtime was dropped");
}

#[cfg(unix)]
fn trusted_parent(path: &Path) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let parent = path
        .parent()
        .ok_or_else(|| conflict("workspace must have a parent directory"))?;
    // Query process identity only; never hold or transfer raw pointers.
    let owner = unsafe { libc::geteuid() };
    for (index, directory) in parent.ancestors().enumerate() {
        let metadata = std::fs::symlink_metadata(directory)?;
        let sticky = index > 0 && metadata.mode() & 0o1000 != 0;
        let writable_by_others = metadata.mode() & 0o002 != 0
            || metadata.mode() & 0o020 != 0 && private_group(owner) != Some(metadata.gid());
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || (metadata.uid() != owner && (index == 0 || metadata.uid() != 0))
            || (writable_by_others && !sticky)
        {
            return Err(Error::Conflict(format!(
                "other users could replace the files of the workspace through the directory {0}: it must belong to you, and only you may write to it (try `chmod go-w {0}`)",
                directory.display()
            )));
        }
    }
    Ok(())
}

/// The group that has nobody but `user` in it, if there is one.
///
/// Many Linux systems give every user such a group and let it write to all new directories, so
/// refusing those would refuse every project there. Accounts that these files do not list, for
/// example from a directory service, count as having no such group.
#[cfg(unix)]
fn private_group(user: u32) -> Option<u32> {
    let read = |path| std::fs::read_to_string(path).unwrap_or_default();
    private_group_in(user, &read("/etc/passwd"), &read("/etc/group"))
}

#[cfg(unix)]
fn private_group_in(user: u32, accounts: &str, groups: &str) -> Option<u32> {
    // name:password:user ID:group ID:…
    let accounts: Vec<(&str, u32, u32)> = accounts
        .lines()
        .filter_map(|line| {
            let fields: Vec<_> = line.split(':').collect();
            let number = |index: usize| fields.get(index)?.parse().ok();
            Some((fields[0], number(2)?, number(3)?))
        })
        .collect();
    let (name, _, group) = *accounts.iter().find(|(_, id, _)| *id == user)?;
    if accounts
        .iter()
        .any(|(_, id, it)| *it == group && *id != user)
    {
        return None;
    }
    // name:password:group ID:members, and a group can have several lines.
    let mut members = groups.lines().filter_map(|line| {
        let fields: Vec<_> = line.split(':').collect();
        (fields.get(2)?.parse() == Ok(group)).then(|| fields.get(3).copied().unwrap_or_default())
    });
    let first = members.next()?;
    std::iter::once(first)
        .chain(members)
        .flat_map(|it| it.split(','))
        .all(|it| it.trim().is_empty() || it.trim() == name)
        .then_some(group)
}

#[cfg(not(unix))]
fn trusted_parent(_: &Path) -> Result<()> {
    Ok(())
}

fn options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    options
}

fn protect(file: &File, path: &Path) -> Result<()> {
    protect_open_file(file, path, false)
}

#[cfg(unix)]
fn removed_sidecar(metadata: &std::fs::Metadata, path: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    if metadata.nlink() != 0 {
        return Ok(false);
    }
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error.into()),
        Ok(_) => Err(conflict(
            "SQLite sidecar file path was replaced while opening",
        )),
    }
}

fn protect_open_file(file: &File, path: &Path, removable: bool) -> Result<()> {
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(conflict("workspace file must be a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // Tighten permissions only on single-link files owned by the current user; never `chmod` on behalf of another owner.
        if metadata.uid() != unsafe { libc::geteuid() } {
            return Err(conflict(
                "workspace file must be exclusively owned by the current user with no hard links",
            ));
        }
        // SQLite removes sidecar files when closing connections; acceptable only when the handle is unlinked and the path is also gone.
        // Database, lock, and backup files always undergo strict checks so inode locking cannot be bypassed.
        if removable && removed_sidecar(&metadata, path)? {
            return Ok(());
        }
        if metadata.nlink() != 1 {
            return Err(conflict(
                "workspace file must be exclusively owned by the current user with no hard links",
            ));
        }
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        let named = match std::fs::symlink_metadata(path) {
            Ok(named) => named,
            Err(error)
                if error.kind() == io::ErrorKind::NotFound
                    && removable
                    && removed_sidecar(&file.metadata()?, path)? =>
            {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        if !named.is_file() || named.dev() != metadata.dev() || named.ino() != metadata.ino() {
            return Err(conflict("workspace file path changed while opening"));
        }
        let secured = file.metadata()?;
        if removable && removed_sidecar(&secured, path)? {
            return Ok(());
        }
        if secured.mode() & 0o777 != 0o600 || secured.nlink() != 1 {
            return Err(conflict(
                "unable to restrict workspace file permissions to 0600",
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = (path, removable);
    Ok(())
}

fn open_or_create(path: &Path) -> Result<File> {
    let file = match options().create_new(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => options().open(path)?,
        Err(error) => return Err(error.into()),
    };
    protect(&file, path)?;
    Ok(file)
}

fn protect_existing(path: &Path, removable: bool) -> Result<()> {
    match options().open(path) {
        Ok(file) => protect_open_file(&file, path, removable),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn lock_database(file: &File) -> Result<()> {
    use std::os::fd::AsRawFd;
    // SQLite's lock range starts at 0x40000000; byte 0 is reserved exclusively for the SDK's OFD lock.
    // The OFD lock belongs to this open handle and is not released when SQLite closes other handles to the same inode.
    let mut lock: libc::flock = unsafe { std::mem::zeroed() };
    lock.l_type = libc::F_WRLCK as _;
    lock.l_whence = libc::SEEK_SET as _;
    lock.l_start = 0;
    lock.l_len = 1;
    let result = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &lock) };
    if result == -1 {
        let error = io::Error::last_os_error();
        if matches!(error.raw_os_error(), Some(libc::EAGAIN | libc::EACCES)) {
            return Err(conflict("workspace is already in use by another runtime"));
        }
        return Err(error.into());
    }
    Ok(())
}

#[cfg(all(unix, not(any(target_os = "macos", target_os = "linux"))))]
fn lock_database(_: &File) -> Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "database OFD locking is not yet verified on this platform",
    )
    .into())
}

#[cfg(not(unix))]
fn lock_database(_: &File) -> Result<()> {
    Ok(())
}

impl WorkspaceFiles {
    pub(crate) fn open(requested: &Path) -> Result<Self> {
        let path = match std::fs::canonicalize(requested) {
            Ok(path) => path,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let parent = requested
                    .parent()
                    .filter(|value| !value.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                let name = requested
                    .file_name()
                    .ok_or_else(|| conflict("invalid database file name"))?;
                std::fs::canonicalize(parent)?.join(name)
            }
            Err(error) => return Err(error.into()),
        };
        trusted_parent(&path)?;
        let database = open_or_create(&path)?;
        let lock = open_or_create(&appended(&path, ".lockfile"))?;
        // Exclusive advisory lock from the standard library (flock on Unix, LockFileEx on Windows).
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(conflict("workspace is locked by another process"));
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        lock_database(&database)?;
        let files = Self {
            path,
            _database: database,
            _lock: lock,
        };
        // SQLite has not connected yet; allow opening sidecar files to tighten existing permissions.
        for suffix in ["-wal", "-shm", "-journal"] {
            protect_existing(&appended(&files.path, suffix), true)?;
        }
        files.check()?;
        #[cfg(unix)]
        files.protect_retained_backups()?;
        Ok(files)
    }

    #[cfg(unix)]
    fn protect_retained_backups(&self) -> Result<()> {
        let parent = self
            .path
            .parent()
            .ok_or_else(|| conflict("workspace must have a parent directory"))?;
        let name = self
            .path
            .file_name()
            .ok_or_else(|| conflict("invalid database file name"))?;
        let mut prefix = name.to_os_string();
        prefix.push(".pre-");
        for entry in std::fs::read_dir(parent)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(suffix) = name
                .as_encoded_bytes()
                .strip_prefix(prefix.as_encoded_bytes())
            else {
                continue;
            };
            let Some(suffix) = suffix.strip_suffix(b".sqlite") else {
                continue;
            };
            let Some(separator) = suffix.iter().position(|byte| *byte == b'-') else {
                continue;
            };
            let version = &suffix[..separator];
            let token = &suffix[separator + 1..];
            if !matches!(
                version,
                b"m2"
                    | b"v3"
                    | b"v4"
                    | b"v5"
                    | b"v6"
                    | b"v7"
                    | b"v8"
                    | b"v9"
                    | b"v10"
                    | b"v11"
                    | b"v12"
                    | b"v13"
                    | b"v14"
                    | b"v15"
                    | b"v16"
                    | b"v17"
                    | b"v18"
                    | b"v19"
                    | b"v20"
                    | b"v21"
            ) || token.len() != 32
                || !token
                    .iter()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
            {
                continue;
            }
            // Handle only our own generated format; dangerous aliases matching the name cause workspace open to fail.
            // Never recurse, follow symlinks, or touch sibling databases or other backup-named files.
            protect_existing(&entry.path(), false)?;
        }
        Ok(())
    }

    pub(crate) fn check(&self) -> Result<()> {
        trusted_parent(&self.path)?;
        protect(&self._database, &self.path)?;
        for suffix in ["-wal", "-shm", "-journal"] {
            let path = appended(&self.path, suffix);
            // Inspect metadata only after connecting: closing any handle on the same inode releases SQLite's process-wide POSIX locks.
            // New sidecar files created by SQLite inherit tightened database permissions; reject if non-compliant rather than patching out-of-band.
            let metadata = match std::fs::symlink_metadata(&path) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if !metadata.is_file() || metadata.file_type().is_symlink() {
                return Err(conflict("SQLite sidecar file must be a regular file"));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if metadata.uid() != unsafe { libc::geteuid() }
                    || metadata.nlink() != 1
                    || metadata.mode() & 0o7777 != 0o600
                {
                    return Err(conflict(
                        "SQLite sidecar file must be exclusively owned by the current user with 0600 permissions",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// `VACUUM INTO` accepts an existing empty file; must be exclusively created with 0600 before SQLite writes to it.
pub(crate) async fn backup(pool: &sqlx::SqlitePool, path: &Path) -> Result<()> {
    trusted_parent(path)?;
    let file = options().create_new(true).open(path)?;
    protect(&file, path)?;
    let result = sqlx::query("VACUUM INTO ?")
        .bind(path.to_string_lossy().as_ref())
        .execute(pool)
        .await;
    if let Err(error) = result {
        protect(&file, path)?;
        std::fs::remove_file(path)?;
        return Err(error.into());
    }
    protect(&file, path)?;
    file.sync_all()?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use sqlx::Connection;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    #[test]
    fn only_a_group_without_anybody_else_is_private() {
        let accounts = "root:x:0:0::/root:/bin/sh\nann:x:1000:1000::/home/ann:/bin/sh\nbob:x:1001:1001::/home/bob:/bin/sh\neve:x:1002:100::/home/eve:/bin/sh\nmax:x:1003:100::/home/max:/bin/sh\n";
        let groups = "root:x:0:\nusers:x:100:\nann:x:1000:\nbob:x:1001:bob,ann\n";
        let private = |user| private_group_in(user, accounts, groups);
        assert_eq!(private(1000), Some(1000));
        assert_eq!(private(1001), None, "ann is a member too");
        assert_eq!(private(1002), None, "it is the group of max too");
        assert_eq!(private(1004), None, "an account that is not listed");
        assert_eq!(private_group_in(1000, accounts, "users:x:100:\n"), None);
        let twice = "ann:x:1000:\nteam:x:1000:bob\n";
        assert_eq!(private_group_in(1000, accounts, twice), None);
        assert_eq!(private_group_in(1000, "ann:x:oops\n:::\n\n", groups), None);
    }

    #[test]
    fn a_directory_that_a_group_may_write_to_needs_to_be_private() {
        let dir = tempfile::tempdir().unwrap();
        let place = dir.path().canonicalize().unwrap().join("project");
        std::fs::create_dir(&place).unwrap();
        std::fs::set_permissions(&place, std::fs::Permissions::from_mode(0o775)).unwrap();
        let metadata = std::fs::metadata(&place).unwrap();
        let private = private_group(metadata.uid()) == Some(metadata.gid());
        let opened = trusted_parent(&place.join("workspace.sqlite"));
        assert_eq!(opened.is_ok(), private);
        if let Err(error) = opened {
            assert!(error.to_string().contains(&*place.to_string_lossy()));
        }
        std::fs::set_permissions(&place, std::fs::Permissions::from_mode(0o757)).unwrap();
        assert!(trusted_parent(&place.join("workspace.sqlite")).is_err());
    }

    #[tokio::test]
    async fn sqlite_closed_sidecars_may_disappear_but_required_files_may_not() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let files = WorkspaceFiles::open(&path).unwrap();
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&path)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal);
        let mut connection = sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE lifecycle (value INTEGER)")
            .execute(&mut connection)
            .await
            .unwrap();
        let sidecars: Vec<_> = ["-wal", "-shm"]
            .into_iter()
            .map(|suffix| {
                let path = appended(&path, suffix);
                let file = super::options().open(&path).unwrap();
                assert_eq!(file.metadata().unwrap().nlink(), 1);
                (path, file)
            })
            .collect();
        // Keep the inspection handle open while closing SQLite to deterministically reproduce the delete window between open and fstat.
        connection.close().await.unwrap();
        for (path, file) in sidecars {
            assert_eq!(file.metadata().unwrap().nlink(), 0);
            assert!(!path.exists());
            protect_open_file(&file, &path, true).unwrap();
            assert!(protect(&file, &path).is_err());
        }
        files.check().unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(files.check().is_err());
        let lock_path = appended(&path, ".lockfile");
        std::fs::remove_file(&lock_path).unwrap();
        assert!(protect(&files._lock, &lock_path).is_err());
    }

    #[test]
    fn sidecar_removal_does_not_allow_replacement_or_linked_inodes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite-wal");
        let original = open_or_create(&path).unwrap();
        let alias = dir.path().join("alias");
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(protect_open_file(&original, &path, true).is_err());
        std::fs::remove_file(&path).unwrap();
        // Even if the path is gone, an inode with remaining aliases cannot be treated as a SQLite-deleted sidecar file.
        assert!(protect_open_file(&original, &path, true).is_err());
        std::fs::remove_file(&alias).unwrap();
        protect_open_file(&original, &path, true).unwrap();
        std::fs::write(&path, "replace file").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(protect_open_file(&original, &path, true).is_err());
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o644
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "replace file");
    }

    #[tokio::test]
    async fn backup_refuses_existing_files_and_symlinks_before_writing() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("original");
        std::fs::write(&target, "keep original").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
        let alias = dir.path().join("backup.sqlite");
        symlink(&target, &alias).unwrap();
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        for path in [&target, &alias] {
            assert!(backup(&pool, path).await.is_err());
        }
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep original");
        assert_eq!(
            std::fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o644
        );
        pool.close().await;
    }
}
