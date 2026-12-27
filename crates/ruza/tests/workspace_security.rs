#![cfg(any(target_os = "macos", target_os = "linux"))]
#[path = "support/schema_fixture.rs"]
mod schema_fixture;

use ruza::{Error, Registry, Runtime};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_owned();
    value.push(suffix);
    value.into()
}

fn assert_private(path: &Path) {
    assert_eq!(
        fs::symlink_metadata(path).unwrap().permissions().mode() & 0o777,
        0o600,
        "{}",
        path.display()
    );
}

async fn close(runtime: Runtime) {
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
}

fn child(path: &Path, mode: &str) {
    let result = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "workspace_security_child",
            "--ignored",
            "--nocapture",
        ])
        .env("RUZA_WORKSPACE_SECURITY_DB", path)
        .env("RUZA_WORKSPACE_SECURITY_MODE", mode)
        .status()
        .unwrap();
    assert!(
        result.success(),
        "workspace security subprocess failed: {mode}"
    );
}

#[test]
fn unix_files_and_migration_backup_are_private_under_umask_022() {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
    child(&dir.path().join("workspace.sqlite"), "permissions");
}

#[tokio::test]
async fn existing_private_wal_is_protected_before_cold_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    child(&path, "legacy_wal");
    let sentinel = "workspace-private-sentinel";
    assert!(
        fs::read(sibling(&path, "-wal"))
            .unwrap()
            .windows(sentinel.len())
            .any(|window| window == sentinel.as_bytes())
    );
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(runtime.list_threads().await.unwrap()[0].title, sentinel);
    for suffix in ["", "-wal", "-shm", ".lockfile"] {
        assert_private(&sibling(&path, suffix));
    }
    close(runtime).await;
}

#[tokio::test]
async fn retained_backup_protection_is_limited_to_this_database_and_rejects_aliases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let token = "a".repeat(32);
    let retained: Vec<_> = [
        "m2", "v3", "v12", "v13", "v14", "v15", "v16", "v17", "v18", "v19", "v20", "v21",
    ]
    .into_iter()
    .map(|version| sibling(&path, &format!(".pre-{version}-{token}.sqlite")))
    .collect();
    let neighboring = dir
        .path()
        .join(format!("neighbor.sqlite.pre-v12-{token}.sqlite"));
    let unrecognized = sibling(&path, ".pre-v12-user-copy.sqlite");
    let future_version = sibling(&path, &format!(".pre-v22-{token}.sqlite"));
    let nested = dir.path().join("nested");
    fs::create_dir(&nested).unwrap();
    let nested_backup = nested.join(format!("workspace.sqlite.pre-v12-{token}.sqlite"));
    let untouched = [&neighboring, &unrecognized, &future_version, &nested_backup];
    for file in retained.iter().chain(untouched.iter().copied()) {
        fs::write(file, "preserve synthetic backup original").unwrap();
        fs::set_permissions(file, fs::Permissions::from_mode(0o644)).unwrap();
    }
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    for file in &retained {
        assert_private(file);
        assert_eq!(
            fs::read_to_string(file).unwrap(),
            "preserve synthetic backup original"
        );
    }
    for file in &untouched {
        assert_eq!(
            fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o644
        );
    }
    close(runtime).await;
    let alias = sibling(&path, ".pre-v12-ffffffffffffffffffffffffffffffff.sqlite");
    for hardlink in [false, true] {
        if hardlink {
            fs::hard_link(&neighboring, &alias).unwrap();
        } else {
            symlink(&neighboring, &alias).unwrap();
        }
        assert!(Runtime::open(&path, Registry::new()).await.is_err());
        assert_eq!(
            fs::read_to_string(&neighboring).unwrap(),
            "preserve synthetic backup original"
        );
        assert_eq!(
            fs::metadata(&neighboring).unwrap().permissions().mode() & 0o777,
            0o644
        );
        fs::remove_file(&alias).unwrap();
    }
}

#[tokio::test]
async fn deleting_lockfile_does_not_release_database_inode_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    fs::remove_file(sibling(&path, ".lockfile")).unwrap();
    assert!(matches!(
        Runtime::open(&path, Registry::new()).await,
        Err(Error::Conflict(_))
    ));
    // SQLite or any other reader closing the same inode must not release the SDK's OFD lock.
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    sqlx::query("SELECT count(*) FROM threads")
        .fetch_one(&pool)
        .await
        .unwrap();
    pool.close().await;
    fs::remove_file(sibling(&path, ".lockfile")).unwrap();
    child(&path, "conflict");
    close(runtime).await;
    child(&path, "reopen");
}

#[tokio::test]
async fn sidecar_symlinks_and_hardlinks_are_rejected_without_changing_targets() {
    for suffix in [".lockfile", "-wal", "-shm", "-journal"] {
        for hardlink in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("workspace.sqlite");
            let target = dir.path().join("unrelated");
            fs::write(&target, "file that should not be modified").unwrap();
            fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).unwrap();
            if hardlink {
                fs::hard_link(&target, sibling(&path, suffix)).unwrap();
            } else {
                symlink(&target, sibling(&path, suffix)).unwrap();
            }
            assert!(Runtime::open(&path, Registry::new()).await.is_err());
            assert_eq!(
                fs::read_to_string(&target).unwrap(),
                "file that should not be modified"
            );
            assert_eq!(
                fs::metadata(&target).unwrap().permissions().mode() & 0o777,
                0o644
            );
        }
    }
}

#[tokio::test]
async fn writable_parent_and_fifo_lock_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o777)).unwrap();
    assert!(matches!(
        Runtime::open(&path, Registry::new()).await,
        Err(Error::Conflict(_))
    ));
    assert!(!path.exists());
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    use std::os::unix::ffi::OsStrExt;
    let fifo = std::ffi::CString::new(sibling(&path, ".lockfile").as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    assert!(Runtime::open(&path, Registry::new()).await.is_err());
}

#[test]
#[ignore = "parent test sets umask or checks the cross-process exclusive lock in a separate process"]
fn workspace_security_child() {
    let path = PathBuf::from(std::env::var_os("RUZA_WORKSPACE_SECURITY_DB").unwrap());
    let mode = std::env::var("RUZA_WORKSPACE_SECURITY_MODE").unwrap();
    // umask is process-global, so it may only be changed in this dedicated child process.
    unsafe {
        libc::umask(0o022);
    }
    if mode == "permissions" {
        // `status` waits until the fixture process really exits, so its SQLite threads can no longer delete the next stage's sidecar files.
        child(&path, "permissions_fixture");
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        if mode == "conflict" {
            assert!(matches!(
                Runtime::open(&path, Registry::new()).await,
                Err(Error::Conflict(_))
            ));
            return;
        }
        let sentinel = "workspace-private-sentinel";
        if mode != "permissions" {
            let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
            if mode == "reopen" {
                close(runtime).await;
                return;
            }
            runtime
                .create_thread(Some(sentinel.into()), None)
                .await
                .unwrap();
            if mode == "sidecar_live" {
                fs::write(sibling(&path, ".ready"), "sqlite-live").unwrap();
                while !sibling(&path, ".stop").exists() {
                    assert_eq!(runtime.list_threads().await.unwrap().len(), 1);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                close(runtime).await;
                return;
            }
            if mode == "legacy_wal" {
                for suffix in ["", "-wal", "-shm", ".lockfile"] {
                    fs::set_permissions(sibling(&path, suffix), fs::Permissions::from_mode(0o644))
                        .unwrap();
                }
                // Simulates an old process that exits without closing its SQLite connection, leaving synthetic private data in a real WAL.
                unsafe {
                    libc::_exit(0);
                }
            }
            assert_eq!(mode, "permissions_fixture");
            for suffix in ["", "-wal", "-shm", ".lockfile"] {
                assert_private(&sibling(&path, suffix));
            }
            close(runtime).await;
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
                .await
                .unwrap();
            schema_fixture::strip_v15(&pool).await;
            sqlx::query("ALTER TABLE retrieval_documents DROP COLUMN metadata")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("UPDATE threads SET data=json_remove(data,'$.archived')")
                .execute(&pool)
                .await
                .unwrap();
            for table in [
                "invocation_commands",
                "inbound_invocations",
                "child_invocations",
                "workspace_identity",
            ] {
                sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            sqlx::query("ALTER TABLE calls DROP COLUMN kind")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("PRAGMA user_version=11")
                .execute(&pool)
                .await
                .unwrap();
            // The fixture creates an empty sidecar next, so the real WAL must be fully checkpointed first.
            sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
                .execute(&pool)
                .await
                .unwrap();
            pool.close().await;
            return;
        }
        for suffix in ["", ".lockfile"] {
            fs::set_permissions(sibling(&path, suffix), fs::Permissions::from_mode(0o644)).unwrap();
        }
        for suffix in ["-wal", "-shm"] {
            fs::write(sibling(&path, suffix), []).unwrap();
            fs::set_permissions(sibling(&path, suffix), fs::Permissions::from_mode(0o644)).unwrap();
        }
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        for suffix in ["", "-wal", "-shm", ".lockfile"] {
            assert_private(&sibling(&path, suffix));
        }
        let backups: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|entry| {
                entry
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .contains(".pre-v12-")
            })
            .collect();
        assert_eq!(backups.len(), 1);
        assert_private(&backups[0]);
        assert!(
            fs::read(&backups[0])
                .unwrap()
                .windows(sentinel.len())
                .any(|window| window == sentinel.as_bytes())
        );
        close(runtime).await;
    });
}

#[tokio::test]
async fn live_workspace_keeps_sqlite_shm_lock_across_external_readers() {
    use std::os::fd::AsRawFd;
    use std::process::{Child, Stdio};
    use std::time::Instant;

    struct Process(Child);
    impl Drop for Process {
        fn drop(&mut self) {
            if self.0.try_wait().unwrap().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    fn assert_shm_lock(path: &Path, pid: u32) {
        let shm = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(sibling(path, "-shm"))
            .unwrap();
        // Pinned to SQLite 3 source: UNIX_SHM_DMS=(22+SQLITE_SHM_NLOCK)*4+SQLITE_SHM_NLOCK, NLOCK=8.
        let mut lock: libc::flock = unsafe { std::mem::zeroed() };
        lock.l_type = libc::F_WRLCK as _;
        lock.l_whence = libc::SEEK_SET as _;
        lock.l_start = 128;
        lock.l_len = 1;
        assert_eq!(
            unsafe { libc::fcntl(shm.as_raw_fd(), libc::F_GETLK, &mut lock) },
            0
        );
        assert_eq!(
            i64::from(lock.l_type),
            i64::from(libc::F_RDLCK),
            "active runtime's DMS lock must not be released by file permission check"
        );
        assert_eq!(lock.l_pid, pid as libc::pid_t);
    }

    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("workspace.sqlite");
    let log = fs::File::create(directory.path().join("worker.log")).unwrap();
    let mut worker = Process(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workspace_security_child",
                "--ignored",
                "--nocapture",
            ])
            .env("RUZA_WORKSPACE_SECURITY_DB", &database)
            .env("RUZA_WORKSPACE_SECURITY_MODE", "sidecar_live")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !sibling(&database, ".ready").exists() {
        assert!(
            worker.0.try_wait().unwrap().is_none(),
            "workspace process exited prematurely"
        );
        assert!(Instant::now() < deadline, "workspace startup timed out");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // This cross-process lock assertion deterministically catches open/close mistakes in the startup check without waiting for a sporadic SIGBUS.
    assert_shm_lock(&database, worker.0.id());
    for _ in 0..10 {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&database))
            .await
            .unwrap();
        let threads: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM threads")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(threads, 1);
        pool.close().await;
        assert!(
            worker.0.try_wait().unwrap().is_none(),
            "external SQLite connection must not corrupt shared memory mapping of active process"
        );
        assert_shm_lock(&database, worker.0.id());
    }
    fs::write(sibling(&database, ".stop"), "finish").unwrap();
    assert!(worker.0.wait().unwrap().success());
}
