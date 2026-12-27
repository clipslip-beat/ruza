#![cfg(feature = "iroh")]

use ruza_server::iroh::key::load_or_create;
#[cfg(unix)]
use std::sync::{Arc, Barrier};
use std::{io, path::Path, time::Duration};

#[cfg(unix)]
fn private_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

#[cfg(unix)]
#[test]
fn first_creation_and_reuse_preserve_identity_and_private_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.key");
    let first = load_or_create(&path).unwrap();
    let saved = std::fs::read(&path).unwrap();
    assert_eq!(saved.len(), 32);
    assert!(saved == first.to_bytes());
    let second = load_or_create(&path).unwrap();
    assert!(
        first.to_bytes() == second.to_bytes(),
        "reusing key must not change identity"
    );
    assert!(
        saved == std::fs::read(&path).unwrap(),
        "reading must not modify the original key"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[cfg(unix)]
#[test]
fn malformed_key_lengths_are_rejected_without_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.key");
    for length in [0_usize, 1, 31, 33, 64, 1024 * 1024] {
        let original = vec![b'Q'; length];
        std::fs::write(&path, &original).unwrap();
        private_permissions(&path);
        assert!(
            matches!(load_or_create(&path), Err(error) if error.kind() == io::ErrorKind::InvalidData)
        );
        assert!(
            std::fs::read(&path).unwrap() == original,
            "corrupted key must not be overwritten"
        );
    }
}

#[cfg(unix)]
#[test]
fn permissive_or_non_read_write_modes_are_rejected_without_chmod() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.key");
    let original = load_or_create(&path).unwrap().to_bytes();
    for mode in [0o644_u32, 0o640, 0o660, 0o400, 0o700] {
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            matches!(load_or_create(&path), Err(error) if error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            mode
        );
        assert!(std::fs::read(&path).unwrap() == original);
    }
}

#[cfg(unix)]
#[test]
fn existing_and_dangling_symlinks_are_rejected_without_touching_targets() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("real.key");
    let original = load_or_create(&target).unwrap().to_bytes();
    let existing_link = dir.path().join("linked.key");
    symlink(&target, &existing_link).unwrap();
    assert!(load_or_create(&existing_link).is_err());
    assert!(std::fs::read(&target).unwrap() == original);
    assert!(
        std::fs::symlink_metadata(&existing_link)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    let absent = dir.path().join("absent.key");
    let dangling = dir.path().join("dangling.key");
    symlink(&absent, &dangling).unwrap();
    assert!(load_or_create(&dangling).is_err());
    assert!(!absent.exists());
    assert!(
        std::fs::symlink_metadata(&dangling)
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[cfg(unix)]
#[test]
fn concurrent_create_new_never_overwrites_or_returns_different_identities() {
    let dir = tempfile::tempdir().unwrap();
    let path = Arc::new(dir.path().join("identity.key"));
    let barrier = Arc::new(Barrier::new(8));
    let workers = (0..8)
        .map(|_| {
            let path = path.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                load_or_create(&path)
            })
        })
        .collect::<Vec<_>>();
    let results = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    let stored = load_or_create(&path).unwrap();
    let mut successes = 0;
    for result in results {
        match result {
            Ok(key) => {
                successes += 1;
                assert!(
                    key.to_bytes() == stored.to_bytes(),
                    "concurrent creation must not return different identities"
                );
            }
            // A reader racing ahead of the creator's full write may fail explicitly; it must never silently switch to another key.
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::InvalidData),
        }
    }
    assert!(successes >= 1);
    assert!(std::fs::read(&*path).unwrap() == stored.to_bytes());
}

#[cfg(not(unix))]
#[test]
fn unsupported_platform_rejects_without_creating_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.key");
    assert!(
        matches!(load_or_create(&path), Err(error) if error.kind() == io::ErrorKind::Unsupported)
    );
    assert!(
        !path.exists(),
        "unsupported platform must not create key file"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cli_creation_under_restrictive_umask_preserves_reusable_private_identity() {
    use std::os::unix::fs::PermissionsExt;

    for mask in [0o200, 0o777] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.key");
        let mut command = cli(dir.path(), &path);
        configure_pre_bind_failure(&mut command);
        // Set umask only in a fresh child process so shared parent state used by concurrent tests stays untouched.
        unsafe {
            command.pre_exec(move || {
                libc::umask(mask);
                Ok(())
            });
        }
        let output = bounded_output(command).await;
        assert_relay_parse_failure(&output);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600,
            "initial creation must ensure permissions required for subsequent reads"
        );
        let original = load_or_create(&path).unwrap().to_bytes();
        let mut command = cli(dir.path(), &path);
        configure_pre_bind_failure(&mut command);
        let output = bounded_output(command).await;
        assert_relay_parse_failure(&output);
        assert!(
            std::fs::read(&path).unwrap() == original,
            "restart must not replace existing identity"
        );
        assert!(!dir.path().join("workspace.sqlite").exists());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn cli_default_identity_is_scoped_to_each_database_in_the_same_directory() {
    let dir = tempfile::tempdir().unwrap();
    let mut identities = Vec::new();
    for name in ["first.sqlite", "second.sqlite"] {
        let database = dir.path().join(name);
        let key = dir.path().join(format!("{name}.iroh.key"));
        let mut command = cli_for_database(dir.path(), &database);
        configure_pre_bind_failure(&mut command);
        let output = bounded_output(command).await;
        assert_relay_parse_failure(&output);
        assert!(
            key.exists(),
            "default key must belong to the specified database"
        );
        assert!(
            !database.exists(),
            "invalid relay argument should be rejected before opening the database"
        );
        identities.push((key.clone(), load_or_create(&key).unwrap().public()));
    }
    assert_ne!(
        identities[0].1, identities[1].1,
        "separate databases must not accidentally share the same public key identity"
    );
    for (key, identity) in identities {
        assert_eq!(load_or_create(&key).unwrap().public(), identity);
    }
    assert!(!dir.path().join("ruza-iroh.key").exists());
}

#[tokio::test]
async fn cli_rejects_missing_or_empty_token_and_empty_allowlist_before_key_creation() {
    for (token, allow, expected) in [
        (
            None,
            true,
            "iroh requires a non-empty token and an allowlist",
        ),
        (Some(""), true, "the access token must not be empty"),
        (
            Some("test-transport-token"),
            false,
            "iroh requires a non-empty token and an allowlist",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.key");
        let mut command = cli(dir.path(), &path);
        if let Some(token) = token {
            command
                .args(["--token-env", "RUZA_IROH_TEST_TOKEN"])
                .env("RUZA_IROH_TEST_TOKEN", token);
        }
        if allow {
            command
                .arg("--iroh-allow")
                .arg(iroh::SecretKey::generate().public().to_string());
        }
        let output = bounded_output(command).await;
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "CLI should clearly explain the rejection reason"
        );
        assert!(
            !path.exists(),
            "invalid admission arguments must not create an identity key"
        );
        assert!(!dir.path().join("workspace.sqlite").exists());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn cli_key_errors_and_pre_bind_failures_never_print_private_material() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.key");
    for valid_length in [false, true] {
        let original = vec![b'Q'; if valid_length { 32 } else { 64 }];
        std::fs::write(&path, &original).unwrap();
        private_permissions(&path);
        let mut command = cli(dir.path(), &path);
        configure_pre_bind_failure(&mut command);
        let output = bounded_output(command).await;
        assert!(!output.status.success());
        for bytes in [&output.stdout, &output.stderr] {
            let text = String::from_utf8_lossy(bytes);
            assert!(
                !text.contains(&"Q".repeat(32)),
                "output must not contain raw private key"
            );
            assert!(
                !text.contains(&"51".repeat(32)),
                "output must not contain hex private key"
            );
            assert!(
                !text.contains("test-transport-token"),
                "output must not contain token"
            );
        }
        assert!(std::fs::read(&path).unwrap() == original);
    }
}

fn cli(directory: &Path, key: &Path) -> tokio::process::Command {
    let mut command = cli_for_database(directory, &directory.join("workspace.sqlite"));
    command.arg("--iroh-key").arg(key);
    command
}

fn cli_for_database(directory: &Path, database: &Path) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_ruza"));
    command
        .env_clear()
        .current_dir(directory)
        .args(["serve", "--database"])
        .arg(database)
        .args(["--bind", "127.0.0.1:0", "--iroh"])
        .kill_on_drop(true);
    command
}

#[cfg(unix)]
fn configure_pre_bind_failure(command: &mut tokio::process::Command) {
    command
        .args([
            "--token-env",
            "RUZA_IROH_TEST_TOKEN",
            "--iroh-relay-url",
            "invalid relay URL",
        ])
        .env("RUZA_IROH_TEST_TOKEN", "test-transport-token")
        .arg("--iroh-allow")
        .arg(iroh::SecretKey::generate().public().to_string());
}

#[cfg(unix)]
fn assert_relay_parse_failure(output: &std::process::Output) {
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("Failed to parse relay URL"),
        "key should be created or read before rejecting invalid relay URL prior to networking"
    );
}

async fn bounded_output(mut command: tokio::process::Command) -> std::process::Output {
    tokio::time::timeout(Duration::from_secs(10), command.output())
        .await
        .expect("rejecting invalid arguments should not wait for network connection")
        .expect("failed to start test CLI")
}

#[cfg(unix)]
#[tokio::test]
async fn fifo_key_is_rejected_without_waiting_for_a_writer() {
    use std::os::unix::{ffi::OsStrExt, fs::FileTypeExt};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.fifo");
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    // Create the test FIFO only in a temporary directory; never write keys or connect to external endpoints.
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    let mut command = cli(dir.path(), &path);
    command
        .args(["--token-env", "RUZA_IROH_TEST_TOKEN"])
        .env("RUZA_IROH_TEST_TOKEN", "test-transport-token")
        .arg("--iroh-allow")
        .arg(iroh::SecretKey::generate().public().to_string());
    let output = bounded_output(command).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("key must be a regular file"));
    assert!(
        std::fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_fifo()
    );
}
