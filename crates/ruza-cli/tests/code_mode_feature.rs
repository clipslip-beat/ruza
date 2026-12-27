#[cfg(not(feature = "code-mode"))]
#[test]
fn code_mode_flags_report_missing_build_capability() {
    use std::process::Command;
    for args in [
        vec!["--code-mode", "--offline", "exec", "hello"],
        vec!["exec", "--code-mode", "--offline", "hello"],
        vec!["serve", "--code-mode"],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_ruza"))
            .args(args)
            .env("RUZA_HOME", dir.path())
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(!output.status.success());
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(message.contains("--features code-mode"), "{message}");
        assert!(!dir.path().join("ruza.db").exists());
    }
}

#[cfg(not(feature = "code-mode-wasm"))]
#[test]
fn wasm_backend_is_explicit_and_reports_missing_build_capability() {
    use std::process::Command;
    for args in [
        vec![
            "--code-mode-wasm",
            "missing.wasm",
            "--offline",
            "exec",
            "hello",
        ],
        vec![
            "exec",
            "--code-mode-wasm",
            "missing.wasm",
            "--offline",
            "hello",
        ],
        vec!["serve", "--code-mode-wasm", "missing.wasm"],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_ruza"))
            .args(args)
            .env("RUZA_HOME", dir.path())
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(!output.status.success());
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(message.contains("--features code-mode-wasm"), "{message}");
        assert!(
            !message.contains("cannot load"),
            "the component must not be read: {message}"
        );
        assert!(!dir.path().join("ruza.db").exists());
    }
}

#[cfg(feature = "code-mode-wasm")]
#[test]
fn explicit_wasm_selection_loads_the_component_and_cannot_configure_a_remote_server() {
    use std::process::Command;
    let dir = tempfile::tempdir().unwrap();
    for args in [
        vec![
            "exec",
            "--code-mode-wasm",
            "missing.wasm",
            "--offline",
            "hello",
        ],
        vec!["serve", "--code-mode-wasm", "missing.wasm"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_ruza"))
            .args(args)
            .env("RUZA_HOME", dir.path())
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(!output.status.success());
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(
            message.contains("cannot load WebAssembly Code Mode component"),
            "{message}"
        );
    }
    let output = Command::new(env!("CARGO_BIN_EXE_ruza"))
        .args([
            "exec",
            "--code-mode-wasm",
            "missing.wasm",
            "--server",
            "http://127.0.0.1:1",
            "hello",
        ])
        .env("RUZA_HOME", dir.path())
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("enable it on the remote server"));
}
