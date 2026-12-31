use notify::{RecursiveMode, Watcher};
use std::{
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::mpsc,
};

pub async fn run(project: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let project = project.canonicalize()?;
    let manifest = project.join("Cargo.toml");
    if !manifest.is_file() {
        return Err("project is missing Cargo.toml".into());
    }
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let mut watcher = notify::recommended_watcher(move |event| {
        let _ = events_tx.send(event);
    })?;
    watcher.watch(&project.join("src"), RecursiveMode::Recursive)?;
    watcher.watch(&manifest, RecursiveMode::NonRecursive)?;
    let mut child: Option<Child> = None;
    let signal = shutdown_signal();
    tokio::pin!(signal);
    let initial =
        tokio::select! { _ = &mut signal => return Ok(()), result = build(&project) => result? };
    if let Some(executable) = initial {
        child = Some(start(&project, &executable)?);
    }
    loop {
        tokio::select! {
            _ = &mut signal => {
                if let Some(mut old) = child.take() {
                    stop(&mut old, Duration::from_secs(15)).await?;
                }
                return Ok(());
            }
            exited = wait_child(&mut child) => {
                let status = exited?;
                child = None;
                if status.success() {
                    eprintln!("server process exited ({status}); waiting for source changes");
                } else {
                    eprintln!("server process crashed ({status}); waiting for source changes");
                }
            }
            event = events_rx.recv() => {
                match event {
                    Some(Ok(event)) if matches!(event.kind, notify::EventKind::Create(_) | notify::EventKind::Modify(_) | notify::EventKind::Remove(_)) => {}
                    Some(Ok(_)) => continue,
                    Some(Err(error)) => return Err(error.into()),
                    None => return Err("file watcher interrupted".into()),
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
                while events_rx.try_recv().is_ok() {}
                let built = tokio::select! {
                    _ = &mut signal => {
                        if let Some(mut old) = child.take() {
                            stop(&mut old, Duration::from_secs(15)).await?;
                        }
                        return Ok(());
                    }
                    result = build(&project) => result?,
                };
                if let Some(executable) = built {
                    if let Some(mut old) = child.take() {
                        stop(&mut old, Duration::from_secs(15)).await?;
                    }
                    child = Some(start(&project, &executable)?);
                }
            }
        }
    }
}

async fn wait_child(child: &mut Option<Child>) -> std::io::Result<ExitStatus> {
    match child.as_mut() {
        Some(running) => running.wait().await,
        None => std::future::pending().await,
    }
}

async fn build(project: &Path) -> Result<Option<PathBuf>, Box<dyn std::error::Error>> {
    // Progress and compiler errors go straight to the terminal: a first build takes minutes.
    let output = Command::new("cargo")
        .args(["build", "--message-format=json-render-diagnostics"])
        .current_dir(project)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?
        .wait_with_output()
        .await?;
    if !output.status.success() {
        eprintln!("build failed; waiting for source changes");
        return Ok(None);
    }
    let executables: Vec<PathBuf> = output
        .stdout
        .split(|b| *b == b'\n')
        .filter_map(|line| serde_json::from_slice::<serde_json::Value>(line).ok())
        .filter(|v| {
            v["reason"] == "compiler-artifact"
                && v["target"]["kind"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|k| k == "bin"))
        })
        .filter_map(|v| v["executable"].as_str().map(PathBuf::from))
        .collect();
    if executables.len() != 1 {
        return Err("project must produce exactly one executable".into());
    }
    Ok(executables.into_iter().next())
}

fn start(project: &Path, executable: &Path) -> std::io::Result<Child> {
    Command::new(executable)
        .current_dir(project)
        .stdin(Stdio::null())
        .spawn()
}

async fn stop(child: &mut Child, timeout: Duration) -> Result<(), Box<dyn std::error::Error>> {
    if child.try_wait()?.is_some() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        let pid = child.id().ok_or("server process does not exist")?;
        // Only signal the child process currently being managed.
        if unsafe { libc::kill(pid as i32, libc::SIGTERM) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let status = tokio::time::timeout(timeout, child.wait())
            .await
            .map_err(|_| "server shutdown timed out, new process not started")??;
        if !status.success() && status.signal() != Some(libc::SIGTERM) {
            return Err("server failed to exit cleanly, new process not started".into());
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = timeout;
        Err("graceful stop of dev server is not supported on this platform".into())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_timeout_does_not_kill_unresponsive_process() {
        let mut child = Command::new("sh")
            .args(["-c", "trap '' TERM; exec sleep 30"])
            .spawn()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(stop(&mut child, Duration::from_millis(50)).await.is_err());
        assert!(child.try_wait().unwrap().is_none());
        child.kill().await.unwrap();
    }

    #[tokio::test]
    async fn stop_accepts_default_sigterm_exit() {
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        stop(&mut child, Duration::from_secs(2)).await.unwrap();
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut terminate) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
