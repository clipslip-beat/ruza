//! Shared helper for tests that reopen a workspace inside the same process.

use std::{fs::TryLockError, path::Path, time::Duration};

/// Waits until a dropped runtime has released the exclusive workspace lock.
///
/// Dropping the last handle releases the lock only after in-flight background tasks exit,
/// so reopening immediately can race with them on slower machines.
pub async fn wait_for_release(database: impl AsRef<Path>) {
    // The runtime locks next to the canonical database path, so resolve aliases the same way.
    let database = std::fs::canonicalize(database.as_ref()).expect("workspace database must exist");
    let mut lockfile = database.into_os_string();
    lockfile.push(".lockfile");
    for _ in 0..500 {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lockfile)
            .expect("workspace lockfile must exist after the first open");
        match file.try_lock() {
            // Closing the probe handle releases the lock again before the real reopen.
            Ok(()) => return,
            Err(TryLockError::WouldBlock) => tokio::time::sleep(Duration::from_millis(10)).await,
            Err(TryLockError::Error(error)) => panic!("cannot probe workspace lock: {error}"),
        }
    }
    panic!("workspace lock is still held 5s after the runtime was dropped");
}
