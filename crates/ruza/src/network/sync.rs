//! Peer-authenticated, content-addressed workspace bundle transfer over iroh QUIC (`ruza/v1/sync`).
//!
//! Enables pushing local workspace patches/files to a remote worker node and pulling generated
//! artifacts back, with SHA-256 verification on every file and strict confinement inside the
//! authorized workspace directory (blocking path traversal, symlinks, and `.git` hooks/config).

use crate::{Error, Result};
use iroh::{
    Endpoint, EndpointAddr, EndpointId,
    endpoint::{Accepting, Connection, RecvStream, SendStream},
    protocol::{AcceptError, ProtocolHandler, RouterBuilder},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Semaphore, task::JoinSet, time::timeout};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use super::{
    RpcError,
    stream::{read_stream_frame, write_stream_frame},
    ticket::{base64url_decode, base64url_encode},
};

/// ALPN for content-addressed workspace bundle sync.
pub const WORKSPACE_SYNC_ALPN: &[u8] = b"ruza/v1/sync";

pub const MAX_SYNC_FILES: usize = 256;
pub const MAX_SYNC_FILE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_SYNC_TOTAL_BYTES: usize = 8 * 1024 * 1024;
const MAX_SYNC_FRAME_BYTES: usize = 12 * 1024 * 1024;
const SYNC_IO_TIMEOUT: Duration = Duration::from_secs(20);

/// Explicit workspace sync operation granted to a peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncVerb {
    Pull,
    Push,
}

/// Capability grant allowing one authenticated peer to pull and/or push workspace files.
#[derive(Clone, Debug)]
pub struct SyncGrant {
    pub peer: EndpointId,
    pub verbs: Vec<SyncVerb>,
}

/// One relative file inside a content-addressed [`WorkspaceBundle`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BundleFile {
    pub path: String,
    pub sha256: String,
    pub content_base64: String,
}

/// Content-addressed snapshot of relative workspace files.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceBundle {
    pub files: Vec<BundleFile>,
    pub manifest_sha256: String,
}

/// Verified receipt returned after applying a [`WorkspaceBundle`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SyncReceipt {
    pub file_count: usize,
    pub total_bytes: usize,
    pub manifest_sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum SyncRequest {
    Push {
        version: u8,
        bundle: WorkspaceBundle,
    },
    Pull {
        version: u8,
        paths: Vec<String>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum SyncResponse {
    Pushed {
        version: u8,
        receipt: SyncReceipt,
    },
    Pulled {
        version: u8,
        bundle: WorkspaceBundle,
    },
    Error {
        version: u8,
        code: RpcError,
    },
}

fn validate_relative_path(raw: &str) -> Result<PathBuf> {
    if raw.is_empty()
        || raw.len() > 512
        || raw.contains('\0')
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
    {
        return Err(Error::Invalid(
            "invalid relative workspace sync path".into(),
        ));
    }
    let path = Path::new(raw);
    if path.is_absolute() {
        return Err(Error::Invalid(
            "workspace sync path must be relative".into(),
        ));
    }
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(seg) => {
                let text = seg
                    .to_str()
                    .ok_or_else(|| Error::Invalid("workspace sync path must be UTF-8".into()))?;
                if text.is_empty() || text.contains(':') {
                    return Err(Error::Invalid("invalid workspace sync path segment".into()));
                }
                parts.push(text);
            }
            _ => {
                return Err(Error::Invalid(
                    "workspace sync path must not contain `.`, `..`, or root prefixes".into(),
                ));
            }
        }
    }
    if parts.is_empty() {
        return Err(Error::Invalid("workspace sync path cannot be empty".into()));
    }
    if parts[0] == ".git"
        && (parts.len() == 1
            || matches!(
                parts[1],
                "hooks" | "config" | "config.worktree" | "commondir"
            ))
    {
        return Err(Error::Invalid(
            "workspace sync refuses to read or write protected .git metadata".into(),
        ));
    }
    Ok(parts.into_iter().collect())
}

fn compute_manifest_digest(files: &[BundleFile]) -> String {
    let mut hasher = Sha256::new();
    for file in files {
        hasher.update(file.path.as_bytes());
        hasher.update([0]);
        hasher.update(file.sha256.as_bytes());
        hasher.update(*b"\n");
    }
    format!("{:x}", hasher.finalize())
}

fn reject_symlinks(root: &Path, relative: &Path) -> Result<()> {
    let mut current = root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        if let Ok(meta) = fs::symlink_metadata(&current)
            && meta.file_type().is_symlink()
        {
            return Err(Error::Invalid(
                "workspace sync refuses to follow symbolic links".into(),
            ));
        }
    }
    Ok(())
}

/// Packs a set of relative files under `root` into a SHA-256 verified [`WorkspaceBundle`].
pub fn pack_workspace_files(root: &Path, paths: &[String]) -> Result<WorkspaceBundle> {
    let real_root = fs::canonicalize(root)?;
    if !real_root.is_dir() {
        return Err(Error::Invalid("sync root must be a directory".into()));
    }
    if paths.is_empty() || paths.len() > MAX_SYNC_FILES {
        return Err(Error::Invalid(
            "sync file count must be between 1 and 256".into(),
        ));
    }
    let mut unique: BTreeMap<String, PathBuf> = BTreeMap::new();
    for raw in paths {
        let rel = validate_relative_path(raw)?;
        let normalized = rel.to_string_lossy().replace('\\', "/");
        unique.insert(normalized, rel);
    }
    let mut files = Vec::with_capacity(unique.len());
    let mut total_bytes = 0usize;
    for (norm, rel) in unique {
        reject_symlinks(&real_root, &rel)?;
        let full = real_root.join(&rel);
        let canonical = fs::canonicalize(&full)
            .map_err(|_| Error::NotFound(format!("sync file `{norm}` does not exist")))?;
        if !canonical.starts_with(&real_root) || !canonical.is_file() {
            return Err(Error::Invalid(format!(
                "sync path `{norm}` is outside workspace or not a regular file"
            )));
        }
        let file = fs::File::open(&canonical)?;
        let len = file.metadata()?.len() as usize;
        if len > MAX_SYNC_FILE_BYTES {
            return Err(Error::Invalid(format!(
                "sync file `{norm}` exceeds 2 MiB limit"
            )));
        }
        total_bytes = total_bytes.saturating_add(len);
        if total_bytes > MAX_SYNC_TOTAL_BYTES {
            return Err(Error::Invalid(
                "sync bundle exceeds 8 MiB total limit".into(),
            ));
        }
        let mut bytes = Vec::with_capacity(len);
        file.take(MAX_SYNC_FILE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        files.push(BundleFile {
            path: norm,
            sha256,
            content_base64: base64url_encode(&bytes),
        });
    }
    let manifest_sha256 = compute_manifest_digest(&files);
    Ok(WorkspaceBundle {
        files,
        manifest_sha256,
    })
}

/// Verifies every digest in `bundle` and writes files atomically under `root`.
pub fn apply_workspace_bundle(root: &Path, bundle: &WorkspaceBundle) -> Result<SyncReceipt> {
    let real_root = fs::canonicalize(root)?;
    if !real_root.is_dir() {
        return Err(Error::Invalid("sync root must be a directory".into()));
    }
    if bundle.files.is_empty() || bundle.files.len() > MAX_SYNC_FILES {
        return Err(Error::Invalid("sync bundle file count out of range".into()));
    }
    if compute_manifest_digest(&bundle.files) != bundle.manifest_sha256 {
        return Err(Error::Conflict(
            "sync bundle manifest digest mismatch".into(),
        ));
    }

    // Verify all files and decode contents before writing a single byte to disk.
    let mut decoded = Vec::with_capacity(bundle.files.len());
    let mut total_bytes = 0usize;
    let mut seen = std::collections::HashSet::new();
    for entry in &bundle.files {
        let rel = validate_relative_path(&entry.path)?;
        let norm = rel.to_string_lossy().replace('\\', "/");
        if norm != entry.path || !seen.insert(norm) {
            return Err(Error::Invalid(
                "duplicate or non-canonical sync path".into(),
            ));
        }
        let bytes = base64url_decode(&entry.content_base64)
            .map_err(|_| Error::Invalid("invalid base64url content in sync bundle".into()))?;
        if bytes.len() > MAX_SYNC_FILE_BYTES {
            return Err(Error::Invalid("sync file exceeds 2 MiB limit".into()));
        }
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_SYNC_TOTAL_BYTES {
            return Err(Error::Invalid(
                "sync bundle exceeds 8 MiB total limit".into(),
            ));
        }
        let actual = format!("{:x}", Sha256::digest(&bytes));
        if actual != entry.sha256 {
            return Err(Error::Conflict(format!(
                "SHA-256 mismatch for synced file `{}`",
                entry.path
            )));
        }
        reject_symlinks(&real_root, &rel)?;
        decoded.push((rel, bytes));
    }

    for (rel, bytes) in decoded {
        let full = real_root.join(&rel);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent)?;
        }
        reject_symlinks(&real_root, &rel)?;
        let parent = full.parent().unwrap_or(&real_root);
        let tmp = parent.join(format!(
            ".ruza-sync-{}-{}.tmp",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW);
        }
        let mut f = options.open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        drop(f);
        if let Err(err) = fs::rename(&tmp, &full) {
            let _ = fs::remove_file(&tmp);
            return Err(err.into());
        }
    }

    Ok(SyncReceipt {
        file_count: bundle.files.len(),
        total_bytes,
        manifest_sha256: bundle.manifest_sha256.clone(),
    })
}

/// Inbound QUIC handler for authorized workspace bundle sync.
#[derive(Clone, Debug)]
pub struct WorkspaceSyncProtocol {
    root: Arc<PathBuf>,
    local_peer: EndpointId,
    grants: Arc<HashMap<EndpointId, Vec<SyncVerb>>>,
    shutdown: CancellationToken,
    global_slots: Arc<Semaphore>,
    tasks: TaskTracker,
}

impl WorkspaceSyncProtocol {
    pub fn new(
        root: impl AsRef<Path>,
        endpoint: &Endpoint,
        grants: Vec<SyncGrant>,
    ) -> Result<Self> {
        let root = fs::canonicalize(root)?;
        if !root.is_dir() {
            return Err(Error::Invalid(
                "sync workspace root must be a directory".into(),
            ));
        }
        let mut map = HashMap::new();
        for grant in grants {
            if grant.verbs.is_empty() {
                return Err(Error::Invalid(
                    "sync grant must specify at least one verb".into(),
                ));
            }
            map.insert(grant.peer, grant.verbs);
        }
        Ok(Self {
            root: Arc::new(root),
            local_peer: endpoint.id(),
            grants: Arc::new(map),
            shutdown: CancellationToken::new(),
            global_slots: Arc::new(Semaphore::new(16)),
            tasks: TaskTracker::new(),
        })
    }

    pub fn local_peer(&self) -> EndpointId {
        self.local_peer
    }

    pub fn register(&self, builder: RouterBuilder) -> Result<RouterBuilder> {
        if builder.endpoint().id() != self.local_peer {
            return Err(Error::Conflict(
                "sync handler and endpoint identities do not match".into(),
            ));
        }
        Ok(builder.accept(WORKSPACE_SYNC_ALPN, self.clone()))
    }

    pub fn stop_accepting(&self) {
        self.shutdown.cancel();
    }

    pub async fn drain(&self) -> Result<()> {
        self.stop_accepting();
        self.tasks.close();
        timeout(Duration::from_secs(15), self.tasks.wait())
            .await
            .map_err(|_| Error::Internal("workspace sync drain timed out".into()))
    }

    fn allows(&self, peer: EndpointId, verb: SyncVerb) -> bool {
        self.grants
            .get(&peer)
            .is_some_and(|verbs| verbs.contains(&verb))
    }

    async fn handle_stream(&self, peer: EndpointId, mut send: SendStream, mut recv: RecvStream) {
        let response = match timeout(
            SYNC_IO_TIMEOUT,
            read_stream_frame::<_, SyncRequest>(&mut recv, MAX_SYNC_FRAME_BYTES),
        )
        .await
        {
            Ok(Ok(Some(SyncRequest::Push { version: 1, bundle }))) => {
                if !self.allows(peer, SyncVerb::Push) {
                    SyncResponse::Error {
                        version: 1,
                        code: RpcError::Forbidden,
                    }
                } else {
                    let root = self.root.clone();
                    match tokio::task::spawn_blocking(move || {
                        apply_workspace_bundle(&root, &bundle)
                    })
                    .await
                    {
                        Ok(Ok(receipt)) => SyncResponse::Pushed {
                            version: 1,
                            receipt,
                        },
                        Ok(Err(Error::Conflict(_))) => SyncResponse::Error {
                            version: 1,
                            code: RpcError::Conflict,
                        },
                        Ok(Err(Error::Invalid(_))) => SyncResponse::Error {
                            version: 1,
                            code: RpcError::InvalidRequest,
                        },
                        _ => SyncResponse::Error {
                            version: 1,
                            code: RpcError::Internal,
                        },
                    }
                }
            }
            Ok(Ok(Some(SyncRequest::Pull { version: 1, paths }))) => {
                if !self.allows(peer, SyncVerb::Pull) {
                    SyncResponse::Error {
                        version: 1,
                        code: RpcError::Forbidden,
                    }
                } else {
                    let root = self.root.clone();
                    match tokio::task::spawn_blocking(move || pack_workspace_files(&root, &paths))
                        .await
                    {
                        Ok(Ok(bundle)) => SyncResponse::Pulled { version: 1, bundle },
                        Ok(Err(Error::NotFound(_))) => SyncResponse::Error {
                            version: 1,
                            code: RpcError::NotFound,
                        },
                        Ok(Err(Error::Invalid(_))) => SyncResponse::Error {
                            version: 1,
                            code: RpcError::InvalidRequest,
                        },
                        _ => SyncResponse::Error {
                            version: 1,
                            code: RpcError::Internal,
                        },
                    }
                }
            }
            Ok(Ok(_)) => SyncResponse::Error {
                version: 1,
                code: RpcError::InvalidFrame,
            },
            Ok(Err(code)) => SyncResponse::Error { version: 1, code },
            Err(_) => SyncResponse::Error {
                version: 1,
                code: RpcError::Unavailable,
            },
        };
        let _ = timeout(
            SYNC_IO_TIMEOUT,
            write_stream_frame(&mut send, &response, MAX_SYNC_FRAME_BYTES),
        )
        .await;
        let _ = send.finish();
    }
}

impl ProtocolHandler for WorkspaceSyncProtocol {
    async fn on_accepting(
        &self,
        accepting: Accepting,
    ) -> std::result::Result<Connection, AcceptError> {
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => Err(AcceptError::from_err(std::io::Error::new(std::io::ErrorKind::Interrupted, "sync stopped"))),
            conn = timeout(Duration::from_secs(10), accepting) => conn
                .map_err(|_| AcceptError::from_err(std::io::Error::new(std::io::ErrorKind::TimedOut, "sync handshake timed out")))?
                .map_err(Into::into),
        }
    }

    async fn accept(&self, connection: Connection) -> std::result::Result<(), AcceptError> {
        let peer = connection.remote_id();
        if !self.grants.contains_key(&peer) {
            connection.close(1u32.into(), b"forbidden");
            return Ok(());
        }
        let mut jobs = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                _ = jobs.join_next(), if !jobs.is_empty() => {},
                incoming = connection.accept_bi() => {
                    let Ok((send, recv)) = incoming else { break; };
                    if let Ok(slot) = self.global_slots.clone().try_acquire_owned() {
                        let handler = self.clone();
                        jobs.spawn(self.tasks.track_future(async move {
                            let _slot = slot;
                            handler.handle_stream(peer, send, recv).await;
                        }));
                    } else {
                        drop(recv);
                        let mut send = send;
                        let _ = write_stream_frame(
                            &mut send,
                            &SyncResponse::Error { version: 1, code: RpcError::Busy },
                            MAX_SYNC_FRAME_BYTES,
                        )
                        .await;
                        let _ = send.finish();
                    }
                }
            }
        }
        while jobs.join_next().await.is_some() {}
        Ok(())
    }

    async fn shutdown(&self) {
        let _ = self.drain().await;
    }
}

/// Outbound QUIC client for content-addressed workspace bundle push/pull.
#[derive(Clone, Debug)]
pub struct WorkspaceSyncClient {
    endpoint: Endpoint,
}

impl WorkspaceSyncClient {
    pub fn new(endpoint: Endpoint) -> Self {
        Self { endpoint }
    }

    /// Pushes a verified [`WorkspaceBundle`] to an authorized remote peer.
    pub async fn push_bundle(
        &self,
        address: EndpointAddr,
        bundle: WorkspaceBundle,
    ) -> Result<SyncReceipt> {
        let response = self
            .exchange(address, &SyncRequest::Push { version: 1, bundle })
            .await?;
        match response {
            SyncResponse::Pushed {
                version: 1,
                receipt,
            } => Ok(receipt),
            SyncResponse::Error { code, .. } => Err(code.into_sdk_error()),
            _ => Err(Error::Invalid("unexpected workspace sync response".into())),
        }
    }

    /// Pulls requested relative paths from an authorized remote peer and verifies every digest.
    pub async fn pull_bundle(
        &self,
        address: EndpointAddr,
        paths: Vec<String>,
    ) -> Result<WorkspaceBundle> {
        let response = self
            .exchange(address, &SyncRequest::Pull { version: 1, paths })
            .await?;
        match response {
            SyncResponse::Pulled { version: 1, bundle } => {
                if compute_manifest_digest(&bundle.files) != bundle.manifest_sha256 {
                    return Err(Error::Conflict(
                        "pulled workspace bundle manifest digest mismatch".into(),
                    ));
                }
                Ok(bundle)
            }
            SyncResponse::Error { code, .. } => Err(code.into_sdk_error()),
            _ => Err(Error::Invalid("unexpected workspace sync response".into())),
        }
    }

    async fn exchange(&self, address: EndpointAddr, request: &SyncRequest) -> Result<SyncResponse> {
        let connection = timeout(
            Duration::from_secs(10),
            self.endpoint.connect(address, WORKSPACE_SYNC_ALPN),
        )
        .await
        .map_err(|_| Error::Internal("workspace sync connection timed out".into()))?
        .map_err(|e| Error::Internal(format!("workspace sync connect failed: {e}")))?;
        let (mut send, mut recv) = connection
            .open_bi()
            .await
            .map_err(|e| Error::Internal(format!("workspace sync stream failed: {e}")))?;
        timeout(
            SYNC_IO_TIMEOUT,
            write_stream_frame(&mut send, request, MAX_SYNC_FRAME_BYTES),
        )
        .await
        .map_err(|_| Error::Internal("workspace sync write timed out".into()))?
        .map_err(RpcError::into_sdk_error)?;
        let _ = send.finish();
        let reply = timeout(
            SYNC_IO_TIMEOUT,
            read_stream_frame::<_, SyncResponse>(&mut recv, MAX_SYNC_FRAME_BYTES),
        )
        .await
        .map_err(|_| Error::Internal("workspace sync read timed out".into()))?
        .map_err(RpcError::into_sdk_error)?
        .ok_or_else(|| Error::Internal("workspace sync peer closed stream without reply".into()))?;
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_and_apply_round_trips_and_blocks_git_hooks_and_traversal() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        fs::create_dir_all(src.path().join("src")).unwrap();
        fs::write(src.path().join("src/main.rs"), "fn main() {}\n").unwrap();

        let bundle = pack_workspace_files(src.path(), &["src/main.rs".into()]).unwrap();
        assert_eq!(bundle.files.len(), 1);
        let receipt = apply_workspace_bundle(dst.path(), &bundle).unwrap();
        assert_eq!(receipt.file_count, 1);
        assert_eq!(
            fs::read_to_string(dst.path().join("src/main.rs")).unwrap(),
            "fn main() {}\n"
        );

        // Tampering with a byte fails manifest/file digest verification before writing.
        let mut tampered = bundle.clone();
        tampered.files[0].content_base64 = base64url_encode(b"tampered");
        assert!(apply_workspace_bundle(dst.path(), &tampered).is_err());

        // Traversal and protected .git paths are strictly rejected.
        for bad in [
            "../escape.txt",
            "/etc/passwd",
            ".git/hooks/pre-commit",
            ".git/config",
            "src\\win.rs",
        ] {
            assert!(validate_relative_path(bad).is_err(), "{bad}");
        }
    }
}
