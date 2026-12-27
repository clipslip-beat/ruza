//! Path resolution that keeps every tool inside one workspace root.

use std::{
    fs::File,
    path::{Component, Path, PathBuf},
};

#[cfg(unix)]
use std::sync::Arc;

#[cfg(unix)]
use std::{
    ffi::{CString, OsStr},
    io,
    os::fd::{FromRawFd, RawFd},
    os::unix::ffi::OsStrExt,
};

const MAX_SYMLINK_HOPS: usize = 16;

/// A directory the tools may read and modify. Paths that resolve outside it, including through
/// symlinks (live or dangling), are rejected before any file is touched.
#[derive(Clone, Debug)]
pub struct Workspace {
    root: PathBuf,
    #[cfg(unix)]
    root_fd: Arc<File>,
}

impl Workspace {
    /// Opens a workspace rooted at an existing directory.
    pub fn new(root: impl AsRef<Path>) -> std::io::Result<Self> {
        let root = std::fs::canonicalize(root)?;
        if !root.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotADirectory,
                format!("{} is not a directory", root.display()),
            ));
        }
        #[cfg(unix)]
        let root_fd = Arc::new(open_root_fd(&root)?);
        Ok(Self {
            root,
            #[cfg(unix)]
            root_fd,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Resolves a user-supplied path (relative to the root, or absolute inside it).
    ///
    /// The path does not have to exist; its closest existing ancestor (and any dangling symbolic
    /// link along the way) is resolved so that a symlink cannot redirect a new file outside the
    /// workspace.
    pub fn resolve(&self, path: &str) -> Result<PathBuf, String> {
        let trimmed = path.trim();
        if trimmed.contains('\0') {
            return Err("path must not contain NUL bytes".into());
        }
        if trimmed.is_empty() || trimmed == "." {
            return Ok(self.root.clone());
        }
        self.resolve_path(Path::new(trimmed), trimmed, 0)
    }

    fn resolve_path(
        &self,
        candidate: &Path,
        display_name: &str,
        hops: usize,
    ) -> Result<PathBuf, String> {
        if hops > MAX_SYMLINK_HOPS {
            return Err(format!("too many symbolic link levels in {display_name}"));
        }
        let requested = if candidate.is_absolute() {
            candidate.to_path_buf()
        } else {
            self.root.join(candidate)
        };
        let normalized = normalize(&requested);
        let mut existing = normalized.as_path();
        let mut rest = Vec::new();
        let resolved = loop {
            match std::fs::canonicalize(existing) {
                Ok(real) => {
                    let mut full = real;
                    for part in rest.iter().rev() {
                        full.push(part);
                    }
                    break full;
                }
                Err(_) => {
                    if let Ok(meta) = std::fs::symlink_metadata(existing)
                        && meta.file_type().is_symlink()
                    {
                        let target = std::fs::read_link(existing).map_err(|error| {
                            format!("cannot read symbolic link {}: {error}", existing.display())
                        })?;
                        let base = existing.parent().unwrap_or(&self.root);
                        let mut combined = if target.is_absolute() {
                            target
                        } else {
                            base.join(target)
                        };
                        for part in rest.iter().rev() {
                            combined.push(part);
                        }
                        return self.resolve_path(&combined, display_name, hops + 1);
                    }
                    let (Some(parent), Some(name)) = (existing.parent(), existing.file_name())
                    else {
                        return Err(format!("cannot resolve path {display_name}"));
                    };
                    rest.push(name.to_os_string());
                    existing = parent;
                }
            }
        };
        if resolved.starts_with(&self.root) {
            Ok(resolved)
        } else {
            Err(format!(
                "{display_name} is outside the workspace {}",
                self.root.display()
            ))
        }
    }

    /// Renders a path relative to the root for tool output.
    pub fn display(&self, path: &Path) -> String {
        match path.strip_prefix(&self.root) {
            Ok(relative) if relative.as_os_str().is_empty() => ".".into(),
            Ok(relative) => relative.to_string_lossy().replace('\\', "/"),
            Err(_) => path.to_string_lossy().into_owned(),
        }
    }

    /// Opens an existing workspace file without following symlinks in any path component.
    pub(crate) fn open_existing(&self, path: &Path) -> std::io::Result<File> {
        #[cfg(unix)]
        {
            let (parent, name) = self.open_parent(path, false)?;
            let fd = openat(
                parent.as_raw_fd(),
                &name,
                libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0,
            )?;
            // SAFETY: `openat` returned a fresh descriptor that nothing else owns.
            Ok(unsafe { File::from_raw_fd(fd) })
        }
        #[cfg(not(unix))]
        {
            reject_symlink_components(&self.root, path)?;
            let file = File::open(path)?;
            if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "refusing to follow symbolic link",
                ));
            }
            Ok(file)
        }
    }

    /// Opens a workspace file for truncating writes without following symlinks in any component.
    ///
    /// New files get the same permissions as `File::create` (`0o666` minus the umask), because
    /// they are ordinary project files rather than private runtime state.
    pub(crate) fn open_for_write(&self, path: &Path) -> std::io::Result<File> {
        #[cfg(unix)]
        {
            let (parent, name) = self.open_parent(path, true)?;
            let fd = openat(
                parent.as_raw_fd(),
                &name,
                libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0o666,
            )?;
            // SAFETY: `openat` returned a fresh descriptor that nothing else owns.
            Ok(unsafe { File::from_raw_fd(fd) })
        }
        #[cfg(not(unix))]
        {
            let parent = path.parent().ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "workspace path has no parent",
                )
            })?;
            reject_symlink_components(&self.root, parent)?;
            std::fs::create_dir_all(parent)?;
            reject_symlink_components(&self.root, path)?;
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create(true).truncate(true);
            let file = options.open(path)?;
            if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "refusing to follow symbolic link",
                ));
            }
            Ok(file)
        }
    }

    /// Ensures the parent directory exists while traversing it without following symlinks.
    pub(crate) fn ensure_parent(&self, path: &Path) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            drop(self.open_parent(path, true)?);
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let parent = path.parent().ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "workspace path has no parent",
                )
            })?;
            reject_symlink_components(&self.root, parent)?;
            std::fs::create_dir_all(parent)?;
            reject_symlink_components(&self.root, parent)
        }
    }

    /// Removes a workspace file without following symlinks in any path component.
    pub(crate) fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            let (parent, name) = self.open_parent(path, false)?;
            // SAFETY: `parent` is an open directory and `name` a NUL-terminated single component.
            if unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), 0) } != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            reject_symlink_components(&self.root, path)?;
            std::fs::remove_file(path)
        }
    }

    #[cfg(unix)]
    fn open_parent(&self, path: &Path, create: bool) -> io::Result<(File, CString)> {
        let relative = path.strip_prefix(&self.root).map_err(|_| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "path is outside the workspace",
            )
        })?;
        let components: Vec<&OsStr> = relative
            .components()
            .map(|component| match component {
                Component::Normal(name) => Ok(name),
                _ => Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "workspace path contains a non-normal component",
                )),
            })
            .collect::<io::Result<_>>()?;
        let (last, parents) = components.split_last().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "workspace path names no file")
        })?;

        let mut directory = self.root_fd.try_clone()?;
        for component in parents {
            let name = c_string(component)?;
            loop {
                match openat(
                    directory.as_raw_fd(),
                    &name,
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                    0,
                ) {
                    Ok(fd) => {
                        // SAFETY: `openat` returned a fresh descriptor that nothing else owns.
                        directory = unsafe { File::from_raw_fd(fd) };
                        break;
                    }
                    Err(error) if create && error.kind() == io::ErrorKind::NotFound => {
                        // SAFETY: `directory` is open and `name` is a NUL-terminated component.
                        let result =
                            unsafe { libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), 0o755) };
                        if result != 0 {
                            let mkdir_error = io::Error::last_os_error();
                            if mkdir_error.kind() != io::ErrorKind::AlreadyExists {
                                return Err(mkdir_error);
                            }
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok((directory, c_string(last)?))
    }
}

#[cfg(unix)]
use std::os::fd::AsRawFd;

#[cfg(unix)]
fn c_string(value: &OsStr) -> io::Result<CString> {
    CString::new(value.as_bytes()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "workspace path contains NUL bytes",
        )
    })
}

#[cfg(unix)]
fn open_root_fd(root: &Path) -> io::Result<File> {
    let path = c_string(root.as_os_str())?;
    // SAFETY: `path` is a valid NUL-terminated string that outlives the call.
    let fd = unsafe {
        libc::open(
            path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
        )
    };
    if fd < 0 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: `open` returned a fresh descriptor that nothing else owns.
        Ok(unsafe { File::from_raw_fd(fd) })
    }
}

#[cfg(unix)]
fn openat(directory: RawFd, name: &CString, flags: i32, mode: libc::c_uint) -> io::Result<RawFd> {
    // SAFETY: `name` is NUL-terminated and outlives the call; an invalid `directory` only errors.
    let fd = unsafe { libc::openat(directory, name.as_ptr(), flags, mode) };
    if fd < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(fd)
    }
}

#[cfg(not(unix))]
fn reject_symlink_components(root: &Path, path: &Path) -> std::io::Result<()> {
    let relative = path.strip_prefix(root).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "path is outside the workspace",
        )
    })?;
    let mut current = root.to_path_buf();
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "workspace path contains a non-normal component",
            ));
        };
        current.push(name);
        if let Ok(metadata) = std::fs::symlink_metadata(&current)
            && metadata.file_type().is_symlink()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "refusing to follow symbolic link",
            ));
        }
    }
    Ok(())
}

/// Removes `.` and resolves `..` lexically, without touching the filesystem.
fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_inside_and_rejects_escapes() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        std::fs::create_dir(dir.path().join("src")).unwrap();
        let root = workspace.root().to_path_buf();
        assert_eq!(workspace.resolve("src").unwrap(), root.join("src"));
        assert_eq!(
            workspace.resolve("src/../new/file.rs").unwrap(),
            root.join("new/file.rs")
        );
        assert_eq!(workspace.resolve("").unwrap(), root);
        assert!(workspace.resolve("../outside").is_err());
        assert!(workspace.resolve("/etc/passwd").is_err());
        assert!(workspace.resolve("bad\0name").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_cannot_escape() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("link")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("nonexistent.txt"),
            dir.path().join("dangling"),
        )
        .unwrap();
        std::os::unix::fs::symlink("loop_b", dir.path().join("loop_a")).unwrap();
        std::os::unix::fs::symlink("loop_a", dir.path().join("loop_b")).unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        assert!(workspace.resolve("link/file.txt").is_err());
        assert!(workspace.resolve("dangling").is_err());
        assert!(workspace.resolve("dangling/nested.txt").is_err());
        assert!(workspace.resolve("loop_a").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn new_files_get_the_same_mode_as_file_create() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let reference = workspace.root().join("reference.txt");
        std::fs::File::create(&reference).unwrap();
        let created = workspace.resolve("nested/created.txt").unwrap();
        drop(workspace.open_for_write(&created).unwrap());
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&created), mode(&reference));
    }
}
