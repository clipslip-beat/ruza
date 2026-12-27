//! Secure persistence of the workspace iroh identity key.
use iroh::SecretKey;
#[cfg(unix)]
use std::{
    fs::OpenOptions,
    io::{Read, Write},
};
use std::{io, path::Path};

#[cfg(unix)]
pub fn load_or_create(path: &Path) -> io::Result<SecretKey> {
    match create(path) {
        Ok(key) => Ok(key),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => load(path),
        Err(error) => Err(error),
    }
}

#[cfg(not(unix))]
pub fn load_or_create(path: &Path) -> io::Result<SecretKey> {
    load(path)
}

#[cfg(not(unix))]
pub fn load(_path: &Path) -> io::Result<SecretKey> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "experimental iroh persistent identity key is not supported on this platform",
    ))
}

#[cfg(unix)]
fn create(path: &Path) -> io::Result<SecretKey> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = options.open(path)?;
    {
        use std::os::unix::fs::PermissionsExt;
        // umask may tighten creation permissions; only fix up the file descriptor that was just created exclusively.
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    let key = SecretKey::generate();
    file.write_all(&key.to_bytes())?;
    file.sync_all()?;
    Ok(key)
}

/// Opens an existing private identity without creating or replacing the key.
#[cfg(unix)]
pub fn load(path: &Path) -> io::Result<SecretKey> {
    let mut options = OpenOptions::new();
    options.read(true);
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "key must be a regular file",
        ));
    }
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o777 != 0o600 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "key file permissions must be 0600",
            ));
        }
    }
    let mut bytes = Vec::new();
    file.take(33).read_to_end(&mut bytes)?;
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid key file length"))?;
    Ok(SecretKey::from_bytes(&bytes))
}
