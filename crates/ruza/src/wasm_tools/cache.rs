//! Content-addressed, integrity-checked AOT compilation cache for Wasmtime artifacts.
//!
//! Artifacts are keyed by the SHA-256 digest of the input WebAssembly bytes, target architecture,
//! engine configuration tag, and the exact Wasmtime build, and wrapped in an integrity envelope
//! before persisting with `0600` permissions. Any corrupted, tampered, or incompatible entry
//! transparently falls back to fresh compilation.

use crate::{Error, Result};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};
use wasmtime::{Engine, Module, component::Component};

const ENVELOPE_MAGIC: &[u8; 4] = b"RWA1";
const MAX_CACHED_BYTES: u64 = 128 * 1024 * 1024;

/// Feeds an [`Engine`]'s compatibility hash into the cache key.
struct KeyHasher<'a>(&'a mut Sha256);

impl std::hash::Hasher for KeyHasher<'_> {
    fn write(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    fn finish(&self) -> u64 {
        unreachable!("the cache key uses the full SHA-256 digest")
    }
}

/// Disk cache for precompiled Wasmtime modules and components.
#[derive(Clone, Debug)]
pub struct WasmAotCache {
    dir: PathBuf,
}

impl WasmAotCache {
    /// Opens or creates a private AOT cache directory (`0700` on Unix).
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
        }
        Ok(Self { dir })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The artifact header only records Wasmtime's major version, so a patch release that fixes the
    /// compiler would keep loading code its predecessor produced. The engine hash covers the full
    /// version and every compiler setting.
    fn entry_path(
        &self,
        engine: &Engine,
        kind: &str,
        config_tag: &str,
        wasm_bytes: &[u8],
    ) -> PathBuf {
        let mut hasher = Sha256::new();
        std::hash::Hash::hash(
            &engine.precompile_compatibility_hash(),
            &mut KeyHasher(&mut hasher),
        );
        hasher.update(ENVELOPE_MAGIC);
        hasher.update(kind.as_bytes());
        hasher.update([0]);
        hasher.update(config_tag.as_bytes());
        hasher.update([0]);
        hasher.update(std::env::consts::ARCH.as_bytes());
        hasher.update([0]);
        hasher.update(std::env::consts::OS.as_bytes());
        hasher.update([0]);
        hasher.update(wasm_bytes);
        let key = crate::digest::hex(hasher.finalize());
        self.dir.join(format!("{kind}-{key}.cwasm"))
    }

    fn read_verified(&self, path: &Path) -> Option<Vec<u8>> {
        let meta = fs::symlink_metadata(path).ok()?;
        if !meta.file_type().is_file()
            || meta.len() < (ENVELOPE_MAGIC.len() + 32) as u64
            || meta.len() > MAX_CACHED_BYTES
        {
            return None;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return None;
            }
        }
        let file = fs::File::open(path).ok()?;
        let mut raw = Vec::with_capacity(meta.len() as usize);
        file.take(MAX_CACHED_BYTES + 1).read_to_end(&mut raw).ok()?;
        if raw.len() < ENVELOPE_MAGIC.len() + 32 || &raw[..4] != ENVELOPE_MAGIC {
            return None;
        }
        let expected_hash = &raw[4..36];
        let payload = &raw[36..];
        let actual_hash = Sha256::digest(payload);
        if actual_hash.as_slice() != expected_hash {
            return None;
        }
        Some(payload.to_vec())
    }

    fn write_verified(&self, path: &Path, payload: &[u8]) -> Result<()> {
        if payload.len() as u64 > MAX_CACHED_BYTES.saturating_sub(36) {
            return Err(Error::Invalid(
                "compiled WASM artifact exceeds cache limit".into(),
            ));
        }
        let hash = Sha256::digest(payload);
        let tmp = self.dir.join(format!(
            ".tmp-{}-{}.cwasm",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        file.write_all(ENVELOPE_MAGIC)?;
        file.write_all(&hash)?;
        file.write_all(payload)?;
        file.sync_all()?;
        drop(file);
        if let Err(error) = fs::rename(&tmp, path) {
            let _ = fs::remove_file(&tmp);
            return Err(error.into());
        }
        Ok(())
    }

    /// Loads a compiled Wasmtime [`Component`] from cache or compiles and caches it.
    pub fn load_or_compile_component(
        &self,
        engine: &Engine,
        config_tag: &str,
        wasm_bytes: &[u8],
    ) -> Result<(Component, bool)> {
        let path = self.entry_path(engine, "component", config_tag, wasm_bytes);
        if let Some(cached) = self.read_verified(&path) {
            // SAFETY: Cache directory is private (0700), files are 0600, SHA-256 envelope
            // verified above, and Wasmtime validates its own engine compatibility header.
            if let Ok(component) = unsafe { Component::deserialize(engine, &cached) } {
                return Ok((component, true));
            }
        }
        let component = Component::new(engine, wasm_bytes)
            .map_err(|_| Error::Invalid("invalid WebAssembly component".into()))?;
        if let Ok(serialized) = component.serialize() {
            let _ = self.write_verified(&path, &serialized);
        }
        Ok((component, false))
    }

    /// Loads a compiled core Wasmtime [`Module`] from cache or compiles and caches it.
    pub fn load_or_compile_module(
        &self,
        engine: &Engine,
        config_tag: &str,
        wasm_bytes: &[u8],
    ) -> Result<(Module, bool)> {
        let path = self.entry_path(engine, "module", config_tag, wasm_bytes);
        if let Some(cached) = self.read_verified(&path) {
            // SAFETY: Cache directory is private (0700), files are 0600, SHA-256 envelope
            // verified above, and Wasmtime validates its own engine compatibility header.
            if let Ok(module) = unsafe { Module::deserialize(engine, &cached) } {
                return Ok((module, true));
            }
        }
        let module = Module::new(engine, wasm_bytes)
            .map_err(|_| Error::Invalid("invalid WebAssembly core module".into()))?;
        if let Ok(serialized) = module.serialize() {
            let _ = self.write_verified(&path, &serialized);
        }
        Ok((module, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmtime::{Config, ModuleVersionStrategy};

    const EMPTY_MODULE: &[u8] = b"\0asm\x01\0\0\0";

    fn engine(version: &str) -> Engine {
        let mut config = Config::new();
        config
            .module_version(ModuleVersionStrategy::Custom(version.into()))
            .unwrap();
        Engine::new(&config).unwrap()
    }

    #[test]
    fn entries_from_another_compiler_build_are_never_reused() {
        let dir = tempfile::tempdir().unwrap();
        let cache = WasmAotCache::open(dir.path()).unwrap();
        let load = |engine: &Engine| {
            cache
                .load_or_compile_module(engine, "tag", EMPTY_MODULE)
                .unwrap()
                .1
        };
        assert!(!load(&engine("51.0.0")));
        assert!(load(&engine("51.0.0")), "same build must hit");
        assert!(!load(&engine("51.0.2")), "patched build must recompile");
        assert_ne!(
            cache.entry_path(&engine("51.0.0"), "module", "tag", EMPTY_MODULE),
            cache.entry_path(&engine("51.0.2"), "module", "tag", EMPTY_MODULE),
        );
    }
}
