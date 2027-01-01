//! Pictures that go along with a prompt.

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// The input of a run holds 4 MiB, and encoding makes a picture larger by a third.
const MAX_IMAGE_BYTES: usize = 3 * 1024 * 1024 - 64 * 1024;

/// Reads a picture as a part of a prompt.
pub fn image_part(path: &Path) -> Result<Value, String> {
    let shown = path.display();
    let bytes = std::fs::read(path).map_err(|error| format!("cannot read {shown}: {error}"))?;
    let kind = match bytes.as_slice() {
        [0x89, b'P', b'N', b'G', ..] => "image/png",
        [0xff, 0xd8, 0xff, ..] => "image/jpeg",
        [b'G', b'I', b'F', b'8', ..] => "image/gif",
        [
            b'R',
            b'I',
            b'F',
            b'F',
            _,
            _,
            _,
            _,
            b'W',
            b'E',
            b'B',
            b'P',
            ..,
        ] => "image/webp",
        _ => return Err(format!("{shown} is no PNG, JPEG, GIF or WebP picture")),
    };
    if bytes.len() > MAX_IMAGE_BYTES {
        return Err(format!("{shown} is larger than 2.9 MB; make it smaller"));
    }
    Ok(json!({"type": "image", "media_type": kind, "data": STANDARD.encode(&bytes)}))
}

/// A prompt with pictures, or just its text if there are none.
pub fn prompt(text: String, images: Vec<Value>) -> Value {
    if images.is_empty() {
        return text.into();
    }
    let mut parts = vec![json!({"type": "text", "text": text})];
    parts.extend(images);
    parts.into()
}

/// A path as people type it, or as a terminal writes it when a file is dropped on it.
pub(crate) fn typed_path(text: &str) -> PathBuf {
    let text = text.trim();
    let quoted = ['\'', '"']
        .iter()
        .find_map(|quote| text.strip_prefix(*quote)?.strip_suffix(*quote));
    let text = match quoted {
        Some(inner) => inner.to_owned(),
        None if cfg!(windows) => text.to_owned(),
        None => {
            let mut plain = String::new();
            let mut chars = text.chars();
            while let Some(next) = chars.next() {
                plain.extend(if next == '\\' {
                    chars.next()
                } else {
                    Some(next)
                });
            }
            plain
        }
    };
    match (text.strip_prefix("~/"), std::env::var_os("HOME")) {
        (Some(rest), Some(home)) => Path::new(&home).join(rest),
        _ => text.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pictures_are_known_by_their_content() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("my shot.txt");
        std::fs::write(&path, b"\x89PNG rest").unwrap();
        let part = image_part(&path).unwrap();
        assert_eq!(part["media_type"], "image/png");
        assert_eq!(part["data"], "iVBORyByZXN0");
        std::fs::write(&path, "text").unwrap();
        assert!(image_part(&path).unwrap_err().contains("is no PNG"));
        let mut large = vec![0; MAX_IMAGE_BYTES + 1];
        large[..3].copy_from_slice(&[0xff, 0xd8, 0xff]);
        std::fs::write(&path, large).unwrap();
        assert!(image_part(&path).unwrap_err().contains("larger"));
        assert!(image_part(dir.path()).is_err());
        // The largest one still fits into a run.
        let encoded = MAX_IMAGE_BYTES.div_ceil(3) * 4;
        assert!(encoded + 64 * 1024 < ruza::MAX_AGENT_INPUT_BYTES);
    }

    #[cfg(unix)]
    #[test]
    fn dropped_and_quoted_paths_are_understood() {
        for typed in ["/a/my shot.png", r"/a/my\ shot.png ", "'/a/my shot.png'"] {
            assert_eq!(typed_path(typed), Path::new("/a/my shot.png"), "{typed}");
        }
        assert!(typed_path("~/x.png").ends_with("x.png"));
        assert!(!typed_path("~/x.png").starts_with("~"));
    }
}
