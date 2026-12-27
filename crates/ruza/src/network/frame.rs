//! Single-stream, single-message bounded framing; length is checked before allocation.

use serde::de::DeserializeOwned;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::RpcError;

pub const MAX_FRAME_BYTES: usize = 2 * 1024 * 1024;
const MAGIC: &[u8; 4] = b"RAG1";

fn read_error(error: io::Error) -> RpcError {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        RpcError::InvalidFrame
    } else {
        RpcError::Unavailable
    }
}

pub(super) async fn read_frame<R: AsyncRead + Unpin, T: DeserializeOwned>(
    reader: &mut R,
) -> Result<T, RpcError> {
    let mut header = [0; 8];
    reader.read_exact(&mut header).await.map_err(read_error)?;
    if &header[..4] != MAGIC {
        return Err(RpcError::InvalidFrame);
    }
    let length = u32::from_be_bytes(header[4..].try_into().unwrap()) as usize;
    if length == 0 || length > MAX_FRAME_BYTES {
        return Err(RpcError::LimitExceeded);
    }
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).await.map_err(read_error)?;
    // Must observe the end of the send half first; forbid hiding a second frame or trailing bytes after a valid message.
    let mut trailing = [0];
    if reader.read(&mut trailing).await.map_err(read_error)? != 0 {
        return Err(RpcError::InvalidFrame);
    }
    serde_json::from_slice(&bytes).map_err(|_| RpcError::InvalidFrame)
}

pub(super) async fn write_frame_bytes<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
) -> Result<(), RpcError> {
    if payload.is_empty() || payload.len() > MAX_FRAME_BYTES {
        return Err(RpcError::LimitExceeded);
    }
    let mut header = [0; 8];
    header[..4].copy_from_slice(MAGIC);
    header[4..].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    writer
        .write_all(&header)
        .await
        .map_err(|_| RpcError::Unavailable)?;
    writer
        .write_all(payload)
        .await
        .map_err(|_| RpcError::Unavailable)?;
    writer.shutdown().await.map_err(|_| RpcError::Unavailable)
}

#[cfg(test)]
pub(super) async fn write_frame<W: AsyncWrite + Unpin, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
) -> Result<(), RpcError> {
    let bytes = serde_json::to_vec(value).map_err(|_| RpcError::InvalidFrame)?;
    write_frame_bytes(writer, &bytes).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[tokio::test]
    async fn framed_round_trip_preserves_multiline_json() {
        let (mut sender, mut receiver) = tokio::io::duplex(64);
        let expected = json!({"task":"first line\nsecond line", "number":42});
        let (sent, received) = tokio::join!(
            write_frame(&mut sender, &expected),
            read_frame::<_, Value>(&mut receiver),
        );
        sent.unwrap();
        assert_eq!(received.unwrap(), expected);
    }

    #[tokio::test]
    async fn rejects_oversized_frame_before_body_allocation() {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&((MAX_FRAME_BYTES + 1) as u32).to_be_bytes());
        assert_eq!(
            read_frame::<_, Value>(&mut bytes.as_slice()).await,
            Err(RpcError::LimitExceeded)
        );
    }

    #[tokio::test]
    async fn rejects_truncated_wrong_magic_and_trailing_frames() {
        for bytes in [
            b"{}\n".to_vec(),
            b"NOPE\0\0\0\x02{}".to_vec(),
            b"RAG1\0\0\0\x03{}".to_vec(),
            b"RAG1\0\0\0\x02{}x".to_vec(),
        ] {
            assert_eq!(
                read_frame::<_, Value>(&mut bytes.as_slice()).await,
                Err(RpcError::InvalidFrame)
            );
        }
    }

    #[tokio::test]
    async fn rejects_zero_length() {
        assert_eq!(
            read_frame::<_, Value>(&mut b"RAG1\0\0\0\0".as_slice()).await,
            Err(RpcError::LimitExceeded)
        );
    }

    #[tokio::test]
    async fn write_frame_bytes_roundtrips_and_enforces_bounds() {
        let mut sink = Vec::new();
        assert_eq!(
            write_frame_bytes(&mut sink, &[]).await,
            Err(RpcError::LimitExceeded)
        );
        let oversized = vec![b'x'; MAX_FRAME_BYTES + 1];
        assert_eq!(
            write_frame_bytes(&mut sink, &oversized).await,
            Err(RpcError::LimitExceeded)
        );
        let payload = br#"{"ok":true}"#;
        let (mut sender, mut receiver) = tokio::io::duplex(64);
        let (sent, received) = tokio::join!(
            write_frame_bytes(&mut sender, payload),
            read_frame::<_, Value>(&mut receiver),
        );
        sent.unwrap();
        assert_eq!(received.unwrap(), json!({"ok":true}));
    }
}
