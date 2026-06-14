//! Length-prefixed framing for FlowShare.
//!
//! Wire format (per spec §1):
//!
//! ```text
//! ┌──────────────┬──────────────────────────────┐
//! │ length: u32  │ payload: length bytes        │
//! │ big-endian   │ (≤ MAX_FRAME_SIZE = 16 MiB)  │
//! └──────────────┴──────────────────────────────┘
//! ```
//!
//! A length of `0` is legal (empty heartbeat frame). Anything strictly greater
//! than [`MAX_FRAME_SIZE`] is treated as a hostile peer and the connection is
//! closed without reading the body.

use std::io;

use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum size of a single frame payload (16 MiB).
pub const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// Length of the big-endian length prefix.
pub const LENGTH_PREFIX_BYTES: usize = 4;

#[derive(Debug, Error)]
pub enum FrameError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),

    #[error("frame too large: {0} bytes (max {})", MAX_FRAME_SIZE)]
    TooLarge(usize),

    #[error("connection closed by peer")]
    Closed,
}

/// Reads exactly one frame from `reader`. Returns the payload (without the
/// length prefix) or an error.
pub async fn read_frame<R>(reader: &mut R) -> Result<Vec<u8>, FrameError>
where
    R: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; LENGTH_PREFIX_BYTES];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Err(FrameError::Closed),
        Err(e) => return Err(FrameError::Io(e)),
    }

    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_SIZE {
        return Err(FrameError::TooLarge(len));
    }

    if len == 0 {
        return Ok(Vec::new());
    }

    let mut buf = vec![0u8; len];
    reader
        .read_exact(&mut buf)
        .await
        .map_err(|e| match e.kind() {
            io::ErrorKind::UnexpectedEof => FrameError::Closed,
            _ => FrameError::Io(e),
        })?;
    Ok(buf)
}

/// Writes one frame to `writer`. Caller is responsible for `flush()` when
/// batching is desired.
pub async fn write_frame<W>(writer: &mut W, data: &[u8]) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
{
    if data.len() > MAX_FRAME_SIZE {
        return Err(FrameError::TooLarge(data.len()));
    }
    let len = (data.len() as u32).to_be_bytes();
    writer.write_all(&len).await?;
    if !data.is_empty() {
        writer.write_all(data).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[tokio::test]
    async fn roundtrip_small_payload() {
        let (mut a, mut b) = duplex(4096);
        let payload = b"hello flowshare";
        write_frame(&mut a, payload).await.expect("write");
        let got = read_frame(&mut b).await.expect("read");
        assert_eq!(got, payload);
    }

    #[tokio::test]
    async fn roundtrip_empty_frame_is_legal() {
        let (mut a, mut b) = duplex(4096);
        write_frame(&mut a, &[]).await.expect("write");
        let got = read_frame(&mut b).await.expect("read");
        assert!(got.is_empty());
    }

    #[tokio::test]
    async fn roundtrip_at_max_size() {
        // Use a streaming pair instead of in-memory buffer so we don't allocate
        // a full duplex buffer of 16 MiB twice.
        let payload = vec![0xABu8; MAX_FRAME_SIZE];
        let (mut a, mut b) = duplex(64 * 1024);
        let payload_clone = payload.clone();
        let writer = tokio::spawn(async move {
            write_frame(&mut a, &payload_clone).await.expect("write");
        });
        let got = read_frame(&mut b).await.expect("read");
        writer.await.expect("join");
        assert_eq!(got.len(), MAX_FRAME_SIZE);
        assert_eq!(got, payload);
    }

    #[tokio::test]
    async fn rejects_oversize_write() {
        let (mut a, _b) = duplex(64);
        let big = vec![0u8; MAX_FRAME_SIZE + 1];
        let res = write_frame(&mut a, &big).await;
        assert!(matches!(res, Err(FrameError::TooLarge(n)) if n == MAX_FRAME_SIZE + 1));
    }

    #[tokio::test]
    async fn rejects_oversize_read() {
        let (mut a, mut b) = duplex(64);
        let bad_len = ((MAX_FRAME_SIZE + 1) as u32).to_be_bytes();
        a.write_all(&bad_len).await.unwrap();
        let res = read_frame(&mut b).await;
        assert!(matches!(res, Err(FrameError::TooLarge(n)) if n == MAX_FRAME_SIZE + 1));
    }

    #[tokio::test]
    async fn detects_clean_eof_on_length_read() {
        let (a, mut b) = duplex(64);
        drop(a);
        let res = read_frame(&mut b).await;
        assert!(matches!(res, Err(FrameError::Closed)));
    }

    #[tokio::test]
    async fn detects_partial_frame_as_closed() {
        // Peer sends a length but disconnects before sending the body.
        let (mut a, mut b) = duplex(64);
        a.write_all(&8u32.to_be_bytes()).await.unwrap();
        a.write_all(&[1, 2, 3]).await.unwrap();
        drop(a);
        let res = read_frame(&mut b).await;
        assert!(matches!(res, Err(FrameError::Closed)));
    }

    #[tokio::test]
    async fn back_to_back_frames_preserve_order() {
        let (mut a, mut b) = duplex(8 * 1024);
        for i in 0u8..32 {
            let payload = vec![i; (i as usize) * 7];
            write_frame(&mut a, &payload).await.unwrap();
        }
        for i in 0u8..32 {
            let got = read_frame(&mut b).await.unwrap();
            assert_eq!(got.len(), (i as usize) * 7);
            assert!(got.iter().all(|&x| x == i));
        }
    }
}
