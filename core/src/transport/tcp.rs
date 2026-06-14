//! Native TCP transport for FlowShare.
//!
//! Provides:
//!   * [`TcpListener`] — thin wrapper around `tokio::net::TcpListener` that
//!     yields ready-to-use [`TcpConnection`] values.
//!   * [`dial`] — establishes an outbound TCP connection with TCP_NODELAY
//!     enabled (low-latency framing matters for sub-MB chunks).
//!   * [`TcpConnection`] — owns both halves of a TCP stream and can be
//!     consumed into `(OwnedReadHalf, OwnedWriteHalf)` for use by the session
//!     layer, which is generic over `AsyncRead + AsyncWrite`.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use thiserror::Error;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpStream, ToSocketAddrs};
use tracing::{debug, info};

/// Default port for FlowShare TCP transport (used when the discovery layer
/// has no published port for a peer). 0 ⇒ caller must specify.
pub const DEFAULT_TCP_PORT: u16 = 47890;

/// Reasonable default for outbound dial attempts.
pub const DEFAULT_DIAL_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),

    #[error("dial timed out after {0:?}")]
    DialTimeout(Duration),
}

/// Owned TCP connection, ready for the session layer.
#[derive(Debug)]
pub struct TcpConnection {
    stream: TcpStream,
    peer: SocketAddr,
}

impl TcpConnection {
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.local_addr()
    }

    /// Split into `(reader, writer)` halves so the session can drive both
    /// directions concurrently.
    pub fn into_split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        self.stream.into_split()
    }

    /// Recover the underlying stream (rarely useful — most callers should use
    /// [`Self::into_split`] instead).
    pub fn into_inner(self) -> TcpStream {
        self.stream
    }

    fn from_stream(stream: TcpStream) -> io::Result<Self> {
        // Disable Nagle: handshake and chunk frames are latency-sensitive.
        stream.set_nodelay(true)?;
        let peer = stream.peer_addr()?;
        Ok(Self { stream, peer })
    }
}

/// Bind a TCP listener on `addr`. Use port `0` to let the OS choose a free
/// ephemeral port, then call [`local_addr`](TcpListener::local_addr) to learn
/// which port to advertise via mDNS.
#[derive(Debug)]
pub struct TcpListener {
    inner: tokio::net::TcpListener,
    local: SocketAddr,
}

impl TcpListener {
    pub async fn bind<A: ToSocketAddrs>(addr: A) -> Result<Self, TransportError> {
        let inner = tokio::net::TcpListener::bind(addr).await?;
        let local = inner.local_addr()?;
        info!(addr = %local, "tcp listener bound");
        Ok(Self { inner, local })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Accept the next inbound connection.
    pub async fn accept(&self) -> Result<TcpConnection, TransportError> {
        let (stream, peer) = self.inner.accept().await?;
        debug!(peer = %peer, "tcp connection accepted");
        Ok(TcpConnection::from_stream(stream)?)
    }
}

/// Establish an outbound TCP connection with the configured timeout.
pub async fn dial<A: ToSocketAddrs>(addr: A) -> Result<TcpConnection, TransportError> {
    dial_with_timeout(addr, DEFAULT_DIAL_TIMEOUT).await
}

/// Establish an outbound TCP connection with an explicit timeout.
pub async fn dial_with_timeout<A: ToSocketAddrs>(
    addr: A,
    timeout: Duration,
) -> Result<TcpConnection, TransportError> {
    let connect = TcpStream::connect(addr);
    let stream = tokio::time::timeout(timeout, connect)
        .await
        .map_err(|_| TransportError::DialTimeout(timeout))??;
    let conn = TcpConnection::from_stream(stream)?;
    debug!(peer = %conn.peer, "tcp connection established");
    Ok(conn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn listen_and_dial_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr();

        let server = tokio::spawn(async move {
            let conn = listener.accept().await.unwrap();
            let (mut r, _w) = conn.into_split();
            let mut buf = [0u8; 5];
            r.read_exact(&mut buf).await.unwrap();
            buf
        });

        let conn = dial(addr).await.unwrap();
        assert_eq!(conn.peer_addr(), addr);
        let (_r, mut w) = conn.into_split();
        w.write_all(b"hello").await.unwrap();
        w.flush().await.unwrap();

        let buf = server.await.unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[tokio::test]
    async fn dial_timeout_fires_on_unreachable_addr() {
        // 192.0.2.0/24 is TEST-NET-1 — guaranteed unreachable.
        let res = dial_with_timeout("192.0.2.1:1", Duration::from_millis(120)).await;
        match res {
            Err(TransportError::DialTimeout(_)) => {}
            // Some platforms return "host unreachable" before the timeout fires —
            // either outcome is acceptable; we just want to confirm we don't hang.
            Err(TransportError::Io(_)) => {}
            Ok(_) => panic!("unexpected success against TEST-NET-1"),
        }
    }
}
