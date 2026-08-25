use tokio::io::{AsyncRead, AsyncWrite};

/// A single-connection async I/O transport for the OVSDB client.
///
/// Unlike the sync [`Transport`](super::transport::Transport) trait, there is
/// no `set_read_timeout`: timeouts are applied per-call with
/// `tokio::time::timeout` at the [`AsyncConnection`](super::async_connection::AsyncConnection)
/// call site instead of a socket-level option, so any type implementing
/// tokio's async I/O traits qualifies automatically.
pub trait AsyncTransport: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncTransport for T {}
