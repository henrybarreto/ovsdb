#![allow(dead_code)]
//! A minimal single-connection JSON-RPC-over-TCP fake OVSDB server.
//!
//! This lets tests puppeteer the *server* side of the wire protocol so the
//! client's handling of malformed and adversarial traffic can be exercised
//! directly, without needing a real `ovsdb-server`.

use super::{error, Context, Result};
use serde_json::Value;
use std::io::{BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::time::Duration;

/// A listening fake OVSDB server bound to an OS-assigned local port.
pub struct FakeServer {
    listener: TcpListener,
}

impl FakeServer {
    /// Start listening on `127.0.0.1:0` and return the server plus its
    /// `tcp:host:port` address, ready to be passed to `Connection::connect`.
    pub fn start() -> Result<(Self, String)> {
        let listener = TcpListener::bind("127.0.0.1:0").context("bind fake OVSDB server")?;
        let local_addr = listener
            .local_addr()
            .context("read fake OVSDB server local address")?;
        let addr = format!("tcp:{local_addr}");
        Ok((Self { listener }, addr))
    }

    /// Accept the next incoming connection and wrap it in a `FakeConnection`.
    pub fn accept(&self) -> Result<FakeConnection> {
        let (stream, _) = self
            .listener
            .accept()
            .context("accept fake OVSDB connection")?;
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .context("set fake connection read timeout")?;
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .context("set fake connection write timeout")?;
        let reader = stream
            .try_clone()
            .context("clone fake connection stream for reading")?;
        Ok(FakeConnection {
            reader: BufReader::new(reader),
            writer: stream,
            buf: Vec::new(),
        })
    }
}

/// A single accepted connection to the fake server, used to script raw bytes
/// or JSON-RPC messages back to the client under test.
pub struct FakeConnection {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    buf: Vec<u8>,
}

impl FakeConnection {
    /// Write raw bytes to the client, unmodified (no trailing newline added).
    pub fn send_raw(&mut self, bytes: &[u8]) -> Result<()> {
        self.writer.write_all(bytes).context("write raw bytes")?;
        self.writer.flush().context("flush raw bytes")?;
        Ok(())
    }

    /// Serialize and write a single JSON-RPC message, newline-terminated.
    pub fn send_json(&mut self, value: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(value).context("serialize fake server JSON")?;
        bytes.push(b'\n');
        self.send_raw(&bytes)
    }

    fn try_parse_buffer(&mut self) -> Result<Option<Value>> {
        if self.buf.is_empty() {
            return Ok(None);
        }

        let mut iter = serde_json::Deserializer::from_slice(&self.buf).into_iter::<Value>();
        match iter.next() {
            Some(Ok(value)) => {
                let consumed = iter.byte_offset();
                let remainder = self.buf.split_off(consumed);
                self.buf = remainder;
                Ok(Some(value))
            }
            Some(Err(err)) => {
                if err.is_eof() {
                    Ok(None)
                } else {
                    Err(error(format!("parse fake client message: {err}")))
                }
            }
            None => Ok(None),
        }
    }

    /// Read and parse exactly one client-sent JSON-RPC message, blocking
    /// (subject to the connection's read timeout) until one is available.
    pub fn recv_json(&mut self) -> Result<Value> {
        match self.recv_json_raw() {
            Ok(Some(value)) => Ok(value),
            Ok(None) => Err(error(
                "timed out waiting for a fake client message".to_string(),
            )),
            Err(err) => Err(err),
        }
    }

    /// Read and parse exactly one client-sent JSON-RPC message. Returns
    /// `Ok(None)` on a clean read timeout rather than an error, so callers
    /// can assert that the client did *not* send/receive something within a
    /// bounded window.
    fn recv_json_raw(&mut self) -> Result<Option<Value>> {
        loop {
            if let Some(value) = self.try_parse_buffer()? {
                return Ok(Some(value));
            }

            let mut temp = [0u8; 4096];
            let read_result = self.reader.read(&mut temp);
            let n = match read_result {
                Ok(n) => n,
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    return Ok(None);
                }
                Err(err) => return Err(error(format!("read fake client bytes: {err}"))),
            };
            if n == 0 {
                return Err(error(
                    "client closed connection before sending a message".to_string(),
                ));
            }
            let Some(bytes) = temp.get(..n) else {
                return Err(error("short read from fake client stream".to_string()));
            };
            self.buf.extend_from_slice(bytes);
        }
    }

    /// Like `recv_json`, but with an explicit read timeout so a client that
    /// never sends anything fails the test instead of hanging it.
    pub fn recv_json_timeout(&mut self, timeout: Duration) -> Result<Value> {
        self.reader
            .get_mut()
            .set_read_timeout(Some(timeout))
            .context("set fake connection recv timeout")?;
        let result = self.recv_json();
        self.reader
            .get_mut()
            .set_read_timeout(Some(Duration::from_secs(10)))
            .context("restore fake connection read timeout")?;
        result
    }

    /// Returns `Some(message)` if a client message arrives within `timeout`,
    /// and `None` on a clean timeout (used to assert the client is *not*
    /// sending/receiving something it shouldn't).
    pub fn recv_json_within(&mut self, timeout: Duration) -> Result<Option<Value>> {
        self.reader
            .get_mut()
            .set_read_timeout(Some(timeout))
            .context("set fake connection recv timeout")?;
        let result = self.recv_json_raw();
        self.reader
            .get_mut()
            .set_read_timeout(Some(Duration::from_secs(10)))
            .context("restore fake connection read timeout")?;
        result
    }

    /// Half-close the connection to simulate the server hanging up mid-request.
    pub fn close(&self) -> Result<()> {
        self.writer
            .shutdown(Shutdown::Both)
            .context("shutdown fake connection")
    }
}
