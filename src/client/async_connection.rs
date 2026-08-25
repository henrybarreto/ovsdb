//! Async twin of [`Connection`], built on tokio.
//!
//! [`AsyncConnection`] mirrors [`Connection`]'s public surface one-for-one
//! (connect/reconnect, request/transact/monitor family, locks, notification
//! polling) but drives its socket with tokio's async I/O instead of blocking
//! calls. Decoding and validation logic (JSON framing, notification/
//! response shape checks, RPC encode/decode) is not duplicated here — it is
//! reused directly from [`Connection`]'s private associated functions, which
//! this module can see because it is a descendant of the `client` module
//! those functions are defined in.
//!
//! Like [`Connection`], an [`AsyncConnection`] is single-flight: it has no
//! background task, so a caller cannot poll for notifications while a
//! request is in flight on the same connection.
//!
//! None of `AsyncConnection`'s methods are cancellation-safe: dropping one of
//! these futures mid-await (e.g. losing a `tokio::select!` branch, or an
//! external `tokio::time::timeout` firing around the call) can leave a
//! partial write on the wire or a partially-consumed read in `read_buf`,
//! desyncing the connection for any later use. This is the same tradeoff
//! `Connection` makes by being single-threaded and exclusive-use; use this
//! type's own timeout parameters (`REQUEST_TIMEOUT`, `poll_notification_timeout`,
//! the `*_with_backoff` methods) rather than wrapping calls in an external
//! `select!`/`timeout`.

use super::async_transport::AsyncTransport;
use super::error::Error;
use super::rpc::Rpc;
use super::tls as TLS;
use super::{
    BackoffOptions, Connection, LockState, Notification, TableUpdates, TransactionResponse,
};
use crate::model::DatabaseSchema;
use crate::strings::reject_null_bytes;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UnixStream};

/// A connected OVSDB client, driven by a tokio async runtime.
#[allow(clippy::module_name_repetitions)]
pub struct AsyncConnection {
    transport: Box<dyn AsyncTransport>,
    read_buf: Vec<u8>,
    id_counter: u64,
    notifications: VecDeque<Notification>,
    lock_states: HashMap<String, LockState>,
    schema_cache: HashMap<String, DatabaseSchema>,
    addresses: Vec<String>,
    tls: TLS::Options,
    last_ok: usize,
    last_activity: Instant,
}

impl AsyncConnection {
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

    /// Connect to an OVSDB endpoint over TCP, Unix socket, or TLS.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns transport, TLS, timeout, validation, or response-shape errors.
    pub async fn connect(address: &str, tls: Option<&TLS::Options>) -> Result<Self, Error> {
        Self::connect_any(&[address], tls).await
    }

    /// Connect to the first reachable address in `addresses`, tried in
    /// order, mirroring [`Connection::connect_any`].
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let client = AsyncConnection::connect_any(
    ///     &["tcp:10.0.0.1:6640", "tcp:10.0.0.2:6640"],
    ///     None,
    /// )
    /// .await?;
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the last address's error if every address fails to connect.
    pub async fn connect_any(
        addresses: &[&str],
        tls: Option<&TLS::Options>,
    ) -> Result<Self, Error> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let tls = tls.cloned().unwrap_or_default();

        let mut last_err = None;
        for (index, address) in addresses.iter().enumerate() {
            match Self::dial(address, &tls).await {
                Ok(transport) => {
                    return Ok(Self {
                        transport,
                        read_buf: Vec::new(),
                        id_counter: 1,
                        notifications: VecDeque::new(),
                        lock_states: HashMap::new(),
                        schema_cache: HashMap::new(),
                        addresses: addresses.iter().map(|a| (*a).to_string()).collect(),
                        tls,
                        last_ok: index,
                        last_activity: Instant::now(),
                    });
                }
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err.unwrap_or_else(|| Error::Validation("no addresses given".into())))
    }

    async fn dial(address: &str, tls: &TLS::Options) -> Result<Box<dyn AsyncTransport>, Error> {
        reject_null_bytes(address).map_err(|e| Error::Validation(e.to_string()))?;

        if let Some(path) = address.strip_prefix("unix:") {
            Ok(Box::new(UnixStream::connect(path).await?))
        } else if let Some(addr) = address
            .strip_prefix("ssl:")
            .or_else(|| address.strip_prefix("tls:"))
        {
            Self::connect_tls(addr, tls).await
        } else {
            let addr = address.strip_prefix("tcp:").unwrap_or(address);
            let tcp = TcpStream::connect(addr).await?;
            tcp.set_nodelay(true)?;
            Ok(Box::new(tcp))
        }
    }

    /// Re-establish the transport after a disconnect, mirroring
    /// [`Connection::reconnect`].
    ///
    /// # Errors
    ///
    /// Returns the last address's error if every address fails to connect.
    pub async fn reconnect(&mut self) -> Result<(), Error> {
        let mut order: Vec<usize> = (0..self.addresses.len()).collect();
        order.rotate_left(self.last_ok);

        let mut last_err = None;
        for index in order {
            let Some(address) = self.addresses.get(index) else {
                continue;
            };
            match Self::dial(address, &self.tls).await {
                Ok(transport) => {
                    self.transport = transport;
                    self.read_buf.clear();
                    self.notifications.clear();
                    self.lock_states.clear();
                    self.last_ok = index;
                    self.last_activity = Instant::now();
                    return Ok(());
                }
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err.unwrap_or_else(|| Error::Validation("no addresses given".into())))
    }

    /// Like [`connect_any`](Self::connect_any), but retries with exponential
    /// backoff (starting at 500ms, doubling, capped at 8s) until an address
    /// connects or `max_elapsed` has passed since the first attempt.
    ///
    /// Use [`connect_any_with_backoff_options`](Self::connect_any_with_backoff_options)
    /// to customize the backoff policy instead of using these defaults.
    ///
    /// # Errors
    ///
    /// Returns the last error once `max_elapsed` has elapsed without a
    /// successful connection.
    pub async fn connect_any_with_backoff(
        addresses: &[&str],
        tls: Option<&TLS::Options>,
        max_elapsed: Duration,
    ) -> Result<Self, Error> {
        Self::connect_any_with_backoff_options(
            addresses,
            tls,
            max_elapsed,
            BackoffOptions::default(),
        )
        .await
    }

    /// Like [`connect_any_with_backoff`](Self::connect_any_with_backoff),
    /// but with a caller-supplied backoff policy instead of the default one.
    ///
    /// # Errors
    ///
    /// Returns the last error once `max_elapsed` has elapsed without a
    /// successful connection.
    pub async fn connect_any_with_backoff_options(
        addresses: &[&str],
        tls: Option<&TLS::Options>,
        max_elapsed: Duration,
        backoff: BackoffOptions,
    ) -> Result<Self, Error> {
        let deadline = Instant::now() + max_elapsed;
        let mut delay = backoff.initial;
        loop {
            match Self::connect_any(addresses, tls).await {
                Ok(value) => return Ok(value),
                Err(err) => {
                    if Instant::now() >= deadline {
                        return Err(err);
                    }
                    tokio::time::sleep(delay.min(backoff.max)).await;
                    delay = (delay * backoff.multiplier).min(backoff.max);
                }
            }
        }
    }

    /// Like [`reconnect`](Self::reconnect), but retries with exponential
    /// backoff (starting at 500ms, doubling, capped at 8s) until an address
    /// connects or `max_elapsed` has passed since the first attempt.
    ///
    /// Use [`reconnect_with_backoff_options`](Self::reconnect_with_backoff_options)
    /// to customize the backoff policy instead of using these defaults.
    ///
    /// # Errors
    ///
    /// Returns the last error once `max_elapsed` has elapsed without a
    /// successful connection.
    pub async fn reconnect_with_backoff(&mut self, max_elapsed: Duration) -> Result<(), Error> {
        self.reconnect_with_backoff_options(max_elapsed, BackoffOptions::default())
            .await
    }

    /// Like [`reconnect_with_backoff`](Self::reconnect_with_backoff), but
    /// with a caller-supplied backoff policy instead of the default one.
    ///
    /// # Errors
    ///
    /// Returns the last error once `max_elapsed` has elapsed without a
    /// successful connection.
    pub async fn reconnect_with_backoff_options(
        &mut self,
        max_elapsed: Duration,
        backoff: BackoffOptions,
    ) -> Result<(), Error> {
        let deadline = Instant::now() + max_elapsed;
        let mut delay = backoff.initial;
        loop {
            match self.reconnect().await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    if Instant::now() >= deadline {
                        return Err(err);
                    }
                    tokio::time::sleep(delay.min(backoff.max)).await;
                    delay = (delay * backoff.multiplier).min(backoff.max);
                }
            }
        }
    }

    /// Send an `echo` request if the connection has been idle for at least
    /// `interval`, mirroring [`Connection::probe_if_idle`].
    ///
    /// # Errors
    ///
    /// Returns an error if the probe `echo` fails.
    pub async fn probe_if_idle(&mut self, interval: Duration) -> Result<bool, Error> {
        if self.last_activity.elapsed() < interval {
            return Ok(false);
        }
        self.echo("probe").await?;
        Ok(true)
    }

    /// Establish a TLS connection to `addr` (host:port, without a scheme
    /// prefix), mirroring `Connection`'s sync `connect_tls`, but driving the
    /// handshake with `tokio-rustls` instead of a manual `complete_io` loop.
    async fn connect_tls(addr: &str, tls: &TLS::Options) -> Result<Box<dyn AsyncTransport>, Error> {
        let host = addr
            .split_once(':')
            .map_or(addr, |(host, _)| host)
            .to_owned();
        let tcp = TcpStream::connect(addr).await?;
        tcp.set_nodelay(true)?;

        let tls = tls.clone();
        let (config, domain) =
            tokio::task::spawn_blocking(move || Self::build_tls_config(&tls, &host))
                .await
                .map_err(|e| Error::Validation(format!("TLS setup task failed: {e}")))??;

        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let stream = tokio::time::timeout(Duration::from_secs(10), connector.connect(domain, tcp))
            .await
            .map_err(|_| Error::Timeout)??;

        Ok(Box::new(stream))
    }

    /// Builds the rustls `ClientConfig` and resolved server name from `tls`.
    ///
    /// Loading the native cert store and reading CA/client cert/key files is
    /// blocking filesystem I/O, so callers must run this via
    /// `tokio::task::spawn_blocking` rather than calling it inline from an
    /// async fn.
    fn build_tls_config(
        tls: &TLS::Options,
        host: &str,
    ) -> Result<(ClientConfig, rustls::pki_types::ServerName<'static>), Error> {
        let mut root_cert_store = RootCertStore::empty();
        let result = rustls_native_certs::load_native_certs();
        for cert in result.certs {
            root_cert_store
                .add(cert)
                .map_err(|e| rustls::Error::General(e.to_string()))?;
        }

        if let Some(ca_path) = tls.ca_cert.as_ref() {
            let file = std::fs::File::open(ca_path)
                .map_err(|e| Error::Validation(format!("failed to open CA cert: {e}")))?;
            let mut reader = std::io::BufReader::new(file);
            for cert in rustls_pemfile::certs(&mut reader) {
                root_cert_store
                    .add(cert.map_err(|e| rustls::Error::General(e.to_string()))?)
                    .map_err(|e| rustls::Error::General(e.to_string()))?;
            }
        }

        let config_builder = ClientConfig::builder().with_root_certificates(root_cert_store);

        let config = if let (Some(cert_path), Some(key_path)) =
            (tls.client_cert.as_ref(), tls.client_key.as_ref())
        {
            let cert_file = std::fs::File::open(cert_path)
                .map_err(|e| Error::Validation(format!("failed to open client cert: {e}")))?;
            let mut cert_reader = std::io::BufReader::new(cert_file);
            let certs = rustls_pemfile::certs(&mut cert_reader)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| rustls::Error::General(e.to_string()))?;

            let key_file = std::fs::File::open(key_path)
                .map_err(|e| Error::Validation(format!("failed to open client key: {e}")))?;
            let mut key_reader = std::io::BufReader::new(key_file);
            let key = rustls_pemfile::private_key(&mut key_reader)
                .map_err(|e| rustls::Error::General(e.to_string()))?
                .ok_or_else(|| {
                    Error::Validation("no private key found in client key file".into())
                })?;

            config_builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| rustls::Error::General(e.to_string()))?
        } else if tls.client_cert.is_some() || tls.client_key.is_some() {
            return Err(Error::Validation(
                "both client cert and client key are required for mutual TLS".into(),
            ));
        } else {
            config_builder.with_no_client_auth()
        };

        let domain = ServerName::try_from(host.to_owned())
            .map_err(|_| Error::Validation("invalid domain".into()))?;

        Ok((config, domain))
    }

    fn try_absorb_notification(&mut self, msg: &Value) -> bool {
        let id = msg.get("id");
        let method = msg.get("method").and_then(Value::as_str);
        if (id.is_none() || id == Some(&Value::Null)) && method.is_some() {
            if let Some(method) = method {
                if let Some(n) = Connection::parse_notification(method, msg) {
                    self.notifications.push_back(n);
                    return true;
                }
            }
        }
        false
    }

    async fn receive_message(&mut self) -> Result<Value, Error> {
        loop {
            if let Some(val) = Connection::try_parse_buffer(&mut self.read_buf)? {
                return Ok(val);
            }
            let mut temp = [0u8; 4096];
            let n = self.transport.read(&mut temp).await?;
            if n == 0 {
                return Err(Error::ConnectionClosed);
            }
            if let Some(bytes) = temp.get(..n) {
                self.read_buf.extend_from_slice(bytes);
            }
        }
    }

    async fn handle_echo(&mut self, req: &Value) -> Result<(), Error> {
        let resp = json!({"id": req["id"], "result": req.get("params").cloned().unwrap_or(json!([])), "error": null});
        self.write_json_line(&resp).await
    }

    async fn write_json_line(&mut self, value: &Value) -> Result<(), Error> {
        let bytes = serde_json::to_string(value)?;
        self.transport.write_all(bytes.as_bytes()).await?;
        self.transport.write_all(b"\n").await?;
        self.transport.flush().await?;
        Ok(())
    }

    async fn request_with_id(
        &mut self,
        method: &str,
        params: &Value,
        id: u64,
    ) -> Result<Value, Error> {
        Rpc::validate_method_params(method, params)?;

        let req = Rpc::encode(method, id, params.clone());
        self.write_json_line(&req).await?;

        let start = Instant::now();
        let result = loop {
            let elapsed = start.elapsed();
            if elapsed >= Self::REQUEST_TIMEOUT {
                return Err(Error::Timeout);
            }
            let remaining = Self::REQUEST_TIMEOUT.saturating_sub(elapsed);
            let msg = match tokio::time::timeout(remaining, self.receive_message()).await {
                Ok(Ok(msg)) => msg,
                Ok(Err(e)) => return Err(e),
                Err(_elapsed) => return Err(Error::Timeout),
            };

            if self.try_absorb_notification(&msg) {
                continue;
            }

            if msg
                .get("method")
                .and_then(Value::as_str)
                .is_some_and(|m| m == "echo")
            {
                self.handle_echo(&msg).await?;
                continue;
            }

            let Some(resp_id) = msg.get("id").and_then(Value::as_u64) else {
                continue;
            };

            if resp_id == id {
                break msg;
            }
        };

        self.last_activity = Instant::now();
        Rpc::decode(method, params, &result)
    }

    /// Send a raw RPC request and return the decoded `result` payload.
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub async fn request(&mut self, method: &str, params: &Value) -> Result<Value, Error> {
        let id = self.id_counter;
        self.id_counter += 1;
        self.request_with_id(method, params, id).await
    }

    /// Send a raw RPC request with a caller-chosen id, mirroring
    /// [`Connection::request_with_id_for_test`].
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub async fn request_with_id_for_test(
        &mut self,
        method: &str,
        params: &Value,
        id: u64,
    ) -> Result<Value, Error> {
        self.request_with_id(method, params, id).await
    }

    /// Parse a raw server-initiated notification message, exercising the
    /// same decoding path [`Connection::parse_notification_for_test`] uses.
    pub fn parse_notification_for_test(method: &str, msg: &Value) -> Option<Notification> {
        Connection::parse_notification_for_test(method, msg)
    }

    /// List the database names available on the server.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let dbs = client.list_dbs().await?;
    /// assert!(!dbs.is_empty());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub async fn list_dbs(&mut self) -> Result<Vec<String>, Error> {
        let res = self.request("list_dbs", &json!([])).await?;
        res.as_array()
            .ok_or(Error::UnexpectedResponse)?
            .iter()
            .map(|v| {
                v.as_str()
                    .ok_or(Error::UnexpectedResponse)
                    .map(std::string::ToString::to_string)
            })
            .collect::<Result<Vec<_>, _>>()
    }

    /// Fetch and validate a database schema, using an in-memory cache.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let schema = client.get_schema("Open_vSwitch").await?;
    /// println!("schema version: {}", schema.version);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails, the schema cannot be parsed,
    /// or the schema fails validation.
    pub async fn get_schema(&mut self, database: &str) -> Result<DatabaseSchema, Error> {
        let cached = self.schema_cache.get(database).cloned();
        if let Some(schema) = cached {
            return Ok(schema);
        }

        self.refresh_schema(database).await
    }

    /// Fetch and validate a database schema from the server and update the
    /// cache.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails, the schema cannot be parsed,
    /// or the schema fails validation.
    pub async fn refresh_schema(&mut self, database: &str) -> Result<DatabaseSchema, Error> {
        let res = self.request("get_schema", &json!([database])).await?;
        let schema: DatabaseSchema = serde_json::from_value(res)?;
        schema.validate().map_err(Error::Validation)?;
        self.schema_cache
            .insert(database.to_string(), schema.clone());
        Ok(schema)
    }

    /// Clear all cached schemas kept by this client.
    ///
    /// # Errors
    ///
    /// Never actually fails; returns a `Result` for parity with
    /// [`Connection::clear_schema_cache`].
    pub fn clear_schema_cache(&mut self) -> Result<(), Error> {
        self.schema_cache.clear();
        Ok(())
    }

    /// Echo a string value through the server.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let echoed = client.echo("hello").await?;
    /// assert_eq!(echoed, "hello");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub async fn echo(&mut self, value: &str) -> Result<String, Error> {
        let res = self.request("echo", &json!([value])).await?;
        Connection::parse_echo(&res)
    }

    /// Run a transaction and decode the typed outcomes.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::{async_connection::AsyncConnection, ops::Ops};
    /// use serde_json::json;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let tx = vec![
    ///     Ops::comment("docs example"),
    ///     Ops::select("Bridge", &[], Some(&["name".to_string()])),
    /// ];
    /// let reply = client.transact("Open_vSwitch", tx).await?;
    /// println!("entries={}", reply.len());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the transaction response is
    /// malformed.
    pub async fn transact(
        &mut self,
        db: &str,
        ops: Vec<Value>,
    ) -> Result<TransactionResponse, Error> {
        let mut p = vec![json!(db)];
        p.extend(ops);
        let res = self.request("transact", &Value::Array(p)).await?;
        Connection::parse_transact_response(&res)
    }

    /// Allocate the next client request identifier.
    pub const fn next_id(&mut self) -> u64 {
        let id = self.id_counter;
        self.id_counter += 1;
        id
    }

    /// Start a monitor and return the initial table updates.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    /// use serde_json::json;
    /// use std::collections::HashMap;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let monitor_id = json!("docs-monitor");
    /// let mut requests = HashMap::new();
    /// requests.insert(
    ///     "Bridge".to_string(),
    ///     json!([{"columns":["name"],"select":{"initial":true,"insert":true,"delete":true,"modify":true}}]),
    /// );
    /// let initial = client.monitor("Open_vSwitch", &monitor_id, &requests).await?;
    /// println!("{:?}", initial.get("Bridge"));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub async fn monitor(
        &mut self,
        database: &str,
        monitor_id: &Value,
        monitor_requests: &HashMap<String, Value>,
    ) -> Result<TableUpdates, Error> {
        let res = self
            .request("monitor", &json!([database, monitor_id, monitor_requests]))
            .await?;
        Connection::parse_table_updates(res)
    }

    /// Start a conditional monitor and return the initial table updates.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub async fn monitor_cond(
        &mut self,
        database: &str,
        monitor_id: &Value,
        monitor_requests: &HashMap<String, Value>,
    ) -> Result<TableUpdates, Error> {
        let res = self
            .request(
                "monitor_cond",
                &json!([database, monitor_id, monitor_requests]),
            )
            .await?;
        Connection::parse_table_updates2(&res)
    }

    /// Replace the conditions of an active `monitor_cond` without
    /// cancelling and re-creating it.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub async fn monitor_cond_change(
        &mut self,
        old_monitor_id: &Value,
        new_monitor_id: &Value,
        monitor_cond_update_requests: &HashMap<String, Value>,
    ) -> Result<TableUpdates, Error> {
        let res = self
            .request(
                "monitor_cond_change",
                &json!([old_monitor_id, new_monitor_id, monitor_cond_update_requests]),
            )
            .await?;
        Connection::parse_table_updates2(&res)
    }

    /// Cancel an active monitor.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub async fn monitor_cancel(&mut self, monitor_id: &Value) -> Result<(), Error> {
        let res = self.request("monitor_cancel", &json!([monitor_id])).await?;
        Connection::parse_empty_result(&res, "monitor_cancel")
    }

    /// Cancel a pending request by id.
    ///
    /// # Errors
    ///
    /// Returns an error if writing the cancel request fails.
    pub async fn cancel(&mut self, id_to_cancel: u64) -> Result<(), Error> {
        let req = Rpc::encode("cancel", Value::Null, [id_to_cancel]);
        self.write_json_line(&req).await
    }

    /// Convert the database named in `schema` to `schema`.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the server rejects the
    /// conversion.
    pub async fn convert(&mut self, database: &str, schema: &DatabaseSchema) -> Result<(), Error> {
        let schema_json = serde_json::to_value(schema)?;
        let res = self
            .request("convert", &json!([database, schema_json]))
            .await?;
        Connection::parse_empty_result(&res, "convert")
    }

    /// Request a lock and return its granted state.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let granted = client.lock("docs_lock").await?;
    /// if granted {
    ///     client.unlock("docs_lock").await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub async fn lock(&mut self, lock_id: &str) -> Result<bool, Error> {
        self.request_lock("lock", lock_id).await
    }

    /// Steal a lock and return its granted state.
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub async fn steal(&mut self, lock_id: &str) -> Result<bool, Error> {
        self.request_lock("steal", lock_id).await
    }

    async fn request_lock(&mut self, method: &str, lock_id: &str) -> Result<bool, Error> {
        if matches!(
            self.lock_states.get(lock_id),
            Some(LockState::PendingUnlock)
        ) {
            return Err(Error::Validation(format!(
                "{method} {lock_id} requires an unlock of the previous lock request"
            )));
        }
        self.lock_states
            .insert(lock_id.to_string(), LockState::PendingUnlock);
        let result = self.request(method, &json!([lock_id])).await;
        if result.is_err() {
            self.lock_states
                .insert(lock_id.to_string(), LockState::Idle);
        }
        result.and_then(|value| Connection::parse_lock_state(&value, method))
    }

    /// Release a lock previously acquired with `lock` or `steal`.
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub async fn unlock(&mut self, lock_id: &str) -> Result<(), Error> {
        if !matches!(
            self.lock_states.get(lock_id),
            Some(LockState::PendingUnlock)
        ) {
            return Err(Error::Validation(format!(
                "unlock {lock_id} requires a preceding lock or steal"
            )));
        }
        let result = self.request("unlock", &json!([lock_id])).await;
        if result.is_ok() {
            self.lock_states
                .insert(lock_id.to_string(), LockState::Idle);
        }
        result.and_then(|value| Connection::parse_empty_result(&value, "unlock"))
    }

    /// Wait for and return the next queued notification.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut client = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let notification = client.poll_notification().await?;
    /// println!("{:?}", notification.method());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the socket read fails or the server closes the
    /// connection.
    pub async fn poll_notification(&mut self) -> Result<Notification, Error> {
        loop {
            if let Some(n) = self.notifications.pop_front() {
                return Ok(n);
            }
            let msg = self.receive_message().await?;
            if self.try_absorb_notification(&msg) {
                return self
                    .notifications
                    .pop_front()
                    .ok_or(Error::UnexpectedResponse);
            }
            if msg
                .get("method")
                .and_then(Value::as_str)
                .is_some_and(|m| m == "echo")
            {
                self.handle_echo(&msg).await?;
            }
        }
    }

    /// Wait for the next notification from the server, with a timeout.
    ///
    /// # Errors
    ///
    /// Returns an error if the socket read fails or the server closes the
    /// connection.
    pub async fn poll_notification_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<Notification>, Error> {
        if let Some(n) = self.notifications.pop_front() {
            return Ok(Some(n));
        }

        let start = Instant::now();
        loop {
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Ok(self.notifications.pop_front());
            }
            let remaining = timeout.saturating_sub(elapsed);
            let msg = match tokio::time::timeout(remaining, self.receive_message()).await {
                Ok(Ok(msg)) => msg,
                Ok(Err(e)) => return Err(e),
                Err(_elapsed) => return Ok(self.notifications.pop_front()),
            };

            if self.try_absorb_notification(&msg) {
                return Ok(self.notifications.pop_front());
            }

            if msg
                .get("method")
                .and_then(Value::as_str)
                .is_some_and(|m| m == "echo")
            {
                self.handle_echo(&msg).await?;
            }
        }
    }
}
