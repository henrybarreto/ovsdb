//! OVSDB client API, notifications, and transaction helpers.
//!
//! This module provides:
//!
//! - connection management and request/response handling over `tcp:`, `unix:`,
//!   `tls:`, and `ssl:` endpoints.
//! - helpers to build and validate OVSDB transaction operations before sending
//!   them.
//! - typed models for transaction outcomes and asynchronous notifications.
//! - TLS configuration for CA trust and optional mutual-auth client
//!   certificates.
//!
//! # Usage
//!
//! Connect without TLS:
//!
//! ```ignore
//! use ovsdb::client::Connection;
//!
//! let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
//! let dbs = client.list_dbs()?;
//! println!("dbs: {dbs:?}");
//! # Ok::<(), ovsdb::client::error::Error>(())
//! ```
//!
//! Connect with TLS options:
//!
//! ```ignore
//! use ovsdb::client::{tls, Connection};
//! use std::path::PathBuf;
//!
//! let tls = tls::Options {
//!     ca_cert: Some(PathBuf::from("/etc/ssl/certs/ovsdb-ca.pem")),
//!     client_cert: Some(PathBuf::from("/etc/ssl/certs/client.pem")),
//!     client_key: Some(PathBuf::from("/etc/ssl/private/client-key.pem")),
//! };
//!
//! let mut client = Connection::connect("ssl:ovsdb.example.net:6640", Some(&tls))?;
//! let schema = client.get_schema("OVN_Northbound")?;
//! println!("schema version: {}", schema.version);
//! # Ok::<(), ovsdb::client::error::Error>(())
//! ```
//!
//! Full transaction + monitor flow:
//!
//! ```ignore
//! use ovsdb::client::{ops::Ops, Connection, TransactionOutcome, TableUpdates};
//! use serde_json::json;
//! use std::collections::HashMap;
//!
//! let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
//!
//! // 1) Read available DBs and schema metadata.
//! let dbs = client.list_dbs()?;
//! assert!(dbs.iter().any(|db| db == "Open_vSwitch"));
//! let schema = client.get_schema("Open_vSwitch")?;
//! println!("schema tables: {}", schema.tables.len());
//!
//! // 2) Build and run a transaction.
//! let tx = vec![
//!     Ops::comment("create bridge"),
//!     Ops::insert("Bridge", json!({"name": "br-demo"}), Some("new_bridge")),
//!     Ops::select("Bridge", &[json!(["name", "==", "br-demo"])], Some(&["name".to_string()])),
//!     Ops::delete("Bridge", &[json!(["name", "==", "br-demo"])]),
//! ];
//!
//! let reply = client.transact("Open_vSwitch", tx)?;
//!
//! // 3) Decode typed outcomes.
//! for outcome in &reply.entries {
//!     match outcome {
//!         TransactionOutcome::Insert { uuid } => println!("inserted: {uuid}"),
//!         TransactionOutcome::Select { rows } => println!("rows: {rows:?}"),
//!         TransactionOutcome::Error(err) => println!("operation error: {err:?}"),
//!         _ => {}
//!     }
//! }
//!
//! // 4) Start monitor (example shape).
//! let mut requests = HashMap::new();
//! requests.insert(
//!     "Bridge".to_string(),
//!     json!([{
//!         "columns": ["name"],
//!         "select": {
//!             "initial": true,
//!             "insert": true,
//!             "delete": true,
//!             "modify": true
//!         }
//!     }]),
//! );
//! let monitor_id = json!("docs-monitor");
//! let initial: TableUpdates = client.monitor("Open_vSwitch", &monitor_id, &requests)?;
//! println!("initial monitor tables: {}", initial.0.len());
//! # Ok::<(), ovsdb::client::error::Error>(())
//! ```

#[cfg(feature = "async")]
/// Async twin of [`Connection`], built on tokio.
pub mod async_connection;
#[cfg(feature = "async")]
/// Async I/O transport trait consumed by [`async_connection::AsyncConnection`].
pub mod async_transport;
/// Typed `<condition>`/`<function>` builder for `"where"` clauses.
pub mod condition;
mod dump;
/// Client-specific error types.
pub mod error;
/// Transaction operation builders and validators.
pub mod ops;
/// JSON-RPC request encoding and validation helpers.
pub mod rpc;
/// Client TLS configuration types.
pub mod tls;
mod transport;

use self::error::Error;
use self::rpc::Validator;
use self::tls as TLS;
use crate::model::{self, DatabaseSchema};
use crate::strings::reject_null_bytes;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::{Duration, Instant};
use transport::Transport;

/// A connected OVSDB client.
pub struct Connection {
    transport: Box<dyn Transport + Send>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockState {
    Idle,
    PendingUnlock,
}

/// A UUID value encoded as a string wrapper.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Uuid(pub String);

/// Exponential backoff policy for [`Connection::connect_any_with_backoff_options`]
/// and [`Connection::reconnect_with_backoff_options`].
///
/// The reference C client's equivalent policy knobs are
/// `reconnect_set_backoff`/`reconnect_set_probe_interval`
/// (`lib/reconnect.c`), owned by a long-lived, caller-driven
/// `struct reconnect` state machine. This crate has no such background
/// state machine (see the crate's concurrency-model docs), so the policy
/// here is a plain value passed to each blocking retry call instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffOptions {
    /// Delay before the first retry.
    pub initial: Duration,
    /// Upper bound the delay is capped at.
    pub max: Duration,
    /// Factor the delay is multiplied by after each failed attempt.
    pub multiplier: u32,
}

impl Default for BackoffOptions {
    /// 500ms initial delay, doubling, capped at 8s — matching this crate's
    /// previous hardcoded defaults.
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(500),
            max: Duration::from_secs(8),
            multiplier: 2,
        }
    }
}

/// A row value keyed by column name.
pub type Row = serde_json::Map<String, Value>;

/// Row updates keyed by table and row UUID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct TableUpdates(pub HashMap<String, HashMap<String, RowUpdate>>);

impl TableUpdates {
    /// Return the update map for a table if it exists.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::{RowUpdate, TableUpdates};
    /// use std::collections::HashMap;
    ///
    /// let updates = TableUpdates(HashMap::from([(
    ///     "T".to_string(),
    ///     HashMap::from([("row".to_string(), RowUpdate::default())]),
    /// )]));
    /// assert!(updates.get("T").is_some());
    /// assert!(updates.get("missing").is_none());
    /// ```
    pub fn get(&self, table: &str) -> Option<&HashMap<String, RowUpdate>> {
        self.0.get(table)
    }
}

/// The old and new values for a row update.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RowUpdate {
    /// The previous row value, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old: Option<Row>,
    /// The new row value, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new: Option<Row>,
}

impl RowUpdate {
    /// Return the previous row value, if any.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::RowUpdate;
    /// use serde_json::json;
    ///
    /// let update = serde_json::from_value::<RowUpdate>(json!({
    ///     "old": {"name": "before"},
    ///     "new": {"name": "after"}
    /// }))?;
    /// assert!(update.old().is_some());
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub const fn old(&self) -> Option<&Row> {
        self.old.as_ref()
    }

    /// Return the new row value, if any.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::RowUpdate;
    /// use serde_json::json;
    ///
    /// let update = serde_json::from_value::<RowUpdate>(json!({
    ///     "new": {"name": "after"}
    /// }))?;
    /// assert!(update.new_row().is_some());
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub const fn new_row(&self) -> Option<&Row> {
        self.new.as_ref()
    }
}

/// A typed notification received from the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Notification {
    /// A monitor update notification.
    Update {
        /// The RPC method name used by the notification.
        method: String,
        /// The monitor identifier.
        monitor_id: String,
        /// The table updates included in the notification.
        updates: TableUpdates,
    },
    /// A lock was granted.
    Locked(String),
    /// A lock was stolen by another client.
    Stolen(String),
    /// The server unilaterally cancelled an active monitor (an OVS
    /// extension, mirroring `ovsdb_cs_handle_monitor_canceled` in the
    /// reference C client's `lib/ovsdb-cs.c`). Unlike the C client, this
    /// crate does not automatically react to it (e.g. by re-issuing the
    /// monitor) — it is simply surfaced like any other notification, via
    /// [`Connection::poll_notification`] or [`crate::idl::Idl::take_pending`],
    /// for the caller to handle.
    MonitorCanceled(String),
}

impl Notification {
    /// Return the RPC method name associated with the notification.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::Notification;
    ///
    /// let n = Notification::Locked("l1".to_string());
    /// assert_eq!(n.method(), "locked");
    /// ```
    pub fn method(&self) -> &str {
        match self {
            Self::Update { method, .. } => method,
            Self::Locked(_) => "locked",
            Self::Stolen(_) => "stolen",
            Self::MonitorCanceled(_) => "monitor_canceled",
        }
    }

    /// Return the monitor identifier if the notification carries one.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::{Notification, TableUpdates};
    /// use std::collections::HashMap;
    ///
    /// let n = Notification::Update {
    ///     method: "update".to_string(),
    ///     monitor_id: "m1".to_string(),
    ///     updates: TableUpdates(HashMap::new()),
    /// };
    /// assert_eq!(n.monitor_id().map(String::as_str), Some("m1"));
    /// ```
    pub const fn monitor_id(&self) -> Option<&String> {
        match self {
            Self::Update { monitor_id, .. } | Self::MonitorCanceled(monitor_id) => Some(monitor_id),
            Self::Locked(_) | Self::Stolen(_) => None,
        }
    }

    /// Return the lock identifier if the notification carries one.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::Notification;
    ///
    /// let n = Notification::Stolen("lock-a".to_string());
    /// assert_eq!(n.lock_id().map(String::as_str), Some("lock-a"));
    /// ```
    pub const fn lock_id(&self) -> Option<&String> {
        match self {
            Self::Locked(lock_id) | Self::Stolen(lock_id) => Some(lock_id),
            Self::Update { .. } | Self::MonitorCanceled(_) => None,
        }
    }

    /// Return the table updates if the notification carries them.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::{Notification, TableUpdates};
    /// use std::collections::HashMap;
    ///
    /// let n = Notification::Update {
    ///     method: "update".to_string(),
    ///     monitor_id: "m1".to_string(),
    ///     updates: TableUpdates(HashMap::new()),
    /// };
    /// assert!(n.updates().is_some());
    /// ```
    pub const fn updates(&self) -> Option<&TableUpdates> {
        match self {
            Self::Update { updates, .. } => Some(updates),
            Self::Locked(_) | Self::Stolen(_) | Self::MonitorCanceled(_) => None,
        }
    }
}

/// A typed transaction response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransactionResponse {
    /// The decoded transaction outcomes in response order.
    pub entries: Vec<TransactionOutcome>,
}

impl TransactionResponse {
    /// Return the number of decoded outcomes.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::{TransactionOutcome, TransactionResponse};
    ///
    /// let response = TransactionResponse {
    ///     entries: vec![TransactionOutcome::Empty],
    /// };
    /// assert_eq!(response.len(), 1);
    /// ```
    pub const fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return `true` when the response contains no outcomes.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::TransactionResponse;
    ///
    /// let response = TransactionResponse { entries: vec![] };
    /// assert!(response.is_empty());
    /// ```
    pub const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return the outcome at the given index, if present.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::{TransactionOutcome, TransactionResponse};
    ///
    /// let response = TransactionResponse {
    ///     entries: vec![TransactionOutcome::Count { count: 2 }],
    /// };
    /// assert!(response.get(0).is_some());
    /// assert!(response.get(1).is_none());
    /// ```
    pub fn get(&self, idx: usize) -> Option<&TransactionOutcome> {
        self.entries.get(idx)
    }
}

/// A single decoded transaction outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionOutcome {
    /// An inserted row UUID.
    Insert {
        /// The inserted row UUID.
        uuid: String,
    },
    /// Rows returned by a `select` operation.
    Select {
        /// The selected rows.
        rows: Vec<Row>,
    },
    /// A count returned by a `select` operation.
    Count {
        /// The count value.
        count: u64,
    },
    /// A successful operation with no payload.
    Empty,
    /// An operation-level error returned by the server.
    Error(model::rpc::Error),
    /// A null response entry.
    Null,
}

impl TransactionOutcome {
    /// Return the inserted UUID if this outcome is an insert.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::TransactionOutcome;
    ///
    /// let outcome = TransactionOutcome::Insert {
    ///     uuid: "u".to_string(),
    /// };
    /// assert_eq!(outcome.uuid().map(String::as_str), Some("u"));
    /// ```
    pub const fn uuid(&self) -> Option<&String> {
        match self {
            Self::Insert { uuid } => Some(uuid),
            _ => None,
        }
    }

    /// Return the selected rows if this outcome is a select.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::TransactionOutcome;
    /// use serde_json::json;
    ///
    /// let rows = vec![serde_json::from_value(json!({"name":"r1"}))?];
    /// let outcome = TransactionOutcome::Select { rows };
    /// assert!(outcome.rows().is_some());
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub const fn rows(&self) -> Option<&Vec<Row>> {
        match self {
            Self::Select { rows } => Some(rows),
            _ => None,
        }
    }

    /// Return the count if this outcome is a count result.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::TransactionOutcome;
    ///
    /// let outcome = TransactionOutcome::Count { count: 3 };
    /// assert_eq!(outcome.count(), Some(3));
    /// ```
    pub const fn count(&self) -> Option<u64> {
        match self {
            Self::Count { count } => Some(*count),
            _ => None,
        }
    }

    /// Return the server error if this outcome is an error.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::TransactionOutcome;
    /// use ovsdb::model::rpc;
    /// use serde_json::json;
    ///
    /// let err: rpc::Error = serde_json::from_value(json!({
    ///     "error": "not owner",
    ///     "details": "lock mismatch"
    /// }))?;
    /// let outcome = TransactionOutcome::Error(err);
    /// assert!(outcome.error().is_some());
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub const fn error(&self) -> Option<&model::rpc::Error> {
        match self {
            Self::Error(error) => Some(error),
            _ => None,
        }
    }

    /// Return `true` if this outcome is the empty variant.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::TransactionOutcome;
    ///
    /// assert!(TransactionOutcome::Empty.is_empty());
    /// assert!(!TransactionOutcome::Null.is_empty());
    /// ```
    pub const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

impl Connection {
    /// Connect to an OVSDB endpoint over TCP, Unix socket, or TLS.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// # let _ = client;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns transport, TLS, timeout, validation, or response-shape errors.
    pub fn connect(address: &str, tls: Option<&TLS::Options>) -> Result<Self, Error> {
        Self::connect_any(&[address], tls)
    }

    /// Connect to the first reachable address in `addresses`, tried in
    /// order.
    ///
    /// This mirrors `ovsdb-client`/`jsonrpc_session`'s support for a list of
    /// remotes for active-backup failover: the first address that dials
    /// successfully is used, and later [`reconnect`](Self::reconnect) calls
    /// retry starting from that same address before falling back to the
    /// others.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect_any(
    ///     &["tcp:10.0.0.1:6640", "tcp:10.0.0.2:6640"],
    ///     None,
    /// )?;
    /// # let _ = client;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the last address's error if every address fails to connect.
    pub fn connect_any(addresses: &[&str], tls: Option<&TLS::Options>) -> Result<Self, Error> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let tls = tls.cloned().unwrap_or_default();

        let mut last_err = None;
        for (index, address) in addresses.iter().enumerate() {
            match Self::dial(address, &tls) {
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

    /// Dial a single address, applying null-byte validation and dispatching
    /// on the `unix:`/`ssl:`/`tls:`/`tcp:` scheme prefix.
    fn dial(address: &str, tls: &TLS::Options) -> Result<Box<dyn Transport>, Error> {
        reject_null_bytes(address).map_err(|e| Error::Validation(e.to_string()))?;

        if let Some(path) = address.strip_prefix("unix:") {
            Ok(Box::new(UnixStream::connect(path)?))
        } else if let Some(addr) = address
            .strip_prefix("ssl:")
            .or_else(|| address.strip_prefix("tls:"))
        {
            Self::connect_tls(addr, tls)
        } else {
            let addr = address.strip_prefix("tcp:").unwrap_or(address);
            let tcp = TcpStream::connect(addr)?;
            tcp.set_nodelay(true)?;
            Ok(Box::new(tcp))
        }
    }

    /// Re-establish the transport after a disconnect, redialing the same
    /// addresses passed to [`connect`](Self::connect)/[`connect_any`](Self::connect_any).
    ///
    /// The address that last succeeded is tried first, then the rest in
    /// order, matching `jsonrpc_session`'s failover preference. Per-session
    /// state that doesn't survive a fresh connection is reset: the queued
    /// notification backlog and all lock ownership (a new session holds no
    /// locks). The schema cache and request-id counter are left alone.
    ///
    /// This does **not** re-issue any prior `monitor`/`monitor_cond` calls —
    /// the caller is responsible for resubscribing after a successful
    /// reconnect.
    ///
    /// # Errors
    ///
    /// Returns the last address's error if every address fails to connect.
    pub fn reconnect(&mut self) -> Result<(), Error> {
        let mut order: Vec<usize> = (0..self.addresses.len()).collect();
        order.rotate_left(self.last_ok);

        let mut last_err = None;
        for index in order {
            let Some(address) = self.addresses.get(index) else {
                continue;
            };
            match Self::dial(address, &self.tls) {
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
    pub fn connect_any_with_backoff(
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
    }

    /// Like [`connect_any_with_backoff`](Self::connect_any_with_backoff),
    /// but with a caller-supplied backoff policy instead of the default one.
    ///
    /// # Errors
    ///
    /// Returns the last error once `max_elapsed` has elapsed without a
    /// successful connection.
    pub fn connect_any_with_backoff_options(
        addresses: &[&str],
        tls: Option<&TLS::Options>,
        max_elapsed: Duration,
        backoff: BackoffOptions,
    ) -> Result<Self, Error> {
        Self::retry_with_backoff(max_elapsed, backoff, || Self::connect_any(addresses, tls))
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
    pub fn reconnect_with_backoff(&mut self, max_elapsed: Duration) -> Result<(), Error> {
        self.reconnect_with_backoff_options(max_elapsed, BackoffOptions::default())
    }

    /// Like [`reconnect_with_backoff`](Self::reconnect_with_backoff), but
    /// with a caller-supplied backoff policy instead of the default one.
    ///
    /// # Errors
    ///
    /// Returns the last error once `max_elapsed` has elapsed without a
    /// successful connection.
    pub fn reconnect_with_backoff_options(
        &mut self,
        max_elapsed: Duration,
        backoff: BackoffOptions,
    ) -> Result<(), Error> {
        Self::retry_with_backoff(max_elapsed, backoff, || self.reconnect())
    }

    fn retry_with_backoff<T>(
        max_elapsed: Duration,
        options: BackoffOptions,
        mut attempt: impl FnMut() -> Result<T, Error>,
    ) -> Result<T, Error> {
        let deadline = Instant::now() + max_elapsed;
        let mut backoff = options.initial;
        loop {
            match attempt() {
                Ok(value) => return Ok(value),
                Err(err) => {
                    if Instant::now() >= deadline {
                        return Err(err);
                    }
                    std::thread::sleep(backoff.min(options.max));
                    backoff = (backoff * options.multiplier).min(options.max);
                }
            }
        }
    }

    /// Send an `echo` request if the connection has been idle for at least
    /// `interval`, as a caller-driven inactivity probe.
    ///
    /// This crate's [`Connection`] has no background thread (see the crate's
    /// concurrency model docs), so unlike `jsonrpc_session`'s automatic
    /// probe, this must be invoked by the caller between other operations
    /// (for example, between `poll_notification_timeout` calls in a
    /// long-running monitor loop) to detect a dead peer.
    ///
    /// Returns `Ok(true)` if a probe was sent and answered, `Ok(false)` if
    /// the connection was recently active and no probe was needed.
    ///
    /// # Errors
    ///
    /// Returns an error if the probe `echo` fails, indicating the
    /// connection is no longer usable.
    pub fn probe_if_idle(&mut self, interval: Duration) -> Result<bool, Error> {
        if self.last_activity.elapsed() < interval {
            return Ok(false);
        }
        self.echo("probe")?;
        Ok(true)
    }

    /// Establish a TLS connection to `addr` (host:port, without a scheme
    /// prefix) using the given TLS options.
    ///
    /// The handshake is driven to completion before returning, so a bad CA,
    /// a hostname mismatch, or a peer that doesn't speak TLS at all is
    /// reported as an error here rather than surfacing later (or hanging)
    /// on the first RPC. The handshake is bounded by a timeout so a non-TLS
    /// peer that never responds can't hang forever.
    ///
    /// # Errors
    ///
    /// Returns transport or TLS errors if the connection or handshake fails.
    fn connect_tls(addr: &str, tls: &TLS::Options) -> Result<Box<dyn Transport>, Error> {
        let host = addr.split_once(':').map_or(addr, |(host, _)| host);
        let mut tcp = TcpStream::connect(addr)?;
        tcp.set_nodelay(true)?;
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

        let domain = ServerName::try_from(host)
            .map_err(|_| Error::Validation("invalid domain".into()))?
            .to_owned();
        let mut conn = rustls::ClientConnection::new(Arc::new(config), domain)?;

        tcp.set_read_timeout(Some(Duration::from_secs(10)))?;
        tcp.set_write_timeout(Some(Duration::from_secs(10)))?;
        let handshake_result = (|| -> Result<(), Error> {
            while conn.is_handshaking() {
                conn.complete_io(&mut tcp)?;
            }
            Ok(())
        })();
        tcp.set_read_timeout(None)?;
        tcp.set_write_timeout(None)?;
        handshake_result?;

        Ok(Box::new(rustls::StreamOwned::new(conn, tcp)))
    }

    fn try_absorb_notification(&mut self, msg: &Value) -> bool {
        let id = msg.get("id");
        let method = msg.get("method").and_then(Value::as_str);
        if (id.is_none() || id == Some(&Value::Null)) && method.is_some() {
            if let Some(method) = method {
                if let Some(n) = Self::parse_notification(method, msg) {
                    self.notifications.push_back(n);
                    return true;
                }
            }
        }
        false
    }

    fn parse_notification(method: &str, msg: &Value) -> Option<Notification> {
        let params = msg.get("params")?.as_array()?.clone();
        Self::parse_notification_params(method, &params)
    }

    #[cfg(test)]
    fn validate_notification_payload(method: &str, params: &[Value]) -> bool {
        Self::parse_notification_params(method, params).is_some()
    }

    fn parse_notification_params(method: &str, params: &[Value]) -> Option<Notification> {
        match method {
            "update" => {
                if params.len() != 2 {
                    return None;
                }
                let obj = params.get(1).and_then(Value::as_object)?;
                rpc::Rpc::validate_table_updates(obj).ok()?;
                let monitor_id = params.first()?.as_str()?.to_string();
                let updates = serde_json::from_value(Value::Object(obj.clone())).ok()?;
                Some(Notification::Update {
                    method: method.to_string(),
                    monitor_id,
                    updates,
                })
            }
            m if m.starts_with("update") => {
                if params.len() != 2 {
                    return None;
                }
                let obj = params.get(1).and_then(Value::as_object)?;
                let monitor_id = params.first()?.as_str()?.to_string();
                let updates = Self::table_updates_from_update2(obj)?;
                Some(Notification::Update {
                    method: method.to_string(),
                    monitor_id,
                    updates,
                })
            }
            "locked" | "stolen" | "monitor_canceled" => {
                if params.len() != 1 || !params.first().is_some_and(Value::is_string) {
                    return None;
                }
                Some(match method {
                    "locked" => Notification::Locked(params.first()?.as_str()?.to_string()),
                    "stolen" => Notification::Stolen(params.first()?.as_str()?.to_string()),
                    "monitor_canceled" => {
                        Notification::MonitorCanceled(params.first()?.as_str()?.to_string())
                    }
                    _ => unreachable!(),
                })
            }
            _ => None,
        }
    }

    /// Translate an `update2`/`update3`/`monitor_cond`-family payload
    /// (per-row `{"initial": row}` / `{"insert": row}` / `{"modify": diff}`
    /// / `{"delete": {}}`) into the same `TableUpdates`/`RowUpdate` shape
    /// the base `update` notification uses.
    ///
    /// `ovsdb-server` uses this "table-updates2" shape both for
    /// `update2`/`update3` notifications and for the reply/notifications of
    /// the whole `monitor_cond`/`monitor_cond_change`/`monitor_cond_since`
    /// family (its initial-snapshot rows arrive as `{"initial": row}`, not
    /// `{"new": row}`), even though the base RFC 7047 `<table-updates>`
    /// grammar only describes `monitor`'s `{"old": ..., "new": ...}` shape.
    ///
    /// A `modify` entry carries a column-level diff, not a full row, and
    /// this client has no prior-row state to merge it against at the
    /// notification-decode layer. Rather than silently apply a partial row
    /// as if it were the complete new row (corrupting the caller's view),
    /// a table containing any `modify` entry makes the whole notification
    /// fail to decode (`None`), matching how any other malformed
    /// notification is dropped.
    fn table_updates_from_update2(raw: &serde_json::Map<String, Value>) -> Option<TableUpdates> {
        let mut tables = HashMap::with_capacity(raw.len());
        for (table, rows_json) in raw {
            let rows_obj = rows_json.as_object()?;
            let mut rows = HashMap::with_capacity(rows_obj.len());
            for (uuid, row_update_json) in rows_obj {
                let obj = row_update_json.as_object()?;
                let update = if let Some(row) = obj.get("initial").or_else(|| obj.get("insert")) {
                    RowUpdate {
                        old: None,
                        new: Some(row.as_object()?.clone()),
                    }
                } else if obj.contains_key("delete") {
                    RowUpdate {
                        old: None,
                        new: None,
                    }
                } else {
                    // `modify` (unrepresentable without prior state) or an
                    // unrecognized shape.
                    return None;
                };
                rows.insert(uuid.clone(), update);
            }
            tables.insert(table.clone(), rows);
        }
        Some(TableUpdates(tables))
    }

    fn parse_table_updates(value: Value) -> Result<TableUpdates, Error> {
        let obj = value.as_object().ok_or(Error::UnexpectedResponse)?;
        rpc::Rpc::validate_table_updates(obj)?;
        serde_json::from_value(value).map_err(Error::Json)
    }

    /// Decode a `monitor_cond`/`monitor_cond_change`/`monitor_cond_since`
    /// reply's table-updates2 payload (see
    /// [`table_updates_from_update2`](Self::table_updates_from_update2))
    /// into the same [`TableUpdates`] shape [`monitor`](Self::monitor) uses.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload is not an object, or contains a row
    /// update shape this client cannot represent (for example a `modify`
    /// diff with no prior row state to apply it to).
    pub fn parse_table_updates2(value: &Value) -> Result<TableUpdates, Error> {
        let obj = value.as_object().ok_or(Error::UnexpectedResponse)?;
        Self::table_updates_from_update2(obj).ok_or_else(|| {
            Error::Validation(
                "table-updates2 response contains an unsupported row update shape".into(),
            )
        })
    }

    fn parse_echo(value: &Value) -> Result<String, Error> {
        let arr = value.as_array().ok_or(Error::UnexpectedResponse)?;
        if arr.len() != 1 {
            return Err(Error::Validation(
                "echo result MUST contain exactly one string".into(),
            ));
        }
        let Some(s) = arr.first().and_then(Value::as_str) else {
            return Err(Error::Validation(
                "echo result MUST contain exactly one string".into(),
            ));
        };
        Ok(s.to_string())
    }

    fn parse_lock_state(value: &Value, method: &str) -> Result<bool, Error> {
        let obj = value.as_object().ok_or(Error::UnexpectedResponse)?;
        let locked = obj.get("locked").and_then(Value::as_bool).ok_or_else(|| {
            Error::Validation(format!("{method} result MUST contain boolean locked"))
        })?;
        if obj.len() != 1 {
            return Err(Error::Validation(format!(
                "{method} result MUST contain only locked"
            )));
        }
        Ok(locked)
    }

    fn parse_empty_result(value: &Value, method: &str) -> Result<(), Error> {
        let obj = value.as_object().ok_or(Error::UnexpectedResponse)?;
        if !obj.is_empty() {
            return Err(Error::Validation(format!(
                "{method} result MUST be an empty object"
            )));
        }
        Ok(())
    }

    fn parse_transact_response(value: &Value) -> Result<TransactionResponse, Error> {
        let arr = value.as_array().ok_or(Error::UnexpectedResponse)?;
        let mut entries = Vec::with_capacity(arr.len());
        for item in arr {
            entries.push(Self::parse_transact_entry(item)?);
        }
        Ok(TransactionResponse { entries })
    }

    fn parse_transact_entry(value: &Value) -> Result<TransactionOutcome, Error> {
        if value.is_null() {
            return Ok(TransactionOutcome::Null);
        }
        if let Some(obj) = value.as_object() {
            if let Some(error) = obj.get("error") {
                if !error.is_null() {
                    return Ok(TransactionOutcome::Error(Validator::parse_rpc_error(
                        error.clone(),
                    )?));
                }
            }
            if let Some(uuid) = obj.get("uuid") {
                return Ok(TransactionOutcome::Insert {
                    uuid: Self::parse_insert_uuid(uuid)?,
                });
            }
            if let Some(rows) = obj.get("rows") {
                let rows = Self::parse_select_rows(rows)?;
                return Ok(TransactionOutcome::Select { rows });
            }
            if let Some(count) = obj.get("count").and_then(Value::as_u64) {
                return Ok(TransactionOutcome::Count { count });
            }
            if obj.is_empty() {
                return Ok(TransactionOutcome::Empty);
            }
        }
        Err(Error::Validation(
            "transact result entries MUST be objects or null".into(),
        ))
    }

    fn parse_insert_uuid(uuid: &Value) -> Result<String, Error> {
        let uuid_arr = uuid
            .as_array()
            .ok_or_else(|| Error::Validation("insert result uuid MUST be a uuid value".into()))?;
        if uuid_arr.first() != Some(&Value::String("uuid".to_string()))
            || !uuid_arr.get(1).is_some_and(Value::is_string)
        {
            return Err(Error::Validation(
                "insert result uuid MUST be a uuid value".into(),
            ));
        }
        Ok(uuid_arr
            .get(1)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string())
    }

    fn parse_select_rows(rows: &Value) -> Result<Vec<Map<String, Value>>, Error> {
        let rows = rows
            .as_array()
            .ok_or_else(|| Error::Validation("select result MUST contain rows array".into()))?;
        rows.iter().map(Self::parse_select_row).collect()
    }

    fn parse_select_row(row: &Value) -> Result<Map<String, Value>, Error> {
        row.as_object()
            .cloned()
            .ok_or_else(|| Error::Validation("select rows MUST be objects".into()))
    }

    /// For transports that cannot be split into independent read/write
    /// handles (TLS), the shared underlying stream's read timeout is set to
    /// this duration so a blocking read releases the lock periodically
    /// instead of starving a concurrent writer indefinitely. Split
    /// transports (TCP, Unix) have an exclusive reader and never contend for
    /// this lock, but the retry loop below tolerates the timeout either way.
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

    fn receive_message(&mut self) -> Result<Value, Error> {
        loop {
            if let Some(val) = Self::try_parse_buffer(&mut self.read_buf)? {
                return Ok(val);
            }
            let mut temp = [0u8; 4096];
            let n = self.transport.read(&mut temp)?;
            if n == 0 {
                return Err(Error::ConnectionClosed);
            }
            if let Some(bytes) = temp.get(..n) {
                self.read_buf.extend_from_slice(bytes);
            }
        }
    }

    fn try_parse_buffer(buf: &mut Vec<u8>) -> Result<Option<Value>, Error> {
        if buf.is_empty() {
            return Ok(None);
        }
        let mut iter = serde_json::Deserializer::from_slice(buf).into_iter::<Value>();
        match iter.next() {
            Some(Ok(val)) => {
                let consumed = iter.byte_offset();
                let remainder = buf.split_off(consumed);
                *buf = remainder;
                Ok(Some(val))
            }
            Some(Err(e)) => {
                if !e.is_eof() {
                    return Err(Error::Json(e));
                }
                Ok(None)
            }
            None => Ok(None),
        }
    }

    fn handle_echo(&mut self, req: &Value) -> Result<(), Error> {
        let resp = json!({"id": req["id"], "result": req.get("params").cloned().unwrap_or(json!([])), "error": null});
        self.write_json_line(&resp)?;
        Ok(())
    }

    fn write_json_line(&mut self, value: &Value) -> Result<(), Error> {
        let bytes = serde_json::to_string(value)?;
        self.transport.write_all(bytes.as_bytes())?;
        self.transport.write_all(b"\n")?;
        self.transport.flush()?;
        Ok(())
    }

    fn request_with_id(&mut self, method: &str, params: &Value, id: u64) -> Result<Value, Error> {
        rpc::Rpc::validate_method_params(method, params)?;

        let req = rpc::Rpc::encode(method, id, params.clone());
        self.write_json_line(&req)?;

        let start = Instant::now();
        let result = loop {
            let elapsed = start.elapsed();
            if elapsed >= Self::REQUEST_TIMEOUT {
                self.transport.set_read_timeout(None)?;
                return Err(Error::Timeout);
            }
            self.transport
                .set_read_timeout(Some(Self::REQUEST_TIMEOUT.saturating_sub(elapsed)))?;
            let msg = match self.receive_message() {
                Ok(msg) => msg,
                Err(Error::Transport(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(e) => {
                    let _ = self.transport.set_read_timeout(None);
                    return Err(e);
                }
            };

            if self.try_absorb_notification(&msg) {
                continue;
            }

            if msg
                .get("method")
                .and_then(Value::as_str)
                .is_some_and(|m| m == "echo")
            {
                self.handle_echo(&msg)?;
                continue;
            }

            let Some(resp_id) = msg.get("id").and_then(Value::as_u64) else {
                continue;
            };

            if resp_id == id {
                break msg;
            }
        };

        self.transport.set_read_timeout(None)?;
        self.last_activity = Instant::now();
        rpc::Rpc::decode(method, params, &result)
    }

    /// Send a raw RPC request and return the decoded `result` payload.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use serde_json::json;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let result = client.request("list_dbs", &json!([]))?;
    /// println!("{result}");
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub fn request(&mut self, method: &str, params: &Value) -> Result<Value, Error> {
        let id = self.id_counter;
        self.id_counter += 1;
        self.request_with_id(method, params, id)
    }

    /// Send a raw RPC request with a caller-chosen id.
    ///
    /// This is intended for integration tests that need to coordinate a
    /// request with an external `cancel` notification.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use serde_json::json;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let result = client.request_with_id_for_test("echo", &json!(["hello"]), 100)?;
    /// println!("{result}");
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    #[doc(hidden)]
    pub fn request_with_id_for_test(
        &mut self,
        method: &str,
        params: &Value,
        id: u64,
    ) -> Result<Value, Error> {
        self.request_with_id(method, params, id)
    }

    /// Parse a raw server-initiated notification message, exercising the
    /// same decoding path as the background read loop.
    ///
    /// This is intended for property tests that need to drive the
    /// notification decoder directly with arbitrary JSON, without a live
    /// socket.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::Connection;
    /// use serde_json::json;
    ///
    /// let msg = json!({"method": "locked", "params": ["l1"], "id": null});
    /// let notification = Connection::parse_notification_for_test("locked", &msg);
    /// assert!(notification.is_some());
    /// ```
    #[doc(hidden)]
    pub fn parse_notification_for_test(method: &str, msg: &Value) -> Option<Notification> {
        Self::parse_notification(method, msg)
    }

    /// List the database names available on the server.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let dbs = client.list_dbs()?;
    /// assert!(!dbs.is_empty());
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub fn list_dbs(&mut self) -> Result<Vec<String>, Error> {
        let res = self.request("list_dbs", &json!([]))?;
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
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let schema = client.get_schema("Open_vSwitch")?;
    /// println!("version={}", schema.version);
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails, the schema cannot be parsed,
    /// the schema fails validation, or the local cache lock is poisoned.
    pub fn get_schema(&mut self, database: &str) -> Result<DatabaseSchema, Error> {
        let cached = self.schema_cache.get(database).cloned();
        if let Some(schema) = cached {
            return Ok(schema);
        }

        self.refresh_schema(database)
    }

    /// Fetch and validate a database schema from the server and update cache.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let schema = client.refresh_schema("Open_vSwitch")?;
    /// println!("version={}", schema.version);
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails, the schema cannot be parsed,
    /// the schema fails validation, or the local cache lock is poisoned.
    pub fn refresh_schema(&mut self, database: &str) -> Result<DatabaseSchema, Error> {
        let res = self.request("get_schema", &json!([database]))?;
        let schema: DatabaseSchema = serde_json::from_value(res)?;
        schema.validate().map_err(Error::Validation)?;
        self.schema_cache
            .insert(database.to_string(), schema.clone());
        Ok(schema)
    }

    /// Clear all cached schemas kept by this client.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// client.clear_schema_cache()?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the local cache lock is poisoned.
    pub fn clear_schema_cache(&mut self) -> Result<(), Error> {
        self.schema_cache.clear();
        Ok(())
    }

    /// Echo a string value through the server.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let echoed = client.echo("hello")?;
    /// assert_eq!(echoed, "hello");
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub fn echo(&mut self, value: &str) -> Result<String, Error> {
        let res = self.request("echo", &json!([value]))?;
        Self::parse_echo(&res)
    }

    /// Run a transaction and decode the typed outcomes.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::{ops::Ops, Connection};
    /// use serde_json::json;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let tx = vec![
    ///     Ops::comment("docs example"),
    ///     Ops::select("Bridge", &[], Some(&["name".to_string()])),
    /// ];
    /// let reply = client.transact("Open_vSwitch", tx)?;
    /// println!("entries={}", reply.len());
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the transaction response is
    /// malformed.
    pub fn transact(&mut self, db: &str, ops: Vec<Value>) -> Result<TransactionResponse, Error> {
        let mut p = vec![json!(db)];
        p.extend(ops);
        let res = self.request("transact", &Value::Array(p))?;
        Self::parse_transact_response(&res)
    }

    /// Allocate the next client request identifier.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let id = client.next_id();
    /// assert!(id > 0);
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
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
    /// use ovsdb::client::Connection;
    /// use serde_json::json;
    /// use std::collections::HashMap;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let monitor_id = json!("docs_monitor");
    /// let mut requests = HashMap::new();
    /// requests.insert(
    ///     "Bridge".to_string(),
    ///     json!([{"columns":["name"],"select":{"initial":true,"insert":true,"delete":true,"modify":true}}]),
    /// );
    /// let initial = client.monitor("Open_vSwitch", &monitor_id, &requests)?;
    /// println!("{:?}", initial.get("Bridge"));
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub fn monitor(
        &mut self,
        database: &str,
        monitor_id: &Value,
        monitor_requests: &HashMap<String, Value>,
    ) -> Result<TableUpdates, Error> {
        let res = self.request("monitor", &json!([database, monitor_id, monitor_requests]))?;
        Self::parse_table_updates(res)
    }

    /// Start a conditional monitor and return the initial table updates.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use serde_json::json;
    /// use std::collections::HashMap;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let monitor_id = json!("docs_monitor_cond");
    /// let mut requests = HashMap::new();
    /// requests.insert(
    ///     "Bridge".to_string(),
    ///     json!([{"columns":["name"],"where":[["name","==","br-int"]]}]),
    /// );
    /// let _initial = client.monitor_cond("Open_vSwitch", &monitor_id, &requests)?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub fn monitor_cond(
        &mut self,
        database: &str,
        monitor_id: &Value,
        monitor_requests: &HashMap<String, Value>,
    ) -> Result<TableUpdates, Error> {
        let res = self.request(
            "monitor_cond",
            &json!([database, monitor_id, monitor_requests]),
        )?;
        Self::parse_table_updates2(&res)
    }

    /// Replace the conditions of an active `monitor_cond` without cancelling
    /// and re-creating it.
    ///
    /// This is an Open vSwitch extension to RFC 7047 (see the crate's
    /// compliance notes), mirroring [`monitor_cond`](Self::monitor_cond)'s
    /// shape. Returns the table updates for any rows that now match the new
    /// conditions but didn't match the old ones.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use serde_json::json;
    /// use std::collections::HashMap;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let monitor_id = json!("docs_monitor_cond_change");
    /// let requests = HashMap::from([(
    ///     "Bridge".to_string(),
    ///     json!([{"columns":["name"],"where":[["name","==","br-int"]]}]),
    /// )]);
    /// let _initial = client.monitor_cond("Open_vSwitch", &monitor_id, &requests)?;
    /// // `columns` MUST be omitted here: changing the monitored column set
    /// // via monitor_cond_change is rejected by ovsdb-server ("changing
    /// // columns is unsupported"); only `where` may change.
    /// let new_requests = HashMap::from([(
    ///     "Bridge".to_string(),
    ///     json!([{"where":[["name","==","br-ext"]]}]),
    /// )]);
    /// let _changed = client.monitor_cond_change(&monitor_id, &monitor_id, &new_requests)?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub fn monitor_cond_change(
        &mut self,
        old_monitor_id: &Value,
        new_monitor_id: &Value,
        monitor_cond_update_requests: &HashMap<String, Value>,
    ) -> Result<TableUpdates, Error> {
        let res = self.request(
            "monitor_cond_change",
            &json!([old_monitor_id, new_monitor_id, monitor_cond_update_requests]),
        )?;
        Self::parse_table_updates2(&res)
    }

    /// Cancel an active monitor.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use serde_json::json;
    /// use std::collections::HashMap;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let monitor_id = json!("docs_cancel_monitor");
    /// let requests = HashMap::from([("Bridge".to_string(), json!([{}]))]);
    /// let _ = client.monitor("Open_vSwitch", &monitor_id, &requests)?;
    /// client.monitor_cancel(&monitor_id)?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the response is malformed.
    pub fn monitor_cancel(&mut self, monitor_id: &Value) -> Result<(), Error> {
        let res = self.request("monitor_cancel", &json!([monitor_id]))?;
        Self::parse_empty_result(&res, "monitor_cancel")
    }

    /// Cancel a pending request by id.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// // `cancel` is fire-and-forget (RFC 7047 §4.1.9): it writes the
    /// // notification and returns without waiting on a reply, and the
    /// // server silently ignores an id that isn't actually pending. This
    /// // client is synchronous and single-flight, so there is no way to
    /// // have a second request outstanding to cancel from the same
    /// // connection; a real caller would typically only reach for this
    /// // from a background reader in a design this crate doesn't have.
    /// client.cancel(42)?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if writing the cancel request fails.
    pub fn cancel(&mut self, id_to_cancel: u64) -> Result<(), Error> {
        let req = rpc::Rpc::encode("cancel", Value::Null, [id_to_cancel]);
        self.write_json_line(&req)
    }

    /// Convert the database named in `schema` to `schema`.
    ///
    /// This is an Open vSwitch server extension (the `convert` JSON-RPC
    /// method) rather than an RFC 7047 operation. It asks the server to
    /// bring the database up to the given schema, clamping or converting
    /// existing rows as needed.
    ///
    /// In practice `ovsdb-server` reloads the database file as part of a
    /// conversion and drops existing client connections, including the one
    /// that issued the request — reconnect afterward rather than reusing
    /// this `Connection` for further calls.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let schema = client.get_schema("Open_vSwitch")?;
    /// // A schema fetched from the server converts as a no-op; a real
    /// // caller would load a newer `.ovsschema` file here instead.
    /// client.convert("Open_vSwitch", &schema)?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the server rejects the
    /// conversion.
    pub fn convert(&mut self, database: &str, schema: &DatabaseSchema) -> Result<(), Error> {
        let schema_json = serde_json::to_value(schema)?;
        let res = self.request("convert", &json!([database, schema_json]))?;
        Self::parse_empty_result(&res, "convert")
    }

    /// Request a lock and return its granted state.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let acquired = client.lock("docs_lock")?;
    /// println!("acquired={acquired}");
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub fn lock(&mut self, lock_id: &str) -> Result<bool, Error> {
        self.request_lock("lock", lock_id)
    }

    /// Steal a lock and return its granted state.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let _ = client.steal("docs_lock")?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub fn steal(&mut self, lock_id: &str) -> Result<bool, Error> {
        self.request_lock("steal", lock_id)
    }

    fn request_lock(&mut self, method: &str, lock_id: &str) -> Result<bool, Error> {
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
        let result = self.request(method, &json!([lock_id]));
        if result.is_err() {
            self.lock_states
                .insert(lock_id.to_string(), LockState::Idle);
        }
        result.and_then(|value| Self::parse_lock_state(&value, method))
    }

    /// Release a lock previously acquired with `lock` or `steal`.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let _ = client.lock("docs_lock")?;
    /// client.unlock("docs_lock")?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns validation, transport, timeout, or response-shape errors.
    pub fn unlock(&mut self, lock_id: &str) -> Result<(), Error> {
        if !matches!(
            self.lock_states.get(lock_id),
            Some(LockState::PendingUnlock)
        ) {
            return Err(Error::Validation(format!(
                "unlock {lock_id} requires a preceding lock or steal"
            )));
        }
        let result = self.request("unlock", &json!([lock_id]));
        if result.is_ok() {
            self.lock_states
                .insert(lock_id.to_string(), LockState::Idle);
        }
        result.and_then(|value| Self::parse_empty_result(&value, "unlock"))
    }

    /// Wait for and return the next queued notification.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let notif = client.poll_notification()?;
    /// println!("method={}", notif.method());
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the socket read fails or the server closes the
    /// connection.
    pub fn poll_notification(&mut self) -> Result<Notification, Error> {
        loop {
            if let Some(n) = self.notifications.pop_front() {
                return Ok(n);
            }
            let msg = self.receive_message()?;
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
                self.handle_echo(&msg)?;
            }
        }
    }

    /// Wait for the next notification from the server, with a timeout.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use std::time::Duration;
    ///
    /// let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let maybe = client.poll_notification_timeout(Duration::from_secs(1))?;
    /// println!("got={}", maybe.is_some());
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the socket read fails or the server closes the
    /// connection.
    pub fn poll_notification_timeout(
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
            self.transport
                .set_read_timeout(Some(timeout.saturating_sub(elapsed)))?;
            let msg = match self.receive_message() {
                Ok(msg) => msg,
                Err(Error::Transport(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    self.transport.set_read_timeout(None)?;
                    return Ok(self.notifications.pop_front());
                }
                Err(e) => {
                    let _ = self.transport.set_read_timeout(None);
                    return Err(e);
                }
            };

            if self.try_absorb_notification(&msg) {
                self.transport.set_read_timeout(None)?;
                return Ok(self.notifications.pop_front());
            }

            if msg
                .get("method")
                .and_then(Value::as_str)
                .is_some_and(|m| m == "echo")
            {
                self.handle_echo(&msg)?;
            }
        }
    }
}

#[cfg(test)]
mod client_tests {
    use super::*;
    use crate::model::{
        AtomicType, BaseType, ColumnSchema, DatabaseSchema, MaxSize, TableSchema, Type,
    };
    use ops::{Datum, Transaction};
    use rpc::Rpc;
    use serde_json::json;

    #[test]
    fn test_validate_datum_constraints() {
        let typ = Type::Complex {
            key: BaseType::Configured {
                r#type: AtomicType::Integer,
                r#enum: None,
                min_integer: Some(0),
                max_integer: Some(10),
                min_real: None,
                max_real: None,
                min_length: None,
                max_length: None,
                ref_table: None,
                ref_type: None,
            },
            value: None,
            min: 1,
            max: MaxSize::Integer(2),
        };

        // Scalar fallback
        assert!(Datum::new(&typ, &json!(5)).validate().is_ok());
        assert!(Datum::new(&typ, &json!(11)).validate().is_err());

        // Set encoding
        assert!(Datum::new(&typ, &json!(["set", [1, 2]])).validate().is_ok());
        assert!(Datum::new(&typ, &json!(["set", [1, 2, 3]]))
            .validate()
            .is_err()); // max 2
        assert!(Datum::new(&typ, &json!(["set", []])).validate().is_err()); // min 1
    }

    #[test]
    fn test_validate_datum_rejects_invalid_map_encodings() {
        let typ = Type::Complex {
            key: BaseType::Atomic(AtomicType::String),
            value: Some(BaseType::Atomic(AtomicType::String)),
            min: 0,
            max: MaxSize::Unlimited("unlimited".to_string()),
        };

        assert!(Datum::new(&typ, &json!(["map", [["a", "b"]]]))
            .validate()
            .is_ok());
        assert!(Datum::new(&typ, &json!(["set", ["a"]])).validate().is_err());
        assert!(Datum::new(&typ, &json!("a")).validate().is_err());
    }

    #[test]
    fn test_validate_transaction_immutability() {
        let mut tables = HashMap::new();
        let mut columns = HashMap::new();
        columns.insert(
            "name".to_string(),
            ColumnSchema {
                r#type: Type::Atomic(BaseType::Atomic(AtomicType::String)),
                ephemeral: None,
                mutable: Some(false),
            },
        );
        tables.insert(
            "MyTable".to_string(),
            TableSchema {
                columns,
                max_rows: None,
                is_root: None,
                indexes: None,
            },
        );
        let schema = DatabaseSchema {
            name: "test".to_string(),
            version: "1.0.0".to_string(),
            cksum: None,
            tables,
        };

        let insert_op = json!({
            "op": "insert",
            "table": "MyTable",
            "row": {"name": "foo"},
            "uuid-name": "row1"
        });
        assert!(Transaction::new(&schema, &[insert_op]).validate().is_ok());

        let update_op = json!({
            "op": "update",
            "table": "MyTable",
            "where": [],
            "row": {"name": "bar"}
        });
        // Update on immutable column should fail
        assert!(Transaction::new(&schema, &[update_op]).validate().is_err());
    }

    #[test]
    fn test_validate_transaction_accepts_tagged_map_mutations() {
        let mut tables = HashMap::new();
        let mut columns = HashMap::new();
        columns.insert(
            "labels".to_string(),
            ColumnSchema {
                r#type: Type::Complex {
                    key: BaseType::Atomic(AtomicType::String),
                    value: Some(BaseType::Atomic(AtomicType::String)),
                    min: 0,
                    max: MaxSize::Unlimited("unlimited".to_string()),
                },
                ephemeral: None,
                mutable: Some(true),
            },
        );
        tables.insert(
            "MyTable".to_string(),
            TableSchema {
                columns,
                max_rows: None,
                is_root: None,
                indexes: None,
            },
        );
        let schema = DatabaseSchema {
            name: "test".to_string(),
            version: "1.0.0".to_string(),
            cksum: None,
            tables,
        };

        let insert_map = json!({
            "op": "mutate",
            "table": "MyTable",
            "where": [],
            "mutations": [
                ["labels", "insert", ["map", [["k1", "v1"]]]]
            ]
        });
        assert!(Transaction::new(&schema, &[insert_map]).validate().is_ok());

        let delete_map = json!({
            "op": "mutate",
            "table": "MyTable",
            "where": [],
            "mutations": [
                ["labels", "delete", ["map", [["k1", "v1"]]]]
            ]
        });
        assert!(Transaction::new(&schema, &[delete_map]).validate().is_ok());
    }

    #[test]
    fn test_validate_method_params_accepts_zero_op_transact_and_rejects_bad_monitor_arity() {
        assert!(matches!(
            Rpc::validate_method_params("transact", &json!(["Open_vSwitch"])),
            Ok(())
        ));
        assert!(matches!(
            Rpc::validate_method_params("transact", &json!(["Open_vSwitch", {"op":"insert"}])),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_method_params("monitor", &json!(["Open_vSwitch", 1])),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_method_params("monitor_cond", &json!(["Open_vSwitch", 1, {}, "extra"])),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_method_params("monitor", &json!(["Open_vSwitch", 1, {}])),
            Ok(())
        ));
    }

    #[test]
    fn test_validate_transact_op_accepts_shapes() {
        assert!(Rpc::validate_transact_op(
            &json!({"op":"insert","table":"T","row":{},"uuid-name":"row1"})
        )
        .is_ok());
        assert!(Rpc::validate_transact_op(&json!({"op":"insert","table":"T","row":{}})).is_ok());
        assert!(
            Rpc::validate_transact_op(&json!({"op":"update","table":"T","where":[],"row":{}}))
                .is_ok()
        );
        assert!(Rpc::validate_transact_op(
            &json!({"op":"mutate","table":"T","where":[],"mutations":[] })
        )
        .is_ok());
        assert!(Rpc::validate_transact_op(
            &json!({"op":"select","table":"T","where":[],"columns":["a","b"]})
        )
        .is_ok());
        assert!(Rpc::validate_transact_op(&json!({"op":"wait","table":"T","where":[],"columns":["a"],"until":"==","rows":[],"timeout":0})).is_ok());
        assert!(Rpc::validate_transact_op(&json!({"op":"abort"})).is_ok());
        assert!(Rpc::validate_transact_op(&json!({"op":"commit","durable":true})).is_ok());
    }

    #[test]
    fn test_validate_transact_op_rejects_bad_shapes() {
        assert!(Rpc::validate_transact_op(&json!({"op":"insert"})).is_err());
        assert!(Rpc::validate_transact_op(
            &json!({"op":"select","table":"T","where":[],"columns":["a",1]})
        )
        .is_err());
        assert!(Rpc::validate_transact_op(&json!({"op":"wait","table":"T","where":[],"columns":["a"],"until":"maybe","rows":[],"timeout":0})).is_err());
        assert!(Rpc::validate_transact_op(&json!({"op":"commit"})).is_err());
        assert!(Rpc::validate_transact_op(&json!({"op":"wait","table":"T","where":[],"columns":["a"],"until":"==","rows":[],"timeout":"nope"})).is_err());
        assert!(
            Rpc::validate_transact_op(&json!({"op":"insert","table":"T","row":{},"extra":1}))
                .is_err()
        );
        assert!(
            Rpc::validate_transact_op(&json!({"op":"commit","durable":true,"extra":1})).is_err()
        );
        assert!(Rpc::validate_transact_op(&json!({"op":"unknown"})).is_err());
    }

    #[test]
    fn test_validate_transact_response_accepts_extra_error_without_commit() {
        // RFC 7047 4.1.3: the implicit commit at the end of every transact
        // call can produce a trailing <error> element, regardless of
        // whether the transaction staged an explicit "commit" operation.
        let params = json!(["db", {"op":"insert","table":"T","row":{}}]);
        let resp = json!({
            "id": 1,
            "error": null,
            "result": [
                {"uuid": ["uuid", "01234567-89ab-cdef-0123-456789abcdef"]},
                {"error": "boom"}
            ]
        });

        assert!(Rpc::decode("transact", &params, &resp).is_ok());
    }

    #[test]
    fn test_decode_requires_object_shape() {
        assert!(matches!(
            Rpc::decode("echo", &json!([]), json!(null)),
            Err(Error::UnexpectedResponse)
        ));
        assert!(matches!(
            Rpc::decode("echo", &json!([]), json!({"id": 1, "error": null})),
            Err(Error::MissingField("result"))
        ));
        assert!(matches!(
            Rpc::decode("echo", &json!([]), json!({"result": null, "error": null})),
            Err(Error::MissingField("id"))
        ));
        assert!(matches!(
            Rpc::decode(
                "list_dbs",
                &json!([]),
                json!({"id": 1, "result": null, "error": {"error": "x"}})
            ),
            Err(Error::RpcError(_))
        ));
        assert!(matches!(
            Rpc::decode(
                "echo",
                &json!([]),
                json!({"id": 1, "result": [1, 2], "error": null})
            ),
            Ok(v) if v == json!([1, 2])
        ));
    }

    #[test]
    fn test_schema_validation_rejects_bad_shapes() {
        let bad_schema = DatabaseSchema {
            name: "not a valid id".into(),
            version: "1.0".into(),
            cksum: None,
            tables: HashMap::new(),
        };
        assert!(bad_schema.validate().is_err());

        let mut tables = HashMap::new();
        tables.insert(
            "MyTable".to_string(),
            TableSchema {
                columns: HashMap::new(),
                max_rows: Some(0),
                is_root: None,
                indexes: Some(vec![vec![]]),
            },
        );
        let schema = DatabaseSchema {
            name: "good_name".into(),
            version: "1.0.0".into(),
            cksum: None,
            tables,
        };
        assert!(schema.validate().is_err());
    }

    #[test]
    fn test_schema_validation_rejects_enum_with_constraints() {
        let enum_type = BaseType::Configured {
            r#type: AtomicType::Integer,
            r#enum: Some(json!(["set", [1, 2]])),
            min_integer: Some(0),
            max_integer: None,
            min_real: None,
            max_real: None,
            min_length: None,
            max_length: None,
            ref_table: None,
            ref_type: None,
        };
        assert!(enum_type.validate_shape().is_err());
    }

    #[test]
    fn test_validate_method_params_rejects_overlapping_monitor_columns() {
        let params = json!([
            "Open_vSwitch",
            "monitor-id",
            {
                "Open_vSwitch": [
                    {"columns": ["external_ids"], "select": {"initial": true}},
                    {"columns": ["external_ids"], "select": {"initial": true}}
                ]
            }
        ]);
        assert!(Rpc::validate_method_params("monitor", &params).is_err());
    }

    #[test]
    fn test_validate_method_params_rejects_bad_monitor_request_shapes() {
        assert!(matches!(
            Rpc::validate_method_params(
                "monitor",
                &json!(["Open_vSwitch", "monitor-id", {"Open_vSwitch": {}}])
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_method_params(
                "monitor",
                &json!([
                    "Open_vSwitch",
                    "monitor-id",
                    {"Open_vSwitch": [{"columns": ["external_ids"], "unexpected": true}]}
                ])
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_method_params(
                "monitor",
                &json!([
                    "Open_vSwitch",
                    "monitor-id",
                    {"Open_vSwitch": [{"columns": ["external_ids"], "select": {"initial": "yes"}}]}
                ])
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_method_params(
                "monitor",
                &json!([
                    "Open_vSwitch",
                    "monitor-id",
                    {"Open_vSwitch": [{"columns": ["external_ids", "external_ids"], "select": {"initial": true}}]}
                ])
            ),
            Err(Error::Validation(_))
        ));
    }

    #[test]
    fn test_validate_transact_op_rejects_edge_shapes() {
        assert!(matches!(
            Rpc::validate_transact_op(&json!({"op":"insert","table":"T","row":{},"uuid-name":1})),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_transact_op(
                &json!({"op":"select","table":"T","where":[],"columns":["a","a"]})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_transact_op(
                &json!({"op":"mutate","table":"T","where":[],"mutations":[["c","bad",1]]})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_transact_op(
                &json!({"op":"wait","table":"T","where":[],"columns":["a"],"until":"==","rows":[],"timeout":"nope"})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_transact_op(&json!({"op":"comment","comment":1})),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::validate_transact_op(&json!({"op":"assert","lock":1})),
            Err(Error::Validation(_))
        ));
    }

    #[test]
    fn test_decode_rejects_edge_shapes() {
        assert!(matches!(
            Rpc::decode(
                "list_dbs",
                &json!([]),
                json!({"id": 1, "result": ["ok", 1], "error": null})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::decode(
                "get_schema",
                &json!(["Open_vSwitch"]),
                json!({"id": 1, "result": [], "error": null})
            ),
            Err(Error::UnexpectedResponse)
        ));
        assert!(matches!(
            Rpc::decode(
                "monitor_cancel",
                &json!(["monitor-id"]),
                json!({"id": 1, "result": {"x": 1}, "error": null})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::decode(
                "unlock",
                &json!(["lock-id"]),
                json!({"id": 1, "result": {"x": 1}, "error": null})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::decode(
                "transact",
                &json!(["Open_vSwitch", {"op": "insert", "table": "T", "row": {}}]),
                json!({"id": 1, "result": [{"uuid": ["uuid", "550e8400-e29b-41d4-a716-446655440000"]}, null, null], "error": null})
            ),
            Err(Error::Validation(_))
        ));
    }

    #[test]
    fn test_decode_accepts_trailing_commit_error() {
        let params = json!([
            "Open_vSwitch",
            {"op": "insert", "table": "T", "row": {}},
            {"op": "commit", "durable": true}
        ]);
        let resp = json!({
            "id": 1,
            "result": [
                {"uuid": ["uuid", "550e8400-e29b-41d4-a716-446655440000"]},
                {},
                {"error": {"error": "constraint violation", "details": null}}
            ],
            "error": null
        });
        assert!(Rpc::decode("transact", &params, resp).is_ok());
    }

    #[test]
    fn test_decode_accepts_trailing_deferred_error_without_commit_op() {
        // RFC 7047 4.1.3: the implicit commit at the end of every transact
        // call is subject to deferred constraint checks, so the trailing
        // <error> element can appear even when no operation is literally
        // named "commit".
        let params = json!([
            "Open_vSwitch",
            {"op": "insert", "table": "T", "row": {}},
            {"op": "mutate", "table": "T", "where": [], "mutations": []}
        ]);
        let resp = json!({
            "id": 1,
            "result": [
                {"uuid": ["uuid", "550e8400-e29b-41d4-a716-446655440000"]},
                {"count": 0},
                {"error": {"error": "referential integrity violation", "details": null}}
            ],
            "error": null
        });
        assert!(Rpc::decode("transact", &params, resp).is_ok());
    }

    #[test]
    fn test_decode_accepts_string_error() {
        let err = Rpc::decode(
            "monitor_cancel",
            &json!(["monitor-id"]),
            json!({"id": 1, "error": "unknown monitor"}),
        );
        match err {
            Err(Error::RpcError(rpc_err)) => assert_eq!(rpc_err.error, "unknown monitor"),
            other => assert!(other.is_err(), "unexpected result: {other:?}"),
        }
    }

    #[test]
    fn test_decode_rejects_malformed_lock_and_monitor_results() {
        assert!(matches!(
            Rpc::decode(
                "lock",
                &json!(["lock-id"]),
                json!({"id": 1, "result": {"locked": "yes"}, "error": null})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::decode(
                "steal",
                &json!(["lock-id"]),
                json!({"id": 1, "result": {"locked": false}, "error": null})
            ),
            Err(Error::Validation(_))
        ));
        assert!(matches!(
            Rpc::decode(
                "monitor",
                &json!(["Open_vSwitch", "monitor-id", {}]),
                json!({
                    "id": 1,
                    "result": {
                        "Open_vSwitch": {
                            "not-a-uuid": {
                                "old": {}
                            }
                        }
                    },
                    "error": null
                })
            ),
            Err(Error::Validation(_))
        ));
    }

    #[test]
    fn test_validate_notification_payload_rejects_malformed_update() {
        let params = vec![
            json!("monitor-id"),
            json!({
                "Open_vSwitch": {
                    "550e8400-e29b-41d4-a716-446655440000": {
                        "old": "not-an-object"
                    }
                }
            }),
        ];
        assert!(!Connection::validate_notification_payload(
            "update", &params
        ));
    }

    #[test]
    fn test_validate_notification_payload_accepts_valid_update() {
        let params = vec![
            json!("monitor-id"),
            json!({
                "Open_vSwitch": {
                    "550e8400-e29b-41d4-a716-446655440000": {
                        "old": {},
                        "new": {}
                    }
                }
            }),
        ];
        assert!(Connection::validate_notification_payload("update", &params));
    }

    #[test]
    fn test_backoff_options_default_matches_previous_hardcoded_values() {
        let backoff = BackoffOptions::default();
        assert_eq!(backoff.initial, Duration::from_millis(500));
        assert_eq!(backoff.max, Duration::from_secs(8));
        assert_eq!(backoff.multiplier, 2);
    }

    #[test]
    #[allow(clippy::expect_used)] // test-only: assert already confirmed it's Some above
    fn test_parse_notification_decodes_monitor_canceled() {
        let msg = json!({"method": "monitor_canceled", "params": ["m1"], "id": null});
        let notification = Connection::parse_notification_for_test("monitor_canceled", &msg);
        assert_eq!(
            notification,
            Some(Notification::MonitorCanceled("m1".to_string()))
        );
        let notification = notification.expect("decoded above");
        assert_eq!(notification.method(), "monitor_canceled");
        assert_eq!(notification.monitor_id().map(String::as_str), Some("m1"));
        assert_eq!(notification.lock_id(), None);
        assert_eq!(notification.updates(), None);
    }

    #[test]
    fn test_parse_notification_rejects_malformed_monitor_canceled() {
        let msg = json!({"method": "monitor_canceled", "params": [], "id": null});
        assert!(Connection::parse_notification_for_test("monitor_canceled", &msg).is_none());
    }

    #[test]
    fn test_validate_table_updates_rejects_bad_shapes() {
        let bad_table = json!({
            "not a table": {
                "550e8400-e29b-41d4-a716-446655440000": {
                    "old": {}
                }
            }
        });
        assert!(bad_table
            .as_object()
            .is_some_and(|obj| Rpc::validate_table_updates(obj).is_err()));

        let bad_uuid = json!({
            "Open_vSwitch": {
                "not-a-uuid": {
                    "old": {}
                }
            }
        });
        assert!(bad_uuid
            .as_object()
            .is_some_and(|obj| Rpc::validate_table_updates(obj).is_err()));

        let empty_row = json!({
            "Open_vSwitch": {
                "550e8400-e29b-41d4-a716-446655440000": {}
            }
        });
        assert!(empty_row
            .as_object()
            .is_some_and(|obj| Rpc::validate_table_updates(obj).is_err()));

        let unexpected_field = json!({
            "Open_vSwitch": {
                "550e8400-e29b-41d4-a716-446655440000": {
                    "old": {},
                    "extra": {}
                }
            }
        });
        assert!(unexpected_field
            .as_object()
            .is_some_and(|obj| Rpc::validate_table_updates(obj).is_err()));

        let non_object_old = json!({
            "Open_vSwitch": {
                "550e8400-e29b-41d4-a716-446655440000": {
                    "old": "bad"
                }
            }
        });
        assert!(non_object_old
            .as_object()
            .is_some_and(|obj| Rpc::validate_table_updates(obj).is_err()));

        let non_object_new = json!({
            "Open_vSwitch": {
                "550e8400-e29b-41d4-a716-446655440000": {
                    "new": "bad"
                }
            }
        });
        assert!(non_object_new
            .as_object()
            .is_some_and(|obj| Rpc::validate_table_updates(obj).is_err()));
    }

    #[allow(clippy::unwrap_used)] // test-only socket pair setup
    fn test_client() -> Connection {
        let (stream, _peer) = UnixStream::pair().unwrap();
        Connection {
            transport: Box::new(stream),
            read_buf: Vec::new(),
            id_counter: 1,
            notifications: VecDeque::new(),
            lock_states: HashMap::new(),
            schema_cache: HashMap::new(),
            addresses: Vec::new(),
            tls: TLS::Options::default(),
            last_ok: 0,
            last_activity: Instant::now(),
        }
    }

    #[test]
    fn test_parse_notification_accepts_valid_update() {
        let msg = json!({
            "params": [
                "monitor-id",
                {
                    "Open_vSwitch": {
                        "550e8400-e29b-41d4-a716-446655440000": {
                            "old": {},
                            "new": {}
                        }
                    }
                }
            ]
        });
        let parsed = Connection::parse_notification("update", &msg);
        assert!(matches!(
            parsed,
            Some(Notification::Update { method, monitor_id, updates })
                if method == "update"
                    && monitor_id == "monitor-id"
                    && updates.0.len() == 1
        ));
    }

    #[test]
    fn test_next_id_increments() {
        let mut client = test_client();
        assert_eq!(client.next_id(), 1);
        assert_eq!(client.next_id(), 2);
    }

    #[test]
    fn test_lock_and_unlock_state_gates_requests() {
        let mut client = test_client();

        let unlock_err = client.unlock("missing");
        assert!(matches!(unlock_err, Err(Error::Validation(_))));
    }
}
