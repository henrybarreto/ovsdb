//! A generic, schema-driven IDL.
//!
//! A monitored in-memory replica of every row in an OVSDB database, plus a
//! [`Transaction`] builder for the RFC 7047 transact operations.
//!
//! This mirrors the operations the reference Python `ovs.db.idl` module
//! exposes to application code (`Idl`/`Row`/`Transaction`): a replica seeded
//! and kept in sync via `monitor`, and a transaction builder covering
//! insert, update ("set"), mutate (including the set/map element helpers
//! and integer `increment`), `wait` (used as a read-modify-write "verify"),
//! delete, comment, and lock assertion. It is schema-agnostic, so the same
//! `Idl` works against any OVSDB database, including OVN's
//! `OVN_Northbound`/`OVN_Southbound`.
//!
//! Unlike the Python IDL, this client is synchronous: [`Transaction::commit`]
//! sends the transaction and makes a best-effort attempt to also absorb the
//! server's corresponding `update` notification before returning, but a
//! caller that needs the replica fully current afterward should still call
//! [`Idl::run`] again (or [`Idl::wait_for_update`] to block for it).

#[cfg(feature = "async")]
use crate::client::async_connection::AsyncConnection;
use crate::client::error::Error;
use crate::client::ops::Ops;
use crate::client::{Connection, Notification, Row, TableUpdates, TransactionOutcome};
use crate::client::{TransactionResponse, Uuid as ClientUuid};
use crate::model::{BaseType, DatabaseSchema, RefType, Type};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// Fold a batch of table updates into a replica, keyed by table then row
/// UUID. Shared by [`Idl`] and (behind the `tokio` feature) `AsyncIdl`.
fn apply_updates(tables: &mut HashMap<String, HashMap<String, Row>>, updates: &TableUpdates) {
    for (table, rows) in &updates.0 {
        let replica = tables.entry(table.clone()).or_default();
        for (uuid, update) in rows {
            if let Some(row) = update.new_row() {
                replica.insert(uuid.clone(), row.clone());
            } else {
                replica.remove(uuid);
            }
        }
    }
}

/// Apply a notification to a replica if it belongs to `monitor_id`,
/// otherwise queue it in `pending`. Returns `true` if it updated the
/// replica. Shared by [`Idl`] and (behind the `tokio` feature) `AsyncIdl`.
fn absorb_notification(
    tables: &mut HashMap<String, HashMap<String, Row>>,
    pending: &mut VecDeque<Notification>,
    monitor_id: &str,
    notification: Notification,
) -> bool {
    match notification {
        Notification::Update {
            monitor_id: n_monitor_id,
            updates,
            ..
        } if n_monitor_id == monitor_id => {
            apply_updates(tables, &updates);
            true
        }
        other => {
            pending.push_back(other);
            false
        }
    }
}

/// Returns whether `table` is a root table per `schema` (RFC 7047 §3.2),
/// applying the RFC's backward-compatibility rule: if no table in the
/// schema declares `isRoot: true`, every table is considered root (the
/// schema predates `isRoot`). Shared by [`Idl`] and (behind the `async`
/// feature) `AsyncIdl`.
fn is_root_table(schema: &DatabaseSchema, table: &str) -> Option<bool> {
    if !schema.tables.contains_key(table) {
        return None;
    }
    let any_declared_root = schema.tables.values().any(|t| t.is_root == Some(true));
    if !any_declared_root {
        return Some(true);
    }
    Some(
        schema
            .tables
            .get(table)
            .and_then(|t| t.is_root)
            .unwrap_or(false),
    )
}

/// Extract a `(refTable, refType)` pair from a column's declared type, if
/// it (or its set/map element type) is a UUID with a `"refTable"`
/// constraint (RFC 7047 §3.2's `<base-type>`; `refType` defaults to
/// `Strong` when `refTable` is set but `refType` is omitted). Shared by
/// [`Idl`] and (behind the `async` feature) `AsyncIdl`.
fn base_type_reference(column_type: &Type) -> Option<(&str, RefType)> {
    let bases: [&BaseType; 2] = match column_type {
        Type::Atomic(base) => [base, base],
        Type::Complex { key, value, .. } => [key, value.as_ref().unwrap_or(key)],
    };
    bases.into_iter().find_map(|base| {
        let BaseType::Configured {
            ref_table: Some(ref_table),
            ref_type,
            ..
        } = base
        else {
            return None;
        };
        Some((
            ref_table.as_str(),
            ref_type.clone().unwrap_or(RefType::Strong),
        ))
    })
}

/// Decode a full OVSDB wire-notation set value (`["set", [...]]`, or a bare
/// scalar for a singleton set) into its elements. Shared by
/// [`Transaction::write_partial_set`].
fn set_elements(value: &Value) -> Vec<Value> {
    match value {
        Value::Array(items) if items.first().and_then(Value::as_str) == Some("set") => items
            .get(1)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        other => vec![other.clone()],
    }
}

/// Decode a full OVSDB wire-notation map value (`["map", [[key, value],
/// ...]]`) into its key-value pairs. Shared by
/// [`Transaction::write_partial_map`].
fn map_entries(value: &Value) -> Vec<(Value, Value)> {
    let Value::Array(items) = value else {
        return Vec::new();
    };
    if items.first().and_then(Value::as_str) != Some("map") {
        return Vec::new();
    }
    let Some(pairs) = items.get(1).and_then(Value::as_array) else {
        return Vec::new();
    };
    pairs
        .iter()
        .filter_map(|pair| {
            let pair = pair.as_array()?;
            Some((pair.first()?.clone(), pair.get(1)?.clone()))
        })
        .collect()
}

/// A monitored, in-memory replica of every row in every table of a
/// database, kept in sync via `monitor`.
///
/// An `Idl` must have exclusive use of its `Connection`: the connection's
/// notification queue is shared and un-demultiplexed, so if the same
/// `Connection` (or a clone of it) is used by a second `Idl` or by manual
/// `poll_notification`/`poll_notification_timeout` calls, whichever caller
/// drains a given notification first "steals" it — the other consumer has
/// no way to observe it and its replica silently falls behind.
pub struct Idl<'a> {
    connection: &'a mut Connection,
    database: String,
    monitor_id: String,
    tables: HashMap<String, HashMap<String, Row>>,
    pending: VecDeque<Notification>,
    schema: DatabaseSchema,
}

impl<'a> Idl<'a> {
    /// Open `database` on `connection` and seed the replica with every row
    /// currently in every table.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use ovsdb::idl::{named_uuid, Idl, Transaction};
    /// use serde_json::json;
    ///
    /// let mut connection = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let mut idl = Idl::new(&mut connection, "Open_vSwitch")?;
    ///
    /// // `Bridge` is not a root table (confirm with `is_root_table` rather
    /// // than just trusting this comment): a row inserted here without
    /// // being linked from somewhere reachable from a root row (here, the
    /// // singleton `Open_vSwitch` row's `bridges` column) is garbage
    /// // collected by the server and never appears in the replica.
    /// assert_eq!(idl.is_root_table("Open_vSwitch"), Some(true));
    /// assert_eq!(idl.is_root_table("Bridge"), Some(false));
    /// let ovs_row = idl
    ///     .table("Open_vSwitch")
    ///     .and_then(|t| t.keys().next().cloned())
    ///     .expect("Open_vSwitch table has its singleton row");
    ///
    /// let mut txn = Transaction::new();
    /// let bridge = txn.insert("Bridge", json!({"name": "br0"}));
    /// txn.add_value(
    ///     "Open_vSwitch",
    ///     &json!(["uuid", ovs_row]),
    ///     "bridges",
    ///     &named_uuid(&bridge)?,
    /// );
    /// let result = txn.commit(&mut idl)?;
    /// println!("inserted bridge: {:?}", result.inserted.get(&bridge));
    ///
    /// // Fold in any further server-side changes.
    /// idl.run()?;
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if fetching the schema or the initial `monitor`
    /// snapshot fails.
    pub fn new(connection: &'a mut Connection, database: &str) -> Result<Self, Error> {
        let schema = connection.get_schema(database)?;
        let mut requests = HashMap::with_capacity(schema.tables.len());
        for table in schema.tables.keys() {
            requests.insert(table.clone(), json!([{}]));
        }
        Self::new_with_requests(connection, database, &requests)
    }

    /// Open `database` on `connection` and seed the replica using a
    /// caller-supplied monitor request per table, in the same shape
    /// `Connection::monitor` accepts (e.g. `[{"columns": [...], "where":
    /// [...]}]` to replicate only a subset of columns/rows of a table).
    /// Tables not present in `requests` are not monitored or replicated.
    ///
    /// # Errors
    ///
    /// Returns an error if the initial `monitor` snapshot fails.
    pub fn new_with_requests(
        connection: &'a mut Connection,
        database: &str,
        requests: &HashMap<String, Value>,
    ) -> Result<Self, Error> {
        // The base `monitor` method's per-row notification shape
        // (`{"old": ..., "new": ...}`) is what `RowUpdate`/`TableUpdates`
        // decode; `monitor_cond`'s `update2`/`update3` notifications use a
        // different per-row shape (`insert`/`modify`/`delete` keys) that
        // isn't compatible with this replica's decoding.
        let schema = connection.get_schema(database)?;
        let monitor_id = format!("idl-{database}");
        let initial = connection.monitor(database, &json!(monitor_id), requests)?;

        let mut idl = Self {
            connection,
            database: database.to_string(),
            monitor_id,
            tables: HashMap::new(),
            pending: VecDeque::new(),
            schema,
        };
        idl.apply(&initial);
        Ok(idl)
    }

    /// The database name this IDL is monitoring.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// A handle to the underlying connection, e.g. for `lock`/`steal`/
    /// `unlock` alongside the replica.
    #[must_use]
    pub const fn connection(&self) -> &Connection {
        self.connection
    }

    /// The current replica of a table, keyed by row UUID.
    #[must_use]
    pub fn table(&self, name: &str) -> Option<&HashMap<String, Row>> {
        self.tables.get(name)
    }

    /// Look up a single row by table and UUID.
    #[must_use]
    pub fn row(&self, table: &str, uuid: &str) -> Option<&Row> {
        self.tables.get(table)?.get(uuid)
    }

    /// Drain notifications that did not belong to this IDL's own monitor
    /// (e.g. `locked`/`stolen` notifications received on the same shared
    /// connection).
    pub fn take_pending(&mut self) -> Vec<Notification> {
        self.pending.drain(..).collect()
    }

    /// Returns whether `table` is a root table (RFC 7047 §3.2's
    /// `<table-schema>` `"isRoot"`), or `None` if `table` isn't in the
    /// schema.
    ///
    /// A row in a non-root table is retained by the server only while at
    /// least one *strong* reference to it exists from another row; an
    /// unreferenced row is deleted at the next transaction commit (see the
    /// `Bridge`-row-vanishes example in [`Idl::new`]'s doc comment). This
    /// mirrors the reference C client's `struct
    /// ovsdb_idl_table_class::is_root` (`lib/ovsdb-idl-provider.h`), which
    /// the IDL there uses to decide whether to even send a `delete` op for
    /// an unreferenced row (see `docs/c-client-comparison.md`'s Transact
    /// operations family for the full comparison) — this crate only
    /// exposes the same information, without changing
    /// [`Transaction::delete`]'s existing behavior of always sending a
    /// real `delete` op.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::Connection;
    /// use ovsdb::idl::Idl;
    ///
    /// let mut connection = Connection::connect("tcp:127.0.0.1:6640", None)?;
    /// let idl = Idl::new(&mut connection, "Open_vSwitch")?;
    /// assert_eq!(idl.is_root_table("Open_vSwitch"), Some(true));
    /// assert_eq!(idl.is_root_table("Bridge"), Some(false));
    /// # Ok::<(), ovsdb::client::error::Error>(())
    /// ```
    #[must_use]
    pub fn is_root_table(&self, table: &str) -> Option<bool> {
        is_root_table(&self.schema, table)
    }

    /// Returns the referenced table name and reference strength for
    /// `column` of `table`, if that column (or its set/map element type)
    /// is a UUID with a `"refTable"` constraint (RFC 7047 §3.2's
    /// `<base-type>`). Returns `None` if the table, column, or a
    /// `refTable` constraint doesn't exist.
    ///
    /// This is the scoped equivalent of the reference C client's
    /// reference-arc graph (`ovsdb_idl_get_row_arc`,
    /// `lib/ovsdb-idl-provider.h`): rather than automatically tracking and
    /// clearing arcs between live rows, this exposes the underlying schema
    /// metadata so a caller can follow a reference manually via
    /// [`Idl::row`].
    #[must_use]
    pub fn column_reference(&self, table: &str, column: &str) -> Option<(&str, RefType)> {
        let column_schema = self.schema.tables.get(table)?.columns.get(column)?;
        base_type_reference(&column_schema.r#type)
    }

    fn apply(&mut self, updates: &TableUpdates) {
        apply_updates(&mut self.tables, updates);
    }

    /// Apply a notification if it belongs to this IDL's monitor, otherwise
    /// queue it for `take_pending`. Returns `true` if it updated the
    /// replica.
    fn absorb(&mut self, notification: Notification) -> bool {
        absorb_notification(
            &mut self.tables,
            &mut self.pending,
            &self.monitor_id,
            notification,
        )
    }

    /// Drain and apply every notification already queued for this
    /// connection, without blocking for more. Returns how many update
    /// batches were applied to the replica.
    ///
    /// # Errors
    ///
    /// Returns an error if polling the connection fails.
    pub fn run(&mut self) -> Result<usize, Error> {
        let mut applied = 0usize;
        while let Some(notification) = self.connection.poll_notification_timeout(Duration::ZERO)? {
            if self.absorb(notification) {
                applied += 1;
            }
        }
        Ok(applied)
    }

    /// Block until this IDL's monitor delivers at least one update
    /// notification, applying it (and anything already queued) to the
    /// replica.
    ///
    /// # Errors
    ///
    /// Returns an error if polling the connection fails.
    pub fn wait_for_update(&mut self) -> Result<(), Error> {
        loop {
            let notification = self.connection.poll_notification()?;
            if self.absorb(notification) {
                return Ok(());
            }
        }
    }
}

/// Async twin of [`Idl`], built on [`AsyncConnection`].
///
/// See [`Idl`]'s doc comment for the exclusive-connection-use caveat, which
/// applies here too.
#[cfg(feature = "async")]
#[allow(clippy::module_name_repetitions)]
pub struct AsyncIdl<'a> {
    connection: &'a mut AsyncConnection,
    database: String,
    monitor_id: String,
    tables: HashMap<String, HashMap<String, Row>>,
    pending: VecDeque<Notification>,
    schema: DatabaseSchema,
}

#[cfg(feature = "async")]
impl<'a> AsyncIdl<'a> {
    /// Open `database` on `connection` and seed the replica with every row
    /// currently in every table, mirroring [`Idl::new`].
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use ovsdb::client::async_connection::AsyncConnection;
    /// use ovsdb::idl::{named_uuid, AsyncIdl, Transaction};
    /// use serde_json::json;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), ovsdb::client::error::Error> {
    /// let mut connection = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    /// let mut idl = AsyncIdl::new(&mut connection, "Open_vSwitch").await?;
    ///
    /// // `Bridge` is not a root table (confirm with `is_root_table` rather
    /// // than just trusting this comment): a row inserted here without
    /// // being linked from somewhere reachable from a root row (here, the
    /// // singleton `Open_vSwitch` row's `bridges` column) is garbage
    /// // collected by the server and never appears in the replica.
    /// assert_eq!(idl.is_root_table("Open_vSwitch"), Some(true));
    /// assert_eq!(idl.is_root_table("Bridge"), Some(false));
    /// let ovs_row = idl
    ///     .table("Open_vSwitch")
    ///     .and_then(|t| t.keys().next().cloned())
    ///     .expect("Open_vSwitch table has its singleton row");
    ///
    /// let mut txn = Transaction::new();
    /// let bridge = txn.insert("Bridge", json!({"name": "br0"}));
    /// txn.add_value(
    ///     "Open_vSwitch",
    ///     &json!(["uuid", ovs_row]),
    ///     "bridges",
    ///     &named_uuid(&bridge)?,
    /// );
    /// let result = txn.commit_async(&mut idl).await?;
    /// println!("inserted bridge: {:?}", result.inserted.get(&bridge));
    ///
    /// // Fold in any further server-side changes.
    /// idl.run().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if fetching the schema or the initial `monitor`
    /// snapshot fails.
    pub async fn new(connection: &'a mut AsyncConnection, database: &str) -> Result<Self, Error> {
        let schema = connection.get_schema(database).await?;
        let mut requests = HashMap::with_capacity(schema.tables.len());
        for table in schema.tables.keys() {
            requests.insert(table.clone(), json!([{}]));
        }
        Self::new_with_requests(connection, database, &requests).await
    }

    /// Open `database` on `connection` and seed the replica using a
    /// caller-supplied monitor request per table, mirroring
    /// [`Idl::new_with_requests`].
    ///
    /// # Errors
    ///
    /// Returns an error if the initial `monitor` snapshot fails.
    pub async fn new_with_requests(
        connection: &'a mut AsyncConnection,
        database: &str,
        requests: &HashMap<String, Value>,
    ) -> Result<Self, Error> {
        let schema = connection.get_schema(database).await?;
        let monitor_id = format!("idl-{database}");
        let initial = connection
            .monitor(database, &json!(monitor_id), requests)
            .await?;

        let mut idl = Self {
            connection,
            database: database.to_string(),
            monitor_id,
            tables: HashMap::new(),
            pending: VecDeque::new(),
            schema,
        };
        apply_updates(&mut idl.tables, &initial);
        Ok(idl)
    }

    /// The database name this IDL is monitoring.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// A handle to the underlying connection, e.g. for `lock`/`steal`/
    /// `unlock` alongside the replica.
    #[must_use]
    pub const fn connection(&self) -> &AsyncConnection {
        self.connection
    }

    /// The current replica of a table, keyed by row UUID.
    #[must_use]
    pub fn table(&self, name: &str) -> Option<&HashMap<String, Row>> {
        self.tables.get(name)
    }

    /// Look up a single row by table and UUID.
    #[must_use]
    pub fn row(&self, table: &str, uuid: &str) -> Option<&Row> {
        self.tables.get(table)?.get(uuid)
    }

    /// Returns whether `table` is a root table, mirroring [`Idl::is_root_table`].
    #[must_use]
    pub fn is_root_table(&self, table: &str) -> Option<bool> {
        is_root_table(&self.schema, table)
    }

    /// Returns the referenced table name and reference strength for
    /// `column` of `table`, mirroring [`Idl::column_reference`].
    #[must_use]
    pub fn column_reference(&self, table: &str, column: &str) -> Option<(&str, RefType)> {
        let column_schema = self.schema.tables.get(table)?.columns.get(column)?;
        base_type_reference(&column_schema.r#type)
    }

    /// Drain notifications that did not belong to this IDL's own monitor.
    pub fn take_pending(&mut self) -> Vec<Notification> {
        self.pending.drain(..).collect()
    }

    fn absorb(&mut self, notification: Notification) -> bool {
        absorb_notification(
            &mut self.tables,
            &mut self.pending,
            &self.monitor_id,
            notification,
        )
    }

    /// Drain and apply every notification already queued for this
    /// connection, without blocking for more. Returns how many update
    /// batches were applied to the replica.
    ///
    /// # Errors
    ///
    /// Returns an error if polling the connection fails.
    pub async fn run(&mut self) -> Result<usize, Error> {
        let mut applied = 0usize;
        while let Some(notification) = self
            .connection
            .poll_notification_timeout(Duration::ZERO)
            .await?
        {
            if self.absorb(notification) {
                applied += 1;
            }
        }
        Ok(applied)
    }

    /// Block until this IDL's monitor delivers at least one update
    /// notification, applying it (and anything already queued) to the
    /// replica.
    ///
    /// # Errors
    ///
    /// Returns an error if polling the connection fails.
    pub async fn wait_for_update(&mut self) -> Result<(), Error> {
        loop {
            let notification = self.connection.poll_notification().await?;
            if self.absorb(notification) {
                return Ok(());
            }
        }
    }
}

/// The RFC 7047 `<row>` condition selecting a row by its `_uuid` column,
/// used to target update/mutate/wait/delete operations. `row` is either a
/// [`uuid_ref`] (a row that already exists server-side) or a [`named_uuid`]
/// (a row inserted earlier in the same transaction).
fn where_uuid(row: &Value) -> Value {
    json!(["_uuid", "==", row])
}

/// A `["uuid", uuid]` reference to a row that already exists server-side.
#[must_use]
pub fn uuid_ref(uuid: &str) -> Value {
    json!(["uuid", uuid])
}

/// A `["named-uuid", name]` reference to a row inserted earlier in the same
/// transaction, for use as another operation's row/where value.
///
/// # Errors
///
/// Returns an error if `name` does not match RFC 7047's `<id>` grammar
/// (`[a-zA-Z_][a-zA-Z0-9_]*`) — every name `Transaction::insert` itself
/// generates satisfies this, so this only rejects a caller-supplied name.
pub fn named_uuid(name: &str) -> Result<Value, Error> {
    if !crate::strings::is_id(name) {
        return Err(Error::Validation(format!(
            "named-uuid name {name:?} MUST match <id> grammar ([a-zA-Z_][a-zA-Z0-9_]*)"
        )));
    }
    Ok(json!(["named-uuid", name]))
}

/// The result of a committed [`Transaction`].
///
/// Holds the raw per-operation results, plus the server-assigned UUID for
/// each row staged via `Transaction::insert`, keyed by the placeholder name
/// that was returned at the time.
pub struct CommitResult {
    /// The raw transaction response, one entry per staged operation.
    pub response: TransactionResponse,
    /// Server-assigned row UUIDs for rows inserted in this transaction,
    /// keyed by the `uuid-name` placeholder `Transaction::insert` returned.
    pub inserted: HashMap<String, ClientUuid>,
}

/// A staged set of RFC 7047 transact operations.
///
/// Mirrors the operations the reference Python IDL exposes on
/// `Row`/`Transaction`: insert, set (update), mutate (including the
/// set/map element helpers and integer `increment`), `wait` (used as a
/// read-modify-write "verify"), delete, comment, and lock assertion.
#[derive(Debug, Default)]
pub struct Transaction {
    ops: Vec<Value>,
    inserts: Vec<(usize, String)>,
}

impl Transaction {
    const COMMIT_DRAIN_TIMEOUT: Duration = Duration::from_millis(200);

    /// Start a new, empty transaction.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stage an `insert`, returning the `uuid-name` placeholder that other
    /// operations staged in this same transaction can reference via
    /// [`named_uuid`].
    pub fn insert(&mut self, table: &str, row: Value) -> String {
        let name = format!("txnrow{}", self.inserts.len());
        let index = self.ops.len();
        self.ops.push(Ops::insert(table, row, Some(&name)));
        self.inserts.push((index, name.clone()));
        name
    }

    /// Stage an update ("set") of columns on `row` (a [`uuid_ref`] or
    /// [`named_uuid`]).
    pub fn set(&mut self, table: &str, row: &Value, new_row: Value) {
        self.ops
            .push(Ops::update(table, &[where_uuid(row)], new_row));
    }

    /// Stage a `mutate` on `row` (a [`uuid_ref`] or [`named_uuid`]).
    pub fn mutate(&mut self, table: &str, row: &Value, mutations: &[Value]) {
        self.ops
            .push(Ops::mutate(table, &[where_uuid(row)], mutations));
    }

    /// Stage adding `key` to a set (or set-of-keys map) column, mirroring
    /// `Row.addvalue`.
    pub fn add_value(&mut self, table: &str, row: &Value, column: &str, key: &Value) {
        self.mutate(table, row, &[json!([column, "insert", ["set", [key]]])]);
    }

    /// Stage removing `key` from a set column, mirroring `Row.delvalue`.
    pub fn del_value(&mut self, table: &str, row: &Value, column: &str, key: &Value) {
        self.mutate(table, row, &[json!([column, "delete", ["set", [key]]])]);
    }

    /// Stage setting `key` to `value` in a map column, mirroring
    /// `Row.setkey`.
    ///
    /// RFC 7047's `insert` mutator only adds a key-value pair to a map if
    /// the key isn't already present, so an overwrite is staged as a
    /// `delete` of any existing pair for `key` followed by an `insert` of
    /// the new pair, both within the same `mutate` op (so they apply
    /// against the column's pre-mutation state).
    pub fn set_key(&mut self, table: &str, row: &Value, column: &str, key: &Value, value: &Value) {
        self.mutate(
            table,
            row,
            &[
                json!([column, "delete", ["set", [key]]]),
                json!([column, "insert", ["map", [[key, value]]]]),
            ],
        );
    }

    /// Stage removing `key` from a map column, mirroring `Row.delkey`.
    pub fn del_key(&mut self, table: &str, row: &Value, column: &str, key: &Value) {
        self.del_value(table, row, column, key);
    }

    /// Diff two full set-column values and stage only the added/removed
    /// elements via [`add_value`](Self::add_value)/[`del_value`](Self::del_value),
    /// instead of requiring the caller to compute the diff themselves.
    ///
    /// `old`/`new` are full OVSDB wire-notation set values (`["set", [...]]`,
    /// or a bare scalar for a singleton set). This is the Rust equivalent of
    /// the reference C client's `ovsdb_idl_txn_write_partial_set`
    /// (`lib/ovsdb-set-op.c`).
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::idl::Transaction;
    /// use serde_json::json;
    ///
    /// let mut txn = Transaction::new();
    /// let row = json!(["uuid", "550e8400-e29b-41d4-a716-446655440000"]);
    /// let old = json!(["set", ["a", "b"]]);
    /// let new = json!(["set", ["b", "c"]]);
    /// txn.write_partial_set("T", &row, "strings", &old, &new);
    /// ```
    pub fn write_partial_set(
        &mut self,
        table: &str,
        row: &Value,
        column: &str,
        old: &Value,
        new: &Value,
    ) {
        let old_elements = set_elements(old);
        let new_elements = set_elements(new);
        for element in &new_elements {
            if !old_elements.contains(element) {
                self.add_value(table, row, column, element);
            }
        }
        for element in &old_elements {
            if !new_elements.contains(element) {
                self.del_value(table, row, column, element);
            }
        }
    }

    /// Diff two full map-column values and stage only the added/changed/
    /// removed key-value pairs via [`set_key`](Self::set_key)/
    /// [`del_key`](Self::del_key), instead of requiring the caller to
    /// compute the diff themselves.
    ///
    /// `old`/`new` are full OVSDB wire-notation map values (`["map",
    /// [[key, value], ...]]`). This is the Rust equivalent of the reference
    /// C client's `ovsdb_idl_txn_write_partial_map` (`lib/ovsdb-map-op.c`).
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::idl::Transaction;
    /// use serde_json::json;
    ///
    /// let mut txn = Transaction::new();
    /// let row = json!(["uuid", "550e8400-e29b-41d4-a716-446655440000"]);
    /// let old = json!(["map", [["k1", "v1"]]]);
    /// let new = json!(["map", [["k1", "v2"], ["k2", "v3"]]]);
    /// txn.write_partial_map("T", &row, "external_ids", &old, &new);
    /// ```
    pub fn write_partial_map(
        &mut self,
        table: &str,
        row: &Value,
        column: &str,
        old: &Value,
        new: &Value,
    ) {
        let old_entries = map_entries(old);
        let new_entries = map_entries(new);
        for (key, value) in &new_entries {
            let unchanged = old_entries
                .iter()
                .any(|(old_key, old_value)| old_key == key && old_value == value);
            if !unchanged {
                self.set_key(table, row, column, key, value);
            }
        }
        for (key, _) in &old_entries {
            if !new_entries.iter().any(|(new_key, _)| new_key == key) {
                self.del_key(table, row, column, key);
            }
        }
    }

    /// Stage incrementing an integer column by 1, mirroring
    /// `Row.increment`.
    pub fn increment(&mut self, table: &str, row: &Value, column: &str) {
        self.mutate(table, row, &[json!([column, "+=", 1])]);
    }

    /// Stage a `wait`: abort the transaction if `columns`' current values
    /// on `row` don't match `expected`, mirroring `Row.verify`.
    pub fn verify(&mut self, table: &str, row: &Value, columns: &[String], expected: Value) {
        self.ops.push(Ops::wait(
            table,
            &[where_uuid(row)],
            columns,
            "==",
            &[expected],
            Some(0),
        ));
    }

    /// Stage deleting `row` (a [`uuid_ref`] or [`named_uuid`]).
    pub fn delete(&mut self, table: &str, row: &Value) {
        self.ops.push(Ops::delete(table, &[where_uuid(row)]));
    }

    /// Stage a comment recorded in the database's transaction history.
    pub fn comment(&mut self, comment: &str) {
        self.ops.push(Ops::comment(comment));
    }

    /// Stage asserting that a previously acquired lock is still held.
    pub fn assert_lock(&mut self, lock: &str) {
        self.ops.push(Ops::assert(lock));
    }

    /// Send the staged operations and make a best-effort attempt to fold
    /// the resulting change into `idl`'s replica before returning (see the
    /// module docs for why this is best-effort, not guaranteed).
    ///
    /// If any staged operation failed, RFC 7047 atomicity means the whole
    /// transaction was rolled back server-side, even though earlier,
    /// individually-"successful" operations (e.g. an insert) still have a
    /// normal-looking result entry in `response`. In that case
    /// `CommitResult::inserted` is left empty rather than reporting UUIDs
    /// for rows that were never actually persisted.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction request fails or a subsequent
    /// notification poll fails.
    pub fn commit(self, idl: &mut Idl) -> Result<CommitResult, Error> {
        let Self { ops, inserts } = self;
        let response = idl.connection.transact(&idl.database, ops)?;
        let failed = response
            .entries
            .iter()
            .any(|outcome| matches!(outcome, TransactionOutcome::Error(_)));

        // A failed (rolled-back) transaction changes nothing, so no
        // `update` notification will ever arrive for it — draining further
        // would just block for the full timeout with nothing to absorb.
        if !failed && idl.run()? == 0 {
            // Nothing was already queued, so give the server's notification
            // a bounded window to arrive. Loop within that window instead
            // of polling once: a `Connection` may be shared with manual
            // `lock`/`steal` calls (see `Idl`'s doc comment), so the first
            // notification to arrive isn't necessarily this transaction's
            // own — absorb and keep waiting until the deadline instead of
            // stopping after one unrelated notification.
            let deadline = Instant::now() + Self::COMMIT_DRAIN_TIMEOUT;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let Some(notification) = idl.connection.poll_notification_timeout(remaining)?
                else {
                    break;
                };
                if idl.absorb(notification) {
                    break;
                }
            }
        }

        let mut inserted = HashMap::with_capacity(inserts.len());
        if !failed {
            for (index, name) in inserts {
                if let Some(uuid) = response.get(index).and_then(TransactionOutcome::uuid) {
                    inserted.insert(name, ClientUuid(uuid.clone()));
                }
            }
        }

        Ok(CommitResult { response, inserted })
    }
}

#[cfg(feature = "async")]
impl Transaction {
    /// Async twin of [`commit`](Self::commit), built on [`AsyncIdl`].
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction request fails or a subsequent
    /// notification poll fails.
    pub async fn commit_async(self, idl: &mut AsyncIdl<'_>) -> Result<CommitResult, Error> {
        let Self { ops, inserts } = self;
        let response = idl.connection.transact(&idl.database, ops).await?;
        let failed = response
            .entries
            .iter()
            .any(|outcome| matches!(outcome, TransactionOutcome::Error(_)));

        if !failed && idl.run().await? == 0 {
            let deadline = Instant::now() + Self::COMMIT_DRAIN_TIMEOUT;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let Some(notification) =
                    idl.connection.poll_notification_timeout(remaining).await?
                else {
                    break;
                };
                if idl.absorb(notification) {
                    break;
                }
            }
        }

        let mut inserted = HashMap::with_capacity(inserts.len());
        if !failed {
            for (index, name) in inserts {
                if let Some(uuid) = response.get(index).and_then(TransactionOutcome::uuid) {
                    inserted.insert(name, ClientUuid(uuid.clone()));
                }
            }
        }

        Ok(CommitResult { response, inserted })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)] // test-only: a panicking assertion is the desired failure mode
mod tests {
    use super::*;

    #[test]
    fn named_uuid_accepts_id_grammar() {
        assert!(named_uuid("row0").is_ok());
        assert!(named_uuid("_row").is_ok());
        assert!(named_uuid("Row_0").is_ok());
    }

    #[test]
    fn named_uuid_rejects_non_id_grammar() {
        assert!(named_uuid("0row").is_err());
        assert!(named_uuid("bad name").is_err());
        assert!(named_uuid("").is_err());
        assert!(named_uuid("row-0").is_err());
    }

    fn schema_with_root_and_non_root_tables() -> DatabaseSchema {
        use crate::model::{AtomicType, ColumnSchema, TableSchema};
        use std::collections::HashMap;

        let string_column = |ref_table: Option<&str>, ref_type: Option<RefType>| ColumnSchema {
            r#type: if ref_table.is_some() {
                Type::Atomic(BaseType::Configured {
                    r#type: AtomicType::Uuid,
                    r#enum: None,
                    min_integer: None,
                    max_integer: None,
                    min_real: None,
                    max_real: None,
                    min_length: None,
                    max_length: None,
                    ref_table: ref_table.map(str::to_string),
                    ref_type,
                })
            } else {
                Type::Atomic(BaseType::Atomic(AtomicType::String))
            },
            ephemeral: None,
            mutable: None,
        };

        DatabaseSchema {
            name: "DB".to_string(),
            version: "1.0.0".to_string(),
            cksum: None,
            tables: HashMap::from([
                (
                    "Root".to_string(),
                    TableSchema {
                        columns: HashMap::from([("name".to_string(), string_column(None, None))]),
                        max_rows: None,
                        is_root: Some(true),
                        indexes: None,
                    },
                ),
                (
                    "Leaf".to_string(),
                    TableSchema {
                        columns: HashMap::from([
                            ("strong_ref".to_string(), string_column(Some("Root"), None)),
                            (
                                "weak_ref".to_string(),
                                string_column(Some("Root"), Some(RefType::Weak)),
                            ),
                        ]),
                        max_rows: None,
                        is_root: None,
                        indexes: None,
                    },
                ),
            ]),
        }
    }

    #[test]
    fn is_root_table_reflects_schema_is_root() {
        let schema = schema_with_root_and_non_root_tables();
        assert_eq!(is_root_table(&schema, "Root"), Some(true));
        assert_eq!(is_root_table(&schema, "Leaf"), Some(false));
        assert_eq!(is_root_table(&schema, "Missing"), None);
    }

    #[test]
    fn is_root_table_applies_pre_isroot_compat_rule() {
        // No table declares `isRoot: true` -- per RFC 7047 SS3.2, every
        // table is then considered a root table (backward compatibility
        // with schemas that predate `isRoot`).
        let mut schema = schema_with_root_and_non_root_tables();
        schema
            .tables
            .get_mut("Root")
            .expect("Root table present")
            .is_root = None;
        assert!(schema.tables.values().all(|t| t.is_root.is_none()));
        assert_eq!(is_root_table(&schema, "Leaf"), Some(true));
        assert_eq!(is_root_table(&schema, "Root"), Some(true));
    }

    #[test]
    fn column_reference_returns_ref_table_and_default_strong_type() {
        let schema = schema_with_root_and_non_root_tables();
        let leaf = schema.tables.get("Leaf").expect("Leaf table present");
        let root = schema.tables.get("Root").expect("Root table present");
        assert_eq!(
            base_type_reference(
                &leaf
                    .columns
                    .get("strong_ref")
                    .expect("strong_ref column present")
                    .r#type
            ),
            Some(("Root", RefType::Strong))
        );
        assert_eq!(
            base_type_reference(
                &leaf
                    .columns
                    .get("weak_ref")
                    .expect("weak_ref column present")
                    .r#type
            ),
            Some(("Root", RefType::Weak))
        );
        assert_eq!(
            base_type_reference(
                &root
                    .columns
                    .get("name")
                    .expect("name column present")
                    .r#type
            ),
            None
        );
    }

    #[test]
    fn write_partial_set_stages_only_added_and_removed_elements() {
        let mut txn = Transaction::new();
        let row = json!(["uuid", "550e8400-e29b-41d4-a716-446655440000"]);
        txn.write_partial_set(
            "T",
            &row,
            "strings",
            &json!(["set", ["a", "b"]]),
            &json!(["set", ["b", "c"]]),
        );
        assert_eq!(txn.ops.len(), 2);
        let insert_op = txn.ops.first().expect("insert op staged");
        let delete_op = txn.ops.get(1).expect("delete op staged");
        assert_eq!(
            insert_op["mutations"],
            json!([["strings", "insert", ["set", ["c"]]]])
        );
        assert_eq!(
            delete_op["mutations"],
            json!([["strings", "delete", ["set", ["a"]]]])
        );
    }

    #[test]
    fn write_partial_map_stages_added_changed_and_removed_keys() {
        let mut txn = Transaction::new();
        let row = json!(["uuid", "550e8400-e29b-41d4-a716-446655440000"]);
        txn.write_partial_map(
            "T",
            &row,
            "external_ids",
            &json!(["map", [["k1", "v1"], ["k2", "v2"]]]),
            &json!(["map", [["k1", "v1"], ["k2", "v3"], ["k3", "v4"]]]),
        );
        // k1 unchanged -> no op; k2 changed -> set_key (delete+insert);
        // k3 added -> set_key (delete+insert, delete is a no-op server-side).
        assert_eq!(txn.ops.len(), 2);
        let changed_op = txn.ops.first().expect("changed-key op staged");
        let added_op = txn.ops.get(1).expect("added-key op staged");
        assert_eq!(
            changed_op["mutations"],
            json!([
                ["external_ids", "delete", ["set", ["k2"]]],
                ["external_ids", "insert", ["map", [["k2", "v3"]]]]
            ])
        );
        assert_eq!(
            added_op["mutations"],
            json!([
                ["external_ids", "delete", ["set", ["k3"]]],
                ["external_ids", "insert", ["map", [["k3", "v4"]]]]
            ])
        );
    }
}
