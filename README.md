# ovsdb

[![CI](https://github.com/henrybarreto/ovsdb/actions/workflows/ci.yml/badge.svg)](https://github.com/henrybarreto/ovsdb/actions/workflows/ci.yml)
![rust edition](https://img.shields.io/badge/rust-2021-black)
![RFC 7047](https://img.shields.io/badge/RFC-7047-2b6cb0)
![status](https://img.shields.io/badge/status-experimental-orange)

`ovsdb` is a Rust client library and CLI (binary name `ovsdb`) for the Open
vSwitch Database Management Protocol,
[RFC 7047](https://www.rfc-editor.org/rfc/rfc7047.html). It talks JSON-RPC
directly to an `ovsdb-server` — schema inspection, transactions, monitoring,
locks, and TLS — plus a schema-agnostic IDL layer (`ovsdb::idl`) for
applications that want a live in-memory replica instead of hand-built
transact ops. There is no production server implementation; `src/server.rs`
is a reserved, empty stub for future work.

## RFC 7047 compliance

Client-side compliance — including known open gaps — is tracked row by row
against the vendored spec text
([`docs/rfc7047.txt`](docs/rfc7047.txt)) in
[`docs/rfc7047-compliance.md`](docs/rfc7047-compliance.md), the single
source of truth for what's done and what isn't.

## Features

- Connect to OVSDB servers over `tcp:`, `unix:`, `tls:` and `ssl:` endpoints
- Request/list database schemas, table/column metadata, schema cksum
- Build and validate transactions client-side before sending them — insert,
  select, update, mutate, delete, wait, commit, abort, comment, assert
- Subscribe to `monitor`/`monitor_cond`/`monitor_cond_since` notifications
  and poll incoming events (blocking or non-blocking)
- Work with OVSDB locks via `lock`, `steal`, and `unlock`
- Use TLS with native system roots or custom CA/client certificates
  (mutual TLS)
- `ovsdb::idl`: a schema-agnostic IDL — a `monitor`-backed, in-memory table
  replica plus a `Transaction` builder (insert/set/mutate/verify/delete,
  `named-uuid` linking) mirroring the operations the reference Python
  `ovs.db.idl` module exposes. Works against any OVSDB database, including
  OVN's `OVN_Northbound`/`OVN_Southbound`.
- Optional `async` feature: `AsyncConnection`/`AsyncIdl`, a tokio-driven
  twin of `Connection`/`Idl` with the same public surface, for applications
  already running an async runtime.

## Installation

Build the crate with Cargo:

```bash
cargo build
```

Enable the optional async client (`AsyncConnection`/`AsyncIdl`, built on
tokio) with the `async` feature:

```bash
cargo build --features async
```

## Quick Start

Using the raw client and hand-built transact ops:

```rust
use ovsdb::client::{ops::Ops, Connection};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = Connection::connect("tcp:127.0.0.1:6640", None)?;

    let databases = client.list_dbs()?;
    println!("databases: {databases:?}");

    let schema = client.get_schema("Open_vSwitch")?;
    println!("schema version: {}", schema.version);

    let txn = vec![
        Ops::comment("example transaction"),
        Ops::abort(),
    ];
    let response = client.transact("Open_vSwitch", txn)?;
    println!("response: {response:?}");

    Ok(())
}
```

## IDL

For applications that want a live, in-memory replica of a database instead
of hand-building raw transact ops, `ovsdb::idl::Idl` monitors every row of
every table and `ovsdb::idl::Transaction` stages RFC 7047 operations against
that replica:

```rust
use ovsdb::client::Connection;
use ovsdb::idl::{named_uuid, Idl, Transaction};
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut connection = Connection::connect("tcp:127.0.0.1:6640", None)?;
    let mut idl = Idl::new(&mut connection, "Open_vSwitch")?;

    // `Bridge` is not a root table: a row inserted here without being
    // linked from somewhere reachable from a root row (here, the singleton
    // `Open_vSwitch` row's `bridges` column) is garbage collected by the
    // server and never appears in the replica.
    let ovs_row = idl
        .table("Open_vSwitch")
        .and_then(|t| t.keys().next().cloned())
        .expect("Open_vSwitch table has its singleton row");

    let mut txn = Transaction::new();
    let bridge = txn.insert("Bridge", json!({"name": "br0"}));
    txn.add_value(
        "Open_vSwitch",
        &json!(["uuid", ovs_row]),
        "bridges",
        &named_uuid(&bridge)?,
    );
    let result = txn.commit(&mut idl)?;
    println!("inserted bridge: {:?}", result.inserted.get(&bridge));

    // Fold in any further server-side changes.
    idl.run()?;

    Ok(())
}
```

`Idl` must have exclusive use of its `Connection` — the notification queue
is shared and un-demultiplexed, so a second `Idl` (or manual
`poll_notification` calls) on the same connection can silently steal
notifications out from under it. See the module docs (`cargo doc --open`,
`ovsdb::idl`) for the full caveat, and
[`docs/rfc7047-compliance.md`](docs/rfc7047-compliance.md)'s IDL layer
section for what's covered and tested.

## Async client

With the `async` feature enabled, `ovsdb::client::async_connection::AsyncConnection`
and `ovsdb::idl::AsyncIdl` mirror `Connection`/`Idl`'s public API one-for-one,
just built on tokio instead of blocking I/O:

```rust
use ovsdb::client::async_connection::AsyncConnection;
use ovsdb::idl::{named_uuid, AsyncIdl, Transaction};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut connection = AsyncConnection::connect("tcp:127.0.0.1:6640", None).await?;
    let mut idl = AsyncIdl::new(&mut connection, "Open_vSwitch").await?;

    // See the sync IDL example above: `Bridge` is not a root table, so the
    // new row must be linked from `Open_vSwitch`'s `bridges` column in the
    // same transaction or the server garbage-collects it.
    let ovs_row = idl
        .table("Open_vSwitch")
        .and_then(|t| t.keys().next().cloned())
        .expect("Open_vSwitch table has its singleton row");

    let mut txn = Transaction::new();
    let bridge = txn.insert("Bridge", json!({"name": "br0"}));
    txn.add_value(
        "Open_vSwitch",
        &json!(["uuid", ovs_row]),
        "bridges",
        &named_uuid(&bridge)?,
    );
    let result = txn.commit_async(&mut idl).await?;
    println!("inserted bridge: {:?}", result.inserted.get(&bridge));

    Ok(())
}
```

Same single-connection, single-flight design as the sync client (see
`Connection`'s concurrency-model docs) — an `AsyncConnection` just awaits
instead of blocking, it doesn't add background tasks or shared state.

## CLI

The binary is named `ovsdb`. Every subcommand hangs off `client`:

```bash
cargo run -- --help
cargo run -- client --help
```

| Subcommand                          | Purpose                                             |
| ------------------------------------ | ---------------------------------------------------- |
| `list-dbs`                          | List databases available on the server              |
| `get-schema`                        | Fetch a database's full schema                      |
| `get-schema-version`                | Fetch just a database's schema version              |
| `get-schema-cksum`                  | Fetch just a database's schema checksum              |
| `list-tables`                       | List a database's tables                             |
| `list-columns`                      | List a table's columns                               |
| `convert`                           | Send an `ovsdb-server`-only schema conversion         |
| `needs-conversion`                  | Check whether a schema conversion is needed          |
| `transact` / `query`                | Send a raw transact payload (JSON array of ops)      |
| `monitor` / `monitor-cond` / `monitor-cond-since` | Subscribe to table update notifications |
| `wait`                              | Block until the database reaches a given state       |
| `dump`                              | Dump a database's tables as JSON                     |
| `backup` / `restore`                | Back up a database to JSON, or restore from a backup |
| `lock` / `steal` / `unlock`         | Acquire, forcibly take, or release a named lock      |

Global flags: `-p`/`--pretty` (pretty-print JSON output), and on `client`
itself `--ca-cert`, `--client-cert`, `--client-key` (PEM paths for TLS /
mutual TLS; `--client-cert` and `--client-key` must be supplied together).

### Examples

List databases available on the server:

```bash
cargo run -- client list-dbs tcp:127.0.0.1:6640
```

Inspect the schema for `Open_vSwitch`:

```bash
cargo run -- client get-schema tcp:127.0.0.1:6640 Open_vSwitch
```

Send a simple transaction payload:

```bash
cargo run -- client transact tcp:127.0.0.1:6640 '["Open_vSwitch", {"op":"comment","comment":"hello"}]'
```

Connect over TLS with a custom CA bundle and a client certificate:

```bash
cargo run -- client --ca-cert ca.pem --client-cert client.pem --client-key client-key.pem \
  list-dbs ssl:127.0.0.1:6640
```

## Development

```bash
cargo build
cargo test
```

Most integration tests need a running Docker daemon. See
[`CLAUDE.md`](CLAUDE.md) for the full command reference, lint policy, and
CI/Docker details.

## License

[MIT](LICENSE)
