#![cfg(feature = "async")]
#![allow(
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::unused_async
)]

//! Async-path integration tests: `AsyncConnection`/`AsyncIdl` against a real
//! `ovsdb-server`, exercising the same request/transact/monitor/IDL
//! operations the sync suite covers, to confirm the tokio-based twin behaves
//! the same as `Connection`/`Idl`. Run with `cargo test --features async`
//! (requires Docker, per the crate's usual real-server test convention).
//!
//! Containers are started with `AsyncTestOvsDBClient`, the testcontainers
//! native-async harness (`AsyncRunner`/`AsyncBuilder`), not
//! `TestOvsDBClient`'s `SyncRunner`/`SyncBuilder`: the sync wrappers drive
//! their own internal tokio runtime via `block_on`, which panics when called
//! from inside a `#[tokio::test]` runtime.
//!
//! `Containerfile.ovsdb-server` bootstraps the database with a bare
//! `ovsdb-tool create`, which leaves the `Open_vSwitch` table (root, but
//! never auto-populated) empty, and `Bridge` is not itself a root table —
//! so a `Bridge` insert not linked into some `Open_vSwitch` row's `bridges`
//! set is garbage-collected within the same transaction and no `update`
//! notification is ever sent for it. Every test here that inserts a
//! `Bridge` row therefore also inserts (this container always starts empty)
//! and links an `Open_vSwitch` row in the same transaction.

mod support;

use ovsdb::client::ops::Ops;
use ovsdb::idl::{named_uuid, AsyncIdl, Transaction};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::TcpListener;
use std::time::Duration;
use support::{unique_name, AsyncTestOvsDBClient, Context, Result};

const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";

async fn start_custom() -> Result<AsyncTestOvsDBClient> {
    AsyncTestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB).await
}

/// Bind an ephemeral local TCP port and immediately drop the listener, so
/// the returned address is guaranteed unreachable (nothing accepts on it).
fn unreachable_addr() -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").context("bind throwaway listener")?;
    let addr = listener.local_addr().context("get throwaway addr")?;
    drop(listener);
    Ok(format!("tcp:{addr}"))
}

#[tokio::test]
async fn async_connection_basic_round_trip() -> Result<()> {
    let mut tc = AsyncTestOvsDBClient::start_plain().await?;

    let dbs = tc.client.list_dbs().await?;
    assert!(dbs.iter().any(|db| db == "Open_vSwitch"));

    let echoed = tc.client.echo("hello-async").await?;
    assert_eq!(echoed, "hello-async");

    let schema = tc.client.get_schema("Open_vSwitch").await?;
    assert!(schema.tables.contains_key("Bridge"));

    Ok(())
}

#[tokio::test]
async fn async_connection_transact_and_monitor() -> Result<()> {
    let mut tc = AsyncTestOvsDBClient::start_plain().await?;

    let mut requests = HashMap::new();
    requests.insert(
        "Bridge".to_string(),
        json!([{
            "columns": ["name"],
            "select": {"initial": true, "insert": true, "delete": true, "modify": true}
        }]),
    );
    let monitor_id_str = unique_name("async-monitor");
    let monitor_id = json!(monitor_id_str);
    tc.client
        .monitor("Open_vSwitch", &monitor_id, &requests)
        .await?;

    let name = unique_name("br-async");
    let tx = vec![
        Ops::insert("Open_vSwitch", json!({}), Some("root")),
        Ops::insert("Bridge", json!({"name": name}), Some("new_bridge")),
        Ops::mutate(
            "Open_vSwitch",
            &[json!(["_uuid", "==", ["named-uuid", "root"]])],
            &[json!([
                "bridges",
                "insert",
                ["set", [["named-uuid", "new_bridge"]]]
            ])],
        ),
    ];
    let reply = tc.client.transact("Open_vSwitch", tx).await?;
    assert_eq!(reply.len(), 3);

    let notification = tc.client.poll_notification().await?;
    assert_eq!(
        notification.monitor_id().map(String::as_str),
        Some(monitor_id_str.as_str())
    );
    let updates = notification.updates().ok_or("missing table updates")?;
    let bridge_updates = updates.get("Bridge").ok_or("missing Bridge updates")?;
    assert!(bridge_updates.values().any(|u| u
        .new_row()
        .and_then(|r| r.get("name"))
        .and_then(Value::as_str)
        == Some(name.as_str())));

    Ok(())
}

#[tokio::test]
async fn async_idl_replicates_insert() -> Result<()> {
    let mut tc = AsyncTestOvsDBClient::start_plain().await?;
    let mut idl = AsyncIdl::new(&mut tc.client, "Open_vSwitch").await?;

    let name = unique_name("br-idl-async");
    let mut txn = Transaction::new();
    let root = txn.insert("Open_vSwitch", json!({}));
    let placeholder = txn.insert("Bridge", json!({"name": name}));
    txn.mutate(
        "Open_vSwitch",
        &named_uuid(&root)?,
        &[json!([
            "bridges",
            "insert",
            ["set", [named_uuid(&placeholder)?]]
        ])],
    );
    let result = txn.commit_async(&mut idl).await?;

    let uuid = result
        .inserted
        .get(&placeholder)
        .ok_or("insert did not return a row uuid")?;
    let row = idl
        .row("Bridge", &uuid.0)
        .ok_or("inserted row was not replicated")?;
    assert_eq!(row.get("name").and_then(Value::as_str), Some(name.as_str()));

    Ok(())
}

#[tokio::test]
async fn async_lock_free_then_held_then_released() -> Result<()> {
    let mut tc = start_custom().await?;
    let mut client2 = tc.second_client().await?;
    let lock = unique_name("async-lock").replace('-', "_");

    assert!(tc.client.lock(&lock).await?, "expected free lock granted");
    assert!(
        !client2.lock(&lock).await?,
        "second client should not acquire held lock"
    );

    tc.client.unlock(&lock).await?;

    let notif = client2
        .poll_notification_timeout(Duration::from_secs(5))
        .await?
        .ok_or("timed out waiting for locked notification")?;
    assert_eq!(notif.method(), "locked");
    assert_eq!(notif.lock_id().map(String::as_str), Some(lock.as_str()));

    client2.unlock(&lock).await?;

    Ok(())
}

#[tokio::test]
async fn async_steal_notifies_original_owner() -> Result<()> {
    let mut tc = start_custom().await?;
    let mut client2 = tc.second_client().await?;
    let lock = unique_name("async-steal").replace('-', "_");

    assert!(tc.client.lock(&lock).await?);
    assert!(client2.steal(&lock).await?, "steal should report acquired");

    let notif = tc
        .client
        .poll_notification_timeout(Duration::from_secs(5))
        .await?
        .ok_or("timed out waiting for stolen notification")?;
    assert_eq!(notif.method(), "stolen");
    assert_eq!(notif.lock_id().map(String::as_str), Some(lock.as_str()));

    client2.unlock(&lock).await?;

    Ok(())
}

#[tokio::test]
async fn async_reconnect_with_backoff_restores_usable_connection() -> Result<()> {
    let mut tc = start_custom().await?;
    tc.client.list_dbs().await.context("sanity list_dbs")?;

    support::kill_ovsdb_server_async(&tc.container).await?;
    tc.restart_custom_server().await?;

    tc.client
        .reconnect_with_backoff(Duration::from_secs(10))
        .await
        .context("reconnect after server restart")?;

    let dbs = tc
        .client
        .list_dbs()
        .await
        .context("list_dbs after reconnect")?;
    assert!(dbs.iter().any(|db| db == RFC7047_DB));

    Ok(())
}

#[tokio::test]
async fn async_connect_any_with_backoff_prefers_reachable() -> Result<()> {
    let tc = start_custom().await?;
    let bad = unreachable_addr()?;

    let mut client = ovsdb::client::async_connection::AsyncConnection::connect_any_with_backoff(
        &[bad.as_str(), tc.addr.as_str()],
        None,
        Duration::from_secs(5),
    )
    .await
    .context("connect_any_with_backoff with one bad and one good address")?;

    let dbs = client
        .list_dbs()
        .await
        .context("list_dbs via connect_any_with_backoff")?;
    assert!(dbs.iter().any(|db| db == RFC7047_DB));

    Ok(())
}

#[tokio::test]
async fn async_probe_if_idle_sends_echo_after_interval() -> Result<()> {
    let mut tc = start_custom().await?;

    let probed = tc
        .client
        .probe_if_idle(Duration::ZERO)
        .await
        .context("probe_if_idle with zero interval")?;
    assert!(probed, "expected a probe to be sent when interval is zero");

    Ok(())
}

#[tokio::test]
async fn async_probe_if_idle_noop_when_recent() -> Result<()> {
    let mut tc = start_custom().await?;
    tc.client.list_dbs().await.context("touch last_activity")?;

    let probed = tc
        .client
        .probe_if_idle(Duration::from_secs(60))
        .await
        .context("probe_if_idle with a long interval")?;
    assert!(
        !probed,
        "expected no probe to be sent right after recent activity"
    );

    Ok(())
}

#[tokio::test]
async fn async_monitor_cond_change_updates_conditions_then_cancel() -> Result<()> {
    let mut tc = start_custom().await?;
    let name_a = unique_name("async-monitor-cond-a");
    let name_b = unique_name("async-monitor-cond-b");

    let scalar_row = |name: &str| {
        json!({
            "name": name,
            "i": 1,
            "r": 1.5,
            "b": true,
            "s": "initial",
            "u": ["uuid", "550e8400-e29b-41d4-a716-446655440001"],
            "enum_s": "a",
            "limited_i": 1,
            "limited_r": 1.5,
            "limited_s": "ok"
        })
    };
    tc.client
        .transact(
            RFC7047_DB,
            vec![Ops::insert("ScalarTypes", scalar_row(&name_a), None)],
        )
        .await
        .context("insert row a")?;
    tc.client
        .transact(
            RFC7047_DB,
            vec![Ops::insert("ScalarTypes", scalar_row(&name_b), None)],
        )
        .await
        .context("insert row b")?;

    let mut requests_a = HashMap::new();
    requests_a.insert(
        "ScalarTypes".to_string(),
        json!([{
            "columns": ["name"],
            "where": [["name", "==", name_a]],
            "select": {"initial": true, "insert": true, "delete": true, "modify": true}
        }]),
    );
    let monitor_id = json!(unique_name("async-monitor-cond"));
    let initial = tc
        .client
        .monitor_cond(RFC7047_DB, &monitor_id, &requests_a)
        .await
        .context("start monitor_cond")?;
    assert_eq!(initial.get("ScalarTypes").map_or(0, HashMap::len), 1);

    let mut requests_b = HashMap::new();
    requests_b.insert(
        "ScalarTypes".to_string(),
        json!([{"where": [["name", "==", name_b]]}]),
    );
    tc.client
        .monitor_cond_change(&monitor_id, &monitor_id, &requests_b)
        .await
        .context("monitor_cond_change")?;

    let notif = tc
        .client
        .poll_notification_timeout(Duration::from_secs(5))
        .await
        .context("poll for post-change notification")?
        .ok_or("timed out waiting for monitor_cond_change notification")?;
    let updates = notif.updates().ok_or("missing table updates")?;
    let rows = updates
        .get("ScalarTypes")
        .ok_or("monitor_cond_change notification missing ScalarTypes table")?;
    assert!(rows.values().any(|u| u
        .new_row()
        .and_then(|r| r.get("name"))
        .and_then(Value::as_str)
        == Some(name_b.as_str())));

    tc.client
        .monitor_cancel(&monitor_id)
        .await
        .context("monitor_cancel")?;

    Ok(())
}

#[tokio::test]
async fn async_cancel_sends_without_hanging() -> Result<()> {
    let mut tc = AsyncTestOvsDBClient::start_plain().await?;

    tc.client.cancel(999_999).await?;

    let echoed = tc.client.echo("after-cancel").await?;
    assert_eq!(echoed, "after-cancel");

    Ok(())
}

#[tokio::test]
async fn async_convert_same_schema_is_a_noop_success() -> Result<()> {
    let mut tc = AsyncTestOvsDBClient::start_plain().await?;

    let schema = tc.client.get_schema("Open_vSwitch").await?;
    tc.client
        .convert("Open_vSwitch", &schema)
        .await
        .context("re-converting a database to its own current schema")?;

    let schema_after = tc.client.get_schema("Open_vSwitch").await?;
    assert_eq!(schema_after.version, schema.version);

    Ok(())
}
