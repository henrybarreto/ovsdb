#![allow(
    unused_mut,
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stderr,
    clippy::unused_async
)]

//! Client-level reconnect/backoff/failover/probe operational tests, plus the
//! `monitor_cond_change` OVS extension. None of this is RFC 7047 core (see
//! `docs/rfc7047-compliance.md`'s "Operational resilience" section), but it
//! is exercised the same way real-server RFC coverage is.

mod support;

use ovsdb::client::ops::Ops as ops;
use ovsdb::client::{Connection as Client, TransactionOutcome};
use serde_json::json;
use std::collections::HashMap;
use std::net::TcpListener;
use std::time::Duration;

use support::{unique_name, Context, Result, TestOvsDBClient};

const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";

fn start_custom() -> Result<TestOvsDBClient> {
    TestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB)
}

/// Bind an ephemeral local TCP port and immediately drop the listener, so
/// the returned address is guaranteed unreachable (nothing accepts on it).
fn unreachable_addr() -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").context("bind throwaway listener")?;
    let addr = listener.local_addr().context("get throwaway addr")?;
    drop(listener);
    Ok(format!("tcp:{addr}"))
}

#[test]
fn reconnect_after_server_restart_restores_usable_connection() -> Result<()> {
    let mut tc = start_custom()?;
    tc.client.list_dbs().context("sanity list_dbs")?;

    support::kill_ovsdb_server(&tc.container)?;
    tc.restart_custom_server()?;

    tc.client
        .reconnect_with_backoff(Duration::from_secs(10))
        .context("reconnect after server restart")?;

    let dbs = tc.client.list_dbs().context("list_dbs after reconnect")?;
    assert!(dbs.iter().any(|db| db == RFC7047_DB));

    Ok(())
}

#[test]
fn connect_any_prefers_first_reachable_address() -> Result<()> {
    let tc = start_custom()?;
    let bad = unreachable_addr()?;

    let mut client = Client::connect_any(&[bad.as_str(), tc.addr.as_str()], None)
        .context("connect_any with one bad and one good address")?;

    let dbs = client.list_dbs().context("list_dbs via connect_any")?;
    assert!(dbs.iter().any(|db| db == RFC7047_DB));

    Ok(())
}

#[test]
fn connect_any_all_unreachable_fails() -> Result<()> {
    let bad_one = unreachable_addr()?;
    let bad_two = unreachable_addr()?;

    let result = Client::connect_any(&[bad_one.as_str(), bad_two.as_str()], None);
    assert!(
        result.is_err(),
        "expected connect_any to fail when every address is unreachable"
    );

    Ok(())
}

#[test]
fn probe_if_idle_sends_echo_after_interval() -> Result<()> {
    let mut tc = start_custom()?;

    let probed = tc
        .client
        .probe_if_idle(Duration::ZERO)
        .context("probe_if_idle with zero interval")?;
    assert!(probed, "expected a probe to be sent when interval is zero");

    Ok(())
}

#[test]
fn probe_if_idle_noop_when_recent() -> Result<()> {
    let mut tc = start_custom()?;
    tc.client.list_dbs().context("touch last_activity")?;

    let probed = tc
        .client
        .probe_if_idle(Duration::from_secs(60))
        .context("probe_if_idle with a long interval")?;
    assert!(
        !probed,
        "expected no probe to be sent right after recent activity"
    );

    Ok(())
}

#[test]
fn probe_if_idle_errors_after_server_killed() -> Result<()> {
    let mut tc = start_custom()?;
    support::kill_ovsdb_server(&tc.container)?;

    let result = tc.client.probe_if_idle(Duration::ZERO);
    assert!(
        result.is_err(),
        "expected probe_if_idle's echo to fail against a killed server"
    );

    Ok(())
}

/// Two independently-addressed servers: the first successful connection is
/// via the first container, then that container is stopped so `reconnect`
/// (addresses unchanged) has to fall through to the second address.
///
/// This stops the whole container rather than killing the `ovsdb-server`
/// process inside it: killing just the process leaves `docker-proxy` still
/// accepting TCP connections on the mapped host port (it only resets the
/// connection once it tries and fails to reach the dead backend), which
/// would make a fresh `dial()`/`reconnect()` appear to "succeed" at the TCP
/// layer even though nothing is actually listening. Stopping the container
/// tears down the port mapping entirely, giving a real ECONNREFUSED.
#[test]
fn reconnect_falls_through_to_next_address_after_failure() -> Result<()> {
    let tc_a = start_custom()?;
    let tc_b = start_custom()?;

    let mut client = Client::connect_any(&[tc_a.addr.as_str(), tc_b.addr.as_str()], None)
        .context("initial connect_any via the first address")?;

    tc_a.container.stop().context("stop the first container")?;

    client
        .reconnect()
        .context("reconnect should fall through to the second address")?;

    let dbs = client
        .list_dbs()
        .context("list_dbs via the fallen-through connection")?;
    assert!(dbs.iter().any(|db| db == RFC7047_DB));

    Ok(())
}

#[test]
fn connect_any_with_backoff_prefers_reachable() -> Result<()> {
    let tc = start_custom()?;
    let bad = unreachable_addr()?;

    let mut client = Client::connect_any_with_backoff(
        &[bad.as_str(), tc.addr.as_str()],
        None,
        Duration::from_secs(5),
    )
    .context("connect_any_with_backoff with one bad and one good address")?;

    let dbs = client
        .list_dbs()
        .context("list_dbs via connect_any_with_backoff")?;
    assert!(dbs.iter().any(|db| db == RFC7047_DB));

    Ok(())
}

/// A short `max_elapsed` against a permanently-dead server should exhaust
/// the retry loop and return `Err` rather than hanging or retrying forever.
///
/// Stops the container (see `reconnect_falls_through_to_next_address_after_failure`'s
/// doc comment for why killing just the in-container process isn't enough
/// to make a fresh `dial()` actually fail).
#[test]
fn reconnect_with_backoff_gives_up_after_deadline() -> Result<()> {
    let tc = start_custom()?;
    let mut client = Client::connect(&tc.addr, None).context("initial connect")?;

    tc.container.stop().context("stop container")?;

    let start = std::time::Instant::now();
    let result = client.reconnect_with_backoff(Duration::from_millis(750));
    assert!(
        result.is_err(),
        "expected reconnect_with_backoff to give up once max_elapsed passes"
    );
    assert!(
        start.elapsed() < Duration::from_secs(30),
        "reconnect_with_backoff should not retry well past its own deadline"
    );

    Ok(())
}

fn scalar_row(name: &str) -> serde_json::Value {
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
}

fn insert_scalar(client: &mut Client, name: &str) -> Result<()> {
    let reply = client
        .transact(
            RFC7047_DB,
            vec![ops::insert("ScalarTypes", scalar_row(name), None)],
        )
        .context("insert scalar row")?;
    match reply.entries.as_slice() {
        [TransactionOutcome::Insert { .. }] => Ok(()),
        other => Err(err!("expected a single insert outcome, got {other:?}")),
    }
}

fn monitor_cond_request(name: &str) -> HashMap<String, serde_json::Value> {
    let mut requests = HashMap::new();
    requests.insert(
        "ScalarTypes".to_string(),
        json!([{
            "columns": ["name"],
            "where": [["name", "==", name]],
            "select": {"initial": true, "insert": true, "delete": true, "modify": true}
        }]),
    );
    requests
}

/// `monitor_cond_change`'s update-requests entries only accept `columns`
/// and `where` - `select` is set at `monitor_cond` creation time and can't
/// be changed here.
fn monitor_cond_change_request(name: &str) -> HashMap<String, serde_json::Value> {
    let mut requests = HashMap::new();
    requests.insert(
        "ScalarTypes".to_string(),
        json!([{
            "where": [["name", "==", name]],
        }]),
    );
    requests
}

#[test]
fn monitor_cond_change_updates_conditions() -> Result<()> {
    let mut tc = start_custom()?;
    let name_a = unique_name("monitor-cond-change-a");
    let name_b = unique_name("monitor-cond-change-b");
    insert_scalar(&mut tc.client, &name_a)?;
    insert_scalar(&mut tc.client, &name_b)?;

    let monitor_id = json!(unique_name("monitor-cond-change"));
    let initial = tc
        .client
        .monitor_cond(RFC7047_DB, &monitor_id, &monitor_cond_request(&name_a))
        .context("start monitor_cond")?;
    assert_eq!(
        initial.get("ScalarTypes").map_or(0, HashMap::len),
        1,
        "initial monitor_cond snapshot should contain only the matching row"
    );

    let _changed = tc
        .client
        .monitor_cond_change(
            &monitor_id,
            &monitor_id,
            &monitor_cond_change_request(&name_b),
        )
        .context("monitor_cond_change")?;

    // The RPC reply itself is empty; the now-matching row arrives as a
    // follow-up `update2`/`update3` notification, same as any other
    // monitor_cond change in ovsdb-server.
    let notif = tc
        .client
        .poll_notification_timeout(Duration::from_secs(5))
        .context("poll for post-change notification")?
        .ok_or_else(|| err!("timed out waiting for monitor_cond_change notification"))?;
    let ovsdb::client::Notification::Update { updates, .. } = notif else {
        return Err(err!(
            "expected an update-shaped notification, got {notif:?}"
        ));
    };
    let rows = updates
        .get("ScalarTypes")
        .ok_or_else(|| err!("monitor_cond_change notification missing ScalarTypes table"))?;
    assert!(
        rows.values().any(|row| row
            .new
            .as_ref()
            .and_then(|r| r.get("name"))
            .and_then(serde_json::Value::as_str)
            == Some(name_b.as_str())),
        "expected monitor_cond_change to report the newly-matching row {name_b}, got {rows:?}"
    );

    Ok(())
}

#[test]
fn monitor_cond_change_unknown_monitor_fails() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-cond-change-unknown");
    insert_scalar(&mut tc.client, &name)?;

    let bad_id = json!(unique_name("monitor-cond-change-does-not-exist"));
    let result =
        tc.client
            .monitor_cond_change(&bad_id, &bad_id, &monitor_cond_change_request(&name));

    assert!(
        result.is_err(),
        "expected monitor_cond_change against an unknown monitor id to fail"
    );

    Ok(())
}

#[test]
fn refresh_schema_bypasses_cache() -> Result<()> {
    let mut tc = start_custom()?;

    let cached = tc.client.get_schema(RFC7047_DB).context("get_schema")?;
    let refreshed = tc
        .client
        .refresh_schema(RFC7047_DB)
        .context("refresh_schema")?;
    assert_eq!(
        cached.version, refreshed.version,
        "refresh_schema should re-fetch the same unchanged schema from the server"
    );

    Ok(())
}

#[test]
fn clear_schema_cache_then_get_schema_refetches() -> Result<()> {
    let mut tc = start_custom()?;

    let before = tc.client.get_schema(RFC7047_DB).context("get_schema")?;
    tc.client
        .clear_schema_cache()
        .context("clear_schema_cache")?;
    let after = tc
        .client
        .get_schema(RFC7047_DB)
        .context("get_schema after clear_schema_cache")?;

    assert_eq!(
        before.version, after.version,
        "get_schema after clear_schema_cache should re-fetch and still match"
    );

    Ok(())
}

#[test]
fn next_id_increments() -> Result<()> {
    let mut tc = start_custom()?;

    let first = tc.client.next_id();
    let second = tc.client.next_id();
    assert!(
        second > first,
        "next_id should return a monotonically increasing id, got {first} then {second}"
    );

    Ok(())
}
