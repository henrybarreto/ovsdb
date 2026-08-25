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

//! Basic harness smoke tests for the test infrastructure.

mod support;

use serde_json::json;
use support::{read_raw_json, send_raw_json, Result, TestOvsDBClient};

#[test]
fn harness_starts_real_ovsdb_server() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    assert_ne!(tc.host, "");
    assert!(tc.port > 0);
    assert!(tc.addr.starts_with("tcp:"));

    Ok(())
}

#[test]
fn harness_client_can_list_dbs() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    let dbs = tc.client.list_dbs()?;

    assert!(
        dbs.iter().any(|db| db == "Open_vSwitch"),
        "expected Open_vSwitch database, got {dbs:?}"
    );

    Ok(())
}

#[test]
fn harness_client_can_get_open_vswitch_schema() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    let schema = tc.client.get_schema("Open_vSwitch")?;

    assert!(
        schema.tables.contains_key("Open_vSwitch"),
        "expected Open_vSwitch table in schema"
    );

    Ok(())
}

#[test]
fn harness_second_client_can_connect() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    let mut client2 = tc.second_client()?;
    let dbs = client2.list_dbs()?;

    assert!(
        dbs.iter().any(|db| db == "Open_vSwitch"),
        "expected Open_vSwitch database from second client, got {dbs:?}"
    );

    Ok(())
}

/// Exercises `Connection::dial`'s `unix:` scheme branch and `UnixStream`'s
/// `Transport` impl against a real server, via
/// `TestOvsDBClient::start_plain_unix`'s host-mounted socket directory.
#[test]
fn harness_client_can_connect_over_unix_socket() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain_unix()?;

    assert!(tc.addr.starts_with("unix:"));

    let dbs = tc.client.list_dbs()?;
    assert!(
        dbs.iter().any(|db| db == "Open_vSwitch"),
        "expected Open_vSwitch database over a unix socket connection, got {dbs:?}"
    );

    let schema = tc.client.get_schema("Open_vSwitch")?;
    assert!(schema.tables.contains_key("Open_vSwitch"));

    Ok(())
}

#[test]
fn harness_raw_tcp_can_send_echo() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    let mut stream = tc.raw_tcp_stream()?;

    send_raw_json(
        &mut stream,
        &json!({
            "method": "echo",
            "params": ["hello"],
            "id": 1
        }),
    )?;

    let mut leftover = Vec::new();
    let response = read_raw_json(&mut stream, &mut leftover)?;

    assert_eq!(response.get("result"), Some(&json!(["hello"])));
    assert_eq!(response.get("error"), Some(&json!(null)));
    assert_eq!(response.get("id"), Some(&json!(1)));

    Ok(())
}
