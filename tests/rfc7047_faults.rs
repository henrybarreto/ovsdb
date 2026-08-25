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

//! RFC 7047 §4 fault-injection tests: connection loss, server death, and
//! malformed server error payloads.
//!
//! Some tests use the real ovsdb-server test harness plus destructive
//! `kill_ovsdb_server`; others build a minimal inline fake TCP responder to
//! deterministically control what bytes the "server" sends back, since a
//! real, well-behaved ovsdb-server will not spontaneously emit malformed
//! error payloads.

mod support;

use ovsdb::client::error::Error as OvsdbError;
use ovsdb::client::Connection as Client;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use support::{unique_name, Context, Result, TestOvsDBClient};

const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";

fn start_custom() -> Result<TestOvsDBClient> {
    TestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB)
}

/// Spin up a minimal fake TCP "server" on an ephemeral port. `handler` is
/// invoked once per accepted connection with the raw stream.
fn spawn_fake_server<F>(handler: F) -> Result<(String, thread::JoinHandle<()>)>
where
    F: FnOnce(TcpStream) + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").context("bind fake server listener")?;
    let addr = listener.local_addr().context("get fake server addr")?;

    let join = thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            handler(stream);
        }
    });

    Ok((format!("tcp:{addr}"), join))
}

fn read_one_line_request(stream: &mut TcpStream) -> Option<Value> {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match stream.read(&mut byte) {
            Ok(0) | Err(_) => return None,
            Ok(_) => {
                if byte[0] == b'\n' {
                    break;
                }
                buf.push(byte[0]);
            }
        }
    }
    serde_json::from_slice(&buf).ok()
}

fn write_json_line(stream: &mut TcpStream, value: &Value) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(value).unwrap_or_default();
    bytes.push(b'\n');
    stream.write_all(&bytes)?;
    stream.flush()
}

#[test]
fn fake_server_closes_before_response_returns_error() -> Result<()> {
    // A fake TCP listener that accepts one connection, reads a single
    // request, and then drops the connection without ever replying.
    let (addr, join) = spawn_fake_server(|mut stream| {
        let _ = read_one_line_request(&mut stream);
        // Deliberately drop `stream` here without writing a response.
    })?;

    let mut client = Client::connect(&addr, None).context("connect to fake server")?;
    let result = client.request("echo", &json!(["hello"]));

    join.join()
        .map_err(|_| support::error("fake server thread panicked"))?;

    match result {
        Err(OvsdbError::ConnectionClosed | OvsdbError::Transport(_)) => Ok(()),
        Err(other) => Err(support::error(format!(
            "expected a connection-closed style error, got {other:?}"
        ))),
        Ok(value) => Err(support::error(format!(
            "expected an error after the fake server closed the connection, got Ok({value:?})"
        ))),
    }
}

#[test]
#[ignore = "destructive: kills the real ovsdb-server process and is slow"]
fn server_killed_while_request_pending() -> Result<()> {
    let mut tc = start_custom()?;
    let mut second = tc.second_client()?;

    // A plain `list_dbs` completes almost instantly, so a fixed sleep before
    // killing the server races the request and is flaky. Use a `wait` op
    // with a condition that can never be true and a multi-second timeout so
    // the server genuinely holds the request open, giving a reliable window
    // to kill it mid-flight.
    let wait_op = json!({
        "op": "wait",
        "table": "ScalarTypes",
        "where": [],
        "columns": ["name"],
        "until": "==",
        "rows": [{"name": "server-killed-while-request-pending-sentinel"}],
        "timeout": 10_000
    });

    let handle = thread::spawn(move || second.transact(RFC7047_DB, vec![wait_op]));

    // Give the request time to be sent and start waiting on the server.
    thread::sleep(Duration::from_millis(500));
    support::kill_ovsdb_server(&tc.container)?;

    let result = handle
        .join()
        .map_err(|_| support::error("pending request thread panicked"))?;

    assert!(
        result.is_err(),
        "expected pending request to fail after the server was killed, got {result:?}"
    );

    Ok(())
}

#[test]
#[ignore = "destructive: kills the real ovsdb-server process and is slow"]
fn server_killed_while_monitor_active() -> Result<()> {
    let mut tc = start_custom()?;
    let monitor_id = json!(unique_name("faults-monitor"));
    let mut requests = std::collections::HashMap::new();
    requests.insert(
        "ScalarTypes".to_string(),
        json!([{
            "columns": ["name"],
            "select": {"initial": true, "insert": true, "delete": true, "modify": true}
        }]),
    );

    let _initial = tc
        .client
        .monitor(RFC7047_DB, &monitor_id, &requests)
        .context("start monitor")?;

    support::kill_ovsdb_server(&tc.container)?;

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err(support::error(
                "poll_notification_timeout did not report an error before deadline",
            ));
        }
        if tc
            .client
            .poll_notification_timeout(remaining.min(Duration::from_secs(1)))
            .is_err()
        {
            return Ok(());
        }
    }
}

#[test]
fn fake_server_returns_io_error_preserved() -> Result<()> {
    let (addr, join) = spawn_fake_server(|mut stream| {
        let Some(req) = read_one_line_request(&mut stream) else {
            return;
        };
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let _ = write_json_line(
            &mut stream,
            &json!({
                "id": id,
                "result": null,
                "error": {
                    "error": "I/O error",
                    "details": "short read from database file"
                }
            }),
        );
    })?;

    let mut client = Client::connect(&addr, None).context("connect to fake server")?;
    let result = client.request("get_schema", &json!(["Some_Db"]));

    join.join()
        .map_err(|_| support::error("fake server thread panicked"))?;

    match result {
        Err(OvsdbError::RpcError(err)) => {
            assert_eq!(err.error, "I/O error");
            assert_eq!(
                err.details.as_deref(),
                Some("short read from database file")
            );
        }
        other => {
            return Err(support::error(format!(
                "expected Error::RpcError preserving error/details, got {other:?}"
            )))
        }
    }

    Ok(())
}

#[test]
fn fake_server_returns_resources_exhausted_preserved() -> Result<()> {
    let (addr, join) = spawn_fake_server(|mut stream| {
        let Some(req) = read_one_line_request(&mut stream) else {
            return;
        };
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let _ = write_json_line(
            &mut stream,
            &json!({
                "id": id,
                "result": null,
                "error": {
                    "error": "resources exhausted",
                    "details": "too many outstanding transactions"
                }
            }),
        );
    })?;

    let mut client = Client::connect(&addr, None).context("connect to fake server")?;
    let result = client.request("transact", &json!(["Some_Db"]));

    join.join()
        .map_err(|_| support::error("fake server thread panicked"))?;

    match result {
        Err(OvsdbError::RpcError(err)) => {
            assert_eq!(err.error, "resources exhausted");
            assert_eq!(
                err.details.as_deref(),
                Some("too many outstanding transactions")
            );
        }
        other => {
            return Err(support::error(format!(
                "expected Error::RpcError preserving error/details, got {other:?}"
            )))
        }
    }

    Ok(())
}
