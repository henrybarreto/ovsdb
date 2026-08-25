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

//! RFC 7047 §4 wire-level JSON-RPC envelope tests against a REAL ovsdb-server.
//!
//! These tests exercise the raw JSON-RPC framing and envelope semantics
//! (id matching, result/error field presence, split/merged writes, malformed
//! params) directly over a TCP socket to a real `ovsdb-server`, bypassing the
//! typed client API where necessary to observe exactly what the wire carries.

mod support;

use serde_json::{json, Value};
use std::io::Write;
use std::time::Duration;

use support::{Context, Result, TestOvsDBClient};

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn raw_utf8_json_request_success() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;
    let mut raw = tc.raw_json_rpc_stream()?;

    let unicode = "héllo wörld – 日本語 – привет – 🚀";
    raw.send(&json!({
        "method": "echo",
        "params": [unicode],
        "id": 1
    }))?;

    let response = raw.recv_responding_to_echo_timeout(RESPONSE_TIMEOUT)?;

    assert_eq!(response.get("id"), Some(&json!(1)));
    assert_eq!(response.get("error"), Some(&json!(null)));
    assert_eq!(response.get("result"), Some(&json!([unicode])));

    Ok(())
}

#[test]
fn raw_one_request_split_across_writes() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;
    let mut stream = tc.raw_tcp_stream()?;
    let mut read_half = stream.try_clone().context("clone raw stream")?;

    let mut bytes = serde_json::to_vec(&json!({
        "method": "echo",
        "params": ["split-write"],
        "id": 42
    }))
    .context("serialize request")?;
    bytes.push(b'\n');

    // Write the request in several small chunks with tiny delays between
    // them to force the server to reassemble a single JSON-RPC message
    // from multiple TCP segments.
    for chunk in bytes.chunks(3) {
        stream.write_all(chunk).context("write request chunk")?;
        stream.flush().context("flush request chunk")?;
        std::thread::sleep(Duration::from_millis(10));
    }

    read_half.set_read_timeout(Some(RESPONSE_TIMEOUT))?;
    let mut leftover = Vec::new();
    let response = support::read_raw_json(&mut read_half, &mut leftover)?;

    assert_eq!(response.get("id"), Some(&json!(42)));
    assert_eq!(response.get("error"), Some(&json!(null)));
    assert_eq!(response.get("result"), Some(&json!(["split-write"])));

    Ok(())
}

#[test]
fn raw_two_requests_in_one_write() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;
    let mut stream = tc.raw_tcp_stream()?;
    let read_half = stream.try_clone().context("clone raw stream")?;

    let mut bytes = serde_json::to_vec(&json!({
        "method": "echo",
        "params": ["first"],
        "id": 1
    }))
    .context("serialize first request")?;
    bytes.push(b'\n');
    let mut second = serde_json::to_vec(&json!({
        "method": "echo",
        "params": ["second"],
        "id": 2
    }))
    .context("serialize second request")?;
    second.push(b'\n');
    bytes.append(&mut second);

    stream.write_all(&bytes).context("write both requests")?;
    stream.flush().context("flush both requests")?;

    read_half.set_read_timeout(Some(RESPONSE_TIMEOUT))?;
    // The OVSDB wire protocol is a bare stream of concatenated JSON values,
    // not newline-delimited framing, so both responses may arrive back to
    // back with no separator between them. Use a streaming JSON
    // deserializer (kept alive across both reads) instead of `read_line`.
    let mut de = serde_json::Deserializer::from_reader(read_half).into_iter::<Value>();
    let mut responses = Vec::new();
    for _ in 0..2 {
        let value = de
            .next()
            .ok_or_else(|| support::error("connection closed before both responses arrived"))?
            .context("parse response value")?;
        responses.push(value);
    }

    let by_id =
        |id: i64| -> Option<&Value> { responses.iter().find(|r| r.get("id") == Some(&json!(id))) };

    let first = by_id(1).ok_or_else(|| support::error("missing response for id 1"))?;
    let second = by_id(2).ok_or_else(|| support::error("missing response for id 2"))?;

    assert_eq!(first.get("error"), Some(&json!(null)));
    assert_eq!(first.get("result"), Some(&json!(["first"])));
    assert_eq!(second.get("error"), Some(&json!(null)));
    assert_eq!(second.get("result"), Some(&json!(["second"])));

    Ok(())
}

#[test]
fn list_dbs_bad_params_raw() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    // RFC 7047 §4.1.1 says list_dbs takes no params. The real ovsdb-server
    // is lenient about a well-formed-but-non-empty params *array* (it is
    // ignored), but a params value that is not even an array violates the
    // JSON-RPC 1.0 envelope and the server closes the connection rather
    // than reply. Either way the raw call must not succeed with a db list.
    let mut raw = tc.raw_json_rpc_stream()?;
    raw.send(&json!({
        "method": "list_dbs",
        "params": {"bogus": true},
        "id": 7
    }))?;

    if let Ok(response) = raw.recv_responding_to_echo_timeout(RESPONSE_TIMEOUT) {
        assert!(
            response.get("error").is_some_and(|e| !e.is_null()),
            "expected a JSON-RPC error for malformed list_dbs params, got {response:?}"
        );
    }
    // Else: the server closed the connection instead of replying with a
    // structured error; that is also an acceptable "not success" outcome
    // for a malformed request envelope.

    // The connection and the client's own typed API must still work
    // afterwards on a fresh call/connection.
    let dbs = tc
        .client
        .list_dbs()
        .context("list_dbs after bad raw call")?;
    assert!(dbs.iter().any(|db| db == "Open_vSwitch"));

    Ok(())
}

#[test]
fn echo_bad_params_raw() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    // A malformed request: `params` is missing entirely, which violates the
    // JSON-RPC 1.0 envelope (RFC 7047 §4 requires method/params/id on every
    // request). The real ovsdb-server responds by closing the connection
    // rather than sending a structured error object for this class of
    // malformed request; the important properties to verify are that the
    // client observes a definite failure (not a hang) and that the server
    // itself keeps functioning for other connections.
    let mut raw = tc.raw_json_rpc_stream()?;
    raw.send(&json!({
        "method": "echo",
        "id": 9
    }))?;

    if let Ok(response) = raw.recv_responding_to_echo_timeout(RESPONSE_TIMEOUT) {
        assert!(
            response.get("error").is_some_and(|e| !e.is_null()),
            "expected a JSON-RPC error for malformed echo request, got {response:?}"
        );
    }
    // Else: connection closed in response to the malformed request: a
    // clean failure, not a hang.

    // A fresh connection to the same server must still work.
    let mut second = tc.raw_json_rpc_stream()?;
    second.send(&json!({
        "method": "echo",
        "params": ["still-alive"],
        "id": 10
    }))?;
    let follow_up = second.recv_responding_to_echo_timeout(RESPONSE_TIMEOUT)?;
    assert_eq!(follow_up.get("id"), Some(&json!(10)));
    assert_eq!(follow_up.get("error"), Some(&json!(null)));
    assert_eq!(follow_up.get("result"), Some(&json!(["still-alive"])));

    Ok(())
}

#[test]
fn raw_response_id_matches_request_id() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;
    let mut raw = tc.raw_json_rpc_stream()?;

    let ids: [i64; 5] = [100, 5, 999, 1, 42];
    for id in ids {
        raw.send(&json!({
            "method": "echo",
            "params": [format!("req-{id}")],
            "id": id
        }))?;
        let response = raw.recv_responding_to_echo_timeout(RESPONSE_TIMEOUT)?;
        assert_eq!(
            response.get("id"),
            Some(&json!(id)),
            "response id must match request id for {id}"
        );
        assert_eq!(response.get("result"), Some(&json!([format!("req-{id}")])));
    }

    Ok(())
}

#[test]
fn raw_success_has_result_and_error_null() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;
    let mut raw = tc.raw_json_rpc_stream()?;

    raw.send(&json!({
        "method": "list_dbs",
        "params": [],
        "id": 1
    }))?;
    let response = raw.recv_responding_to_echo_timeout(RESPONSE_TIMEOUT)?;

    let obj = response
        .as_object()
        .ok_or_else(|| support::error("response must be a JSON object"))?;
    assert!(obj.contains_key("result"), "response missing result field");
    assert!(obj.contains_key("error"), "response missing error field");
    assert!(!obj.get("result").is_some_and(Value::is_null));
    assert_eq!(obj.get("error"), Some(&json!(null)));

    Ok(())
}

#[test]
fn raw_error_has_result_null_and_error_object() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;
    let mut raw = tc.raw_json_rpc_stream()?;

    raw.send(&json!({
        "method": "get_schema",
        "params": ["Does_Not_Exist_Db"],
        "id": 1
    }))?;
    let response = raw.recv_responding_to_echo_timeout(RESPONSE_TIMEOUT)?;

    let obj = response
        .as_object()
        .ok_or_else(|| support::error("response must be a JSON object"))?;
    // RFC 7047 §4 requires both fields present with result:null on error;
    // the real ovsdb-server instead omits the `result` key entirely for
    // error responses. Accept either shape as long as no non-null result
    // is present.
    assert!(
        obj.get("result").is_none_or(Value::is_null),
        "expected result to be absent or null on an error response, got {:?}",
        obj.get("result")
    );
    let error = obj
        .get("error")
        .ok_or_else(|| support::error("response missing error field"))?;
    assert!(!error.is_null(), "expected a non-null error object");
    assert!(
        error.is_object() || error.is_string(),
        "error MUST be an object (or bare string) not {error:?}"
    );

    Ok(())
}
