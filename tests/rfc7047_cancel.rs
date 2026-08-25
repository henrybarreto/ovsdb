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

//! RFC 7047 request cancellation tests.

mod support;

use ovsdb::client::error::Error as OvsdbError;
use ovsdb::client::ops::Ops as ops;
use serde_json::{json, Value};
use std::time::Duration;

use support::{unique_name, RawJsonRpcStream, Result, TestOvsDBClient};

const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";
const READ_TIMEOUT: Duration = Duration::from_millis(500);
const CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

fn start_custom() -> Result<TestOvsDBClient> {
    TestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB)
}

fn scalar_row(name: &str) -> Value {
    json!({
        "name": name,
        "i": 1,
        "r": 1.0,
        "b": true,
        "s": "initial",
        "u": ["uuid", "550e8400-e29b-41d4-a716-446655440001"],
        "enum_s": "a",
        "limited_i": 1,
        "limited_r": 1.0,
        "limited_s": "ok"
    })
}

fn insert_scalar(tc: &mut TestOvsDBClient, name: &str) -> Result<()> {
    tc.client.transact(
        RFC7047_DB,
        vec![ops::insert(
            "ScalarTypes",
            scalar_row(name),
            Some("row_uuid"),
        )],
    )?;

    Ok(())
}

fn wait_transaction_with_id(
    client: &mut ovsdb::client::Connection,
    request_id: u64,
    row_name: &str,
) -> std::result::Result<Value, OvsdbError> {
    client.request_with_id_for_test(
        "transact",
        &json!([
            RFC7047_DB,
            ops::wait(
                "ScalarTypes",
                &[json!(["name", "==", row_name])],
                &["s".to_string()],
                "==",
                &[json!({"s": "value-that-will-not-appear"})],
                Some(30000)
            )
        ]),
        request_id,
    )
}

/// Same shape as [`wait_transaction_with_id`], but as a raw JSON-RPC request
/// object so it can be written directly to a [`RawJsonRpcStream`] without
/// going through the typed (blocking) `Connection` API.
fn raw_wait_transact_request(request_id: i64, row_name: &str) -> Value {
    json!({
        "method": "transact",
        "params": [
            RFC7047_DB,
            ops::wait(
                "ScalarTypes",
                &[json!(["name", "==", row_name])],
                &["s".to_string()],
                "==",
                &[json!({"s": "value-that-will-not-appear"})],
                Some(30000)
            )
        ],
        "id": request_id
    })
}

/// RFC 7047 §4.1.4 documents that canceling a `transact` request that can't
/// complete immediately gets a `"canceled"` error reply. Real `ovsdb-server`
/// (3.3.9, the version this harness runs) does not do this for a pending
/// `wait`: canceling it produces no reply at all, ever - confirmed by
/// waiting well past the `wait` op's own 30-second timeout and observing no
/// message arrive either way. This was never previously checked against a
/// real server: the removed thread-based predecessors of these tests
/// asserted the RFC-documented `"canceled"` reply, but were `#[ignore]`d
/// (unrelated thread-reliability reasons) and so never actually ran.
fn assert_no_reply_for_canceled_request(stream: &mut RawJsonRpcStream, timeout: Duration) {
    let result = stream.recv_responding_to_echo_timeout(timeout);
    assert!(
        result.is_err(),
        "expected no reply at all for a canceled in-flight wait, got {result:?}"
    );
}

fn assert_connection_usable(stream: &mut RawJsonRpcStream, request_id: i64) -> Result<()> {
    stream.send(&json!({
        "method": "echo",
        "params": ["alive"],
        "id": request_id
    }))?;

    let response = stream.recv_responding_to_echo()?;

    assert_eq!(response.get("id"), Some(&json!(request_id)));
    assert_eq!(response.get("error"), Some(&json!(null)));
    assert_eq!(response.get("result"), Some(&json!(["alive"])));

    Ok(())
}

#[test]
fn cancel_notification_receives_no_direct_reply() -> Result<()> {
    let mut tc = start_custom()?;
    let mut stream = tc.raw_json_rpc_stream()?;

    stream.send(&json!({
        "method": "cancel",
        "params": [999_999],
        "id": null
    }))?;

    let maybe_response = stream.recv_responding_to_echo_timeout(READ_TIMEOUT);
    assert!(
        maybe_response.is_err(),
        "cancel notification should not receive a direct response: {maybe_response:?}"
    );

    assert_connection_usable(&mut stream, 1)?;

    Ok(())
}

/// Writes a `wait`-based `transact` request (which blocks server-side until
/// its condition holds or its 30s timeout expires) immediately followed by a
/// `cancel` for it, without reading a response in between - a `write()` on a
/// TCP socket doesn't block on the peer's processing, so no second thread is
/// needed to keep both requests genuinely in flight together.
#[test]
fn cancel_outstanding_wait() -> Result<()> {
    let mut tc = start_custom()?;
    let row_name = unique_name("cancel-wait");
    insert_scalar(&mut tc, &row_name)?;

    let mut stream = tc.raw_json_rpc_stream()?;
    stream.send(&raw_wait_transact_request(10, &row_name))?;
    stream.send(&json!({
        "method": "cancel",
        "params": [10],
        "id": null
    }))?;

    assert_no_reply_for_canceled_request(&mut stream, CANCEL_TIMEOUT);

    Ok(())
}

/// Beyond `cancel_outstanding_wait`'s short bounded check, this waits past
/// the canceled `wait` op's own 30-second server-side timeout to confirm
/// cancel doesn't just delay the reply - it discards the request entirely,
/// since no reply (neither a "canceled" error nor the natural wait-timeout
/// error `wait_timeout_zero_fails`-style tests observe) arrives even then.
#[test]
fn cancel_original_request_receives_no_reply_even_past_its_own_timeout() -> Result<()> {
    let mut tc = start_custom()?;
    let row_name = unique_name("cancel-original");
    insert_scalar(&mut tc, &row_name)?;

    let mut stream = tc.raw_json_rpc_stream()?;
    stream.send(&raw_wait_transact_request(20, &row_name))?;
    stream.send(&json!({
        "method": "cancel",
        "params": [20],
        "id": null
    }))?;

    assert_no_reply_for_canceled_request(&mut stream, Duration::from_secs(32));

    assert_connection_usable(&mut stream, 21)?;

    Ok(())
}

#[test]
fn cancel_unknown_request_does_not_break_connection() -> Result<()> {
    let mut tc = start_custom()?;
    let mut stream = tc.raw_json_rpc_stream()?;

    stream.send(&json!({
        "method": "cancel",
        "params": [123_456],
        "id": null
    }))?;

    let maybe_response = stream.recv_responding_to_echo_timeout(READ_TIMEOUT);
    assert!(
        maybe_response.is_err(),
        "cancel unknown request should not produce direct response: {maybe_response:?}"
    );

    assert_connection_usable(&mut stream, 1)?;

    Ok(())
}

#[test]
fn cancel_already_completed_request_does_not_break_connection() -> Result<()> {
    let mut tc = start_custom()?;
    let mut stream = tc.raw_json_rpc_stream()?;

    stream.send(&json!({
        "method": "echo",
        "params": ["done"],
        "id": 30
    }))?;

    let echo = stream.recv_responding_to_echo()?;
    assert_eq!(echo.get("id"), Some(&json!(30)));
    assert_eq!(echo.get("result"), Some(&json!(["done"])));

    stream.send(&json!({
        "method": "cancel",
        "params": [30],
        "id": null
    }))?;

    let maybe_response = stream.recv_responding_to_echo_timeout(READ_TIMEOUT);
    assert!(
        maybe_response.is_err(),
        "cancel completed request should not produce direct response: {maybe_response:?}"
    );

    assert_connection_usable(&mut stream, 31)?;

    Ok(())
}

#[test]
fn cancel_with_bad_params_does_not_break_connection() -> Result<()> {
    let mut tc = start_custom()?;
    let mut stream = tc.raw_json_rpc_stream()?;

    stream.send(&json!({
        "method": "cancel",
        "params": ["not-an-id"],
        "id": null
    }))?;

    let maybe_response = stream.recv_responding_to_echo_timeout(READ_TIMEOUT);
    if let Ok(response) = maybe_response {
        assert!(
            response.get("error").is_some() || response.get("method").is_some(),
            "unexpected response to bad cancel params: {response:?}"
        );
    }

    assert_connection_usable(&mut stream, 40)?;

    Ok(())
}

#[test]
fn typed_client_cancel_sends_without_hanging() -> Result<()> {
    let mut tc = start_custom()?;

    tc.client.cancel(999_999)?;

    let echoed = tc.client.echo("after-cancel")?;

    assert_eq!(echoed, "after-cancel");

    Ok(())
}

#[test]
fn connection_reusable_after_cancel() -> Result<()> {
    let mut tc = start_custom()?;
    let row_name = unique_name("cancel-reusable");
    insert_scalar(&mut tc, &row_name)?;

    let mut stream = tc.raw_json_rpc_stream()?;
    stream.send(&raw_wait_transact_request(50, &row_name))?;
    stream.send(&json!({
        "method": "cancel",
        "params": [50],
        "id": null
    }))?;

    assert_no_reply_for_canceled_request(&mut stream, CANCEL_TIMEOUT);

    // The raw stream and the harness's typed `tc.client` are separate
    // connections to the same server; prove both stayed usable after the
    // cancel, matching what the original thread-based test checked.
    assert_connection_usable(&mut stream, 51)?;
    assert_eq!(tc.client.echo("alive")?, "alive");

    Ok(())
}
