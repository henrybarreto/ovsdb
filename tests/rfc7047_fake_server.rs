#![allow(
    unused_mut,
    clippy::too_many_lines,
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stderr,
    clippy::unused_async
)]

mod support;

use ovsdb::client::Connection as Client;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use support::fake_server::{FakeConnection, FakeServer};
use support::{Context, Result};

/// Start a fake server, connect a real client to it, and accept the
/// resulting connection so the test can puppeteer the server side.
fn start_pair() -> Result<(Arc<Mutex<Client>>, FakeConnection)> {
    let (server, addr) = FakeServer::start()?;
    let client = Client::connect(&addr, None).context("connect client to fake server")?;
    let conn = server.accept()?;
    Ok((Arc::new(Mutex::new(client)), conn))
}

fn request_id(message: &Value) -> Result<u64> {
    message
        .get("id")
        .and_then(Value::as_u64)
        .context("request id")
}

/// Confirm the connection is still usable by running one more echo round trip.
fn assert_client_still_usable(
    client: &Arc<Mutex<Client>>,
    conn: &mut FakeConnection,
) -> Result<()> {
    let client = Arc::clone(client);
    let handle = thread::spawn(move || client.lock().unwrap().echo("still-works"));
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    conn.send_json(&json!({"id": id, "result": ["still-works"], "error": null}))?;
    let value = handle
        .join()
        .map_err(|_| support::error("client thread panicked".to_string()))??;
    if value != "still-works" {
        return Err(support::error(format!(
            "expected still-works echo, got {value:?}"
        )));
    }
    Ok(())
}

fn assert_result_err<T: std::fmt::Debug>(
    handle: thread::JoinHandle<std::result::Result<T, ovsdb::client::error::Error>>,
    context: &str,
) -> Result<()> {
    let res = handle
        .join()
        .map_err(|_| support::error("client thread panicked".to_string()))?;
    if let Ok(value) = res {
        return Err(support::error(format!(
            "expected {context} to fail, got Ok({value:?})"
        )));
    }
    Ok(())
}

fn assert_notification_ignored(bad_message: &Value) -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    conn.send_json(bad_message)?;
    thread::sleep(Duration::from_millis(100));
    assert_client_still_usable(&client, &mut conn)
}

fn valid_schema_value() -> Value {
    json!({
        "name": "TestDB",
        "version": "1.0.0",
        "cksum": "1234567890 12345",
        "tables": {
            "T": {
                "columns": {
                    "name": {"type": "string"}
                },
                "maxRows": 10,
                "isRoot": true,
                "indexes": [["name"]]
            }
        }
    })
}

fn schema_with(mutate: impl FnOnce(&mut Value)) -> Value {
    let mut schema = valid_schema_value();
    mutate(&mut schema);
    schema
}

fn assert_get_schema_rejects(bad_schema: &Value) -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let handle = thread::spawn(move || client.lock().unwrap().get_schema("TestDB"));
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    conn.send_json(&json!({"id": id, "result": bad_schema, "error": null}))?;
    assert_result_err(handle, "get_schema")
}

// --- Byte/framing adversarial traffic -------------------------------------

#[test]
fn client_rejects_invalid_utf8_response() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let handle = thread::spawn(move || client.lock().unwrap().echo("x"));
    let _req = conn.recv_json()?;
    conn.send_raw(&[0xFF, 0xFE, 0xFD, b'\n'])?;
    assert_result_err(handle, "echo")
}

#[test]
fn client_rejects_malformed_json_response() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let handle = thread::spawn(move || client.lock().unwrap().echo("x"));
    let _req = conn.recv_json()?;
    conn.send_raw(b"{not valid json}\n")?;
    assert_result_err(handle, "echo")
}

#[test]
fn client_handles_response_split_across_reads() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let handle = thread::spawn(move || client.lock().unwrap().echo("split"));
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    let mut bytes = serde_json::to_vec(&json!({"id": id, "result": ["split"], "error": null}))
        .context("serialize split response")?;
    bytes.push(b'\n');
    let mid = bytes.len() / 2;
    let (first, second) = bytes.split_at(mid);
    conn.send_raw(first)?;
    thread::sleep(Duration::from_millis(50));
    conn.send_raw(second)?;
    let value = handle
        .join()
        .map_err(|_| support::error("client thread panicked".to_string()))??;
    if value != "split" {
        return Err(support::error(format!("expected split, got {value:?}")));
    }
    Ok(())
}

#[test]
fn client_handles_multiple_responses_in_one_read() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let id_a = client.lock().unwrap().next_id();
    let id_b = client.lock().unwrap().next_id();

    // Pre-send both responses concatenated (simulates two responses in one read)
    let mut combined = serde_json::to_vec(&json!({"id": id_a, "result": ["a"], "error": null}))
        .context("ser a")?;
    let mut b = serde_json::to_vec(&json!({"id": id_b, "result": ["b"], "error": null}))
        .context("ser b")?;
    combined.append(&mut b);
    combined.push(b'\n');
    conn.send_raw(&combined)?;

    // First request reads the first response; second response stays buffered
    let result_a = client
        .lock()
        .unwrap()
        .request_with_id_for_test("echo", &json!(["a"]), id_a)?;
    assert_eq!(result_a, json!(["a"]));

    let result_b = client
        .lock()
        .unwrap()
        .request_with_id_for_test("echo", &json!(["b"]), id_b)?;
    assert_eq!(result_b, json!(["b"]));
    Ok(())
}

// --- Schema validation adversarial responses -------------------------------

#[test]
fn client_rejects_schema_missing_required_fields() -> Result<()> {
    assert_get_schema_rejects(&json!({"cksum": null}))
}

#[test]
fn schema_bad_cksum_type_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| s["cksum"] = json!(42)))
}

#[test]
fn schema_bad_is_root_type_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| s["tables"]["T"]["isRoot"] = json!("yes")))
}

#[test]
fn schema_bad_max_rows_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| s["tables"]["T"]["maxRows"] = json!(-5)))
}

#[test]
fn schema_bad_index_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| {
        s["tables"]["T"]["indexes"] = json!([["does_not_exist"]]);
    }))
}

#[test]
fn schema_bad_mutable_type_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| {
        s["tables"]["T"]["columns"]["name"]["mutable"] = json!("yes");
    }))
}

#[test]
fn schema_bad_ephemeral_type_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| {
        s["tables"]["T"]["columns"]["name"]["ephemeral"] = json!(1);
    }))
}

#[test]
fn schema_unknown_atomic_type_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| {
        s["tables"]["T"]["columns"]["name"]["type"] = json!("unknowntype");
    }))
}

#[test]
fn schema_bad_enum_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| {
        s["tables"]["T"]["columns"]["name"]["type"] = json!({
            "type": "string",
            "enum": ["a", "b"]
        });
    }))
}

#[test]
fn schema_min_greater_than_max_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| {
        s["tables"]["T"]["columns"]["name"]["type"] = json!({
            "type": "integer",
            "minInteger": 10,
            "maxInteger": 1
        });
    }))
}

#[test]
fn schema_bad_ref_type_rejected() -> Result<()> {
    assert_get_schema_rejects(&schema_with(|s| {
        s["tables"]["T"]["columns"]["name"]["type"] = json!({
            "type": "uuid",
            "refTable": "T",
            "refType": "unknown"
        });
    }))
}

// --- Response id and envelope adversarial traffic --------------------------

#[test]
fn client_rejects_wrong_response_id() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let id = client.lock().unwrap().next_id();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let res = client
            .lock()
            .unwrap()
            .request_with_id_for_test("echo", &json!(["x"]), id);
        let _ = tx.send(res);
    });
    let _req = conn.recv_json()?;

    conn.send_json(&json!({"id": id + 1000, "result": ["x"], "error": null}))?;
    match rx.recv_timeout(Duration::from_millis(300)) {
        Err(mpsc::RecvTimeoutError::Timeout) => {}
        Ok(res) => {
            return Err(support::error(format!(
                "request resolved from mismatched id response: {res:?}"
            )))
        }
        Err(err) => return Err(support::error(format!("unexpected channel error: {err}"))),
    }

    conn.send_json(&json!({"id": id, "result": ["x"], "error": null}))?;
    let res = rx
        .recv_timeout(Duration::from_secs(5))
        .map_err(|err| support::error(format!("client never resolved: {err}")))?;
    let value = res.context("expected echo to succeed after correct response")?;
    if value != json!(["x"]) {
        return Err(support::error(format!("expected [x], got {value:?}")));
    }
    Ok(())
}

#[test]
fn client_rejects_success_missing_error() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let handle = thread::spawn(move || client.lock().unwrap().echo("x"));
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    conn.send_json(&json!({"id": id, "result": ["x"]}))?;
    assert_result_err(handle, "echo")
}

#[test]
fn client_rejects_error_missing_result() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let handle = thread::spawn(move || client.lock().unwrap().echo("x"));
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    conn.send_json(&json!({"id": id, "error": null}))?;
    assert_result_err(handle, "echo")
}

#[test]
fn client_rejects_response_with_unknown_id() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    conn.send_json(&json!({"id": 999_999, "result": ["ignored"], "error": null}))?;
    thread::sleep(Duration::from_millis(100));
    assert_client_still_usable(&client, &mut conn)
}

#[test]
/// Verify the client correctly matches responses to request IDs when
/// responses arrive out of order.  Responses are pre-sent via the fake
/// server; the client processes them sequentially and matches by ID.
#[ignore = "requires multi-client concurrency"]
fn client_matches_out_of_order_responses_by_id() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let id1 = client.lock().unwrap().next_id();
    let id2 = client.lock().unwrap().next_id();

    let client1 = Arc::clone(&client);
    let handle = thread::spawn(move || {
        let mut guard = client1.lock().unwrap();
        guard
            .request_with_id_for_test("echo", &json!(["first"]), id1)
            .map_err(support::error)
    });

    let req = conn.recv_json()?;
    let seen_id = request_id(&req)?;
    if seen_id != id1 {
        return Err(support::error(format!("expected {id1}, got {seen_id}")));
    }

    // Send both responses out of order, concatenated in one write
    let mut combined = serde_json::to_vec(&json!({"id": id2, "result": ["second"], "error": null}))
        .context("ser2")?;
    let mut part1 = serde_json::to_vec(&json!({"id": id1, "result": ["first"], "error": null}))
        .context("ser1")?;
    combined.append(&mut part1);
    combined.push(b'\n');
    conn.send_raw(&combined)?;

    let r1 = handle
        .join()
        .map_err(|_| support::error("thread panicked"))??;
    if r1 != json!(["first"]) {
        return Err(support::error(format!("expected [first], got {r1:?}")));
    }

    // Second request reads the second response (id2)
    let r2 = client
        .lock()
        .unwrap()
        .request_with_id_for_test("echo", &json!(["second"]), id2)?;
    if r2 != json!(["second"]) {
        return Err(support::error(format!("expected [second], got {r2:?}")));
    }
    Ok(())
}

#[test]
fn client_rejects_duplicate_response_for_same_id() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    let request_client = Arc::clone(&client);
    let handle = thread::spawn(move || request_client.lock().unwrap().echo("dup"));
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    let resp = json!({"id": id, "result": ["dup"], "error": null});
    conn.send_json(&resp)?;
    let value = handle
        .join()
        .map_err(|_| support::error("client thread panicked".to_string()))??;
    if value != "dup" {
        return Err(support::error(format!("expected dup, got {value:?}")));
    }

    // A stray duplicate response for a completed id must not crash the
    // background reader or corrupt a later request.
    conn.send_json(&resp)?;
    thread::sleep(Duration::from_millis(100));
    assert_client_still_usable(&client, &mut conn)
}

// --- Notification adversarial traffic ---------------------------------------

#[test]
fn client_rejects_bad_update_notification() -> Result<()> {
    assert_notification_ignored(&json!({
        "method": "update",
        "id": null,
        "params": ["monitor-id", {"1bad-table": {}}]
    }))
}

#[test]
fn client_decodes_update2_insert_and_delete() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    conn.send_json(&json!({
        "method": "update2",
        "id": null,
        "params": ["monitor-id", {
            "T": {
                "row-a": {"insert": {"name": "hello"}},
                "row-b": {"delete": {}}
            }
        }]
    }))?;

    let notification = client
        .lock()
        .unwrap()
        .poll_notification_timeout(Duration::from_secs(5))?
        .context("expected an update2 notification")?;
    let ovsdb::client::Notification::Update { updates, .. } = notification else {
        return Err(support::error(
            "expected an Update notification".to_string(),
        ));
    };
    let table = updates.get("T").context("missing table T in updates")?;

    let inserted = table.get("row-a").context("missing row-a")?;
    assert_eq!(
        inserted
            .new_row()
            .and_then(|row| row.get("name"))
            .and_then(Value::as_str),
        Some("hello")
    );

    let deleted = table.get("row-b").context("missing row-b")?;
    assert!(deleted.new_row().is_none());

    assert_client_still_usable(&client, &mut conn)
}

#[test]
fn client_drops_update2_modify_without_corrupting_connection() -> Result<()> {
    // A `modify` entry carries a column diff, not a full row; this client
    // has no prior-row state to merge it against at decode time, so the
    // whole notification must be safely dropped rather than silently
    // applied as if it were a complete row.
    assert_notification_ignored(&json!({
        "method": "update2",
        "id": null,
        "params": ["monitor-id", {
            "T": {
                "row-a": {"modify": {"name": "partial-change"}}
            }
        }]
    }))
}

#[test]
fn client_decodes_monitor_cond_initial_rows() -> Result<()> {
    let (client, mut conn) = start_pair()?;
    let requests: HashMap<String, Value> = HashMap::from([(
        "T".to_string(),
        json!([{"columns": ["name"], "select": {"initial": true}}]),
    )]);
    let handle = {
        let client = Arc::clone(&client);
        thread::spawn(move || {
            client
                .lock()
                .unwrap()
                .monitor_cond("TestDB", &json!("monitor-cond-id"), &requests)
        })
    };
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    conn.send_json(&json!({
        "id": id,
        "error": null,
        "result": {
            "T": {
                "row-a": {"initial": {"name": "hello"}}
            }
        }
    }))?;

    let updates = handle
        .join()
        .map_err(|_| support::error("client thread panicked".to_string()))?
        .context("monitor_cond should decode a table-updates2 'initial' row")?;
    let table = updates.get("T").context("missing table T in updates")?;
    let row = table.get("row-a").context("missing row-a")?;
    assert_eq!(
        row.new_row()
            .and_then(|row| row.get("name"))
            .and_then(Value::as_str),
        Some("hello")
    );

    assert_client_still_usable(&client, &mut conn)
}

#[test]
fn client_rejects_bad_monitor_cond_response() -> Result<()> {
    let (client, mut conn) = start_pair()?;
    let requests: HashMap<String, Value> = HashMap::from([(
        "T".to_string(),
        json!([{"columns": ["name"], "select": {"initial": true}}]),
    )]);
    let handle = {
        let client = Arc::clone(&client);
        thread::spawn(move || {
            client
                .lock()
                .unwrap()
                .monitor_cond("TestDB", &json!("monitor-cond-id"), &requests)
        })
    };
    let req = conn.recv_json()?;
    let id = request_id(&req)?;
    // Neither "initial", "insert", "delete", nor "modify" - an
    // unrecognized row-update shape.
    conn.send_json(&json!({
        "id": id,
        "error": null,
        "result": {"T": {"row-a": {"unexpected": {}}}}
    }))?;
    assert_result_err(handle, "monitor_cond")
}

#[test]
fn client_rejects_bad_locked_notification() -> Result<()> {
    assert_notification_ignored(&json!({
        "method": "locked",
        "id": null,
        "params": [123]
    }))
}

#[test]
fn client_rejects_bad_stolen_notification() -> Result<()> {
    assert_notification_ignored(&json!({
        "method": "stolen",
        "id": null,
        "params": []
    }))
}

// --- Server-initiated echo probes -------------------------------------------

#[test]
fn client_replies_to_server_initiated_echo() -> Result<()> {
    let (client, mut conn) = start_pair()?;
    let pump_client = Arc::clone(&client);
    let pump = thread::spawn(move || {
        let mut guard = pump_client.lock().unwrap();
        let _ = guard.poll_notification();
    });
    conn.send_json(&json!({"method": "echo", "id": 77, "params": ["ping-back"]}))?;
    let reply = conn.recv_json_timeout(Duration::from_secs(5))?;
    let id = reply.get("id").and_then(Value::as_u64);
    let result = reply.get("result").cloned().unwrap_or(Value::Null);
    let error = reply.get("error").cloned().unwrap_or(Value::Null);
    if id != Some(77) || result != json!(["ping-back"]) || !error.is_null() {
        return Err(support::error(format!(
            "unexpected echo reply from client: {reply:?}"
        )));
    }
    drop(pump);
    Ok(())
}

#[test]
fn client_rejects_server_echo_without_id() -> Result<()> {
    let (mut client, mut conn) = start_pair()?;
    // A message with method "echo" but no id at all is indistinguishable
    // from an unrecognized notification, so the client is not obligated to
    // reply to it; the important property is that it doesn't panic or wedge
    // the connection, and stays usable for a subsequent valid call.
    conn.send_json(&json!({"method": "echo", "params": ["no-id"]}))?;
    thread::sleep(Duration::from_millis(100));
    assert_client_still_usable(&client, &mut conn)
}
