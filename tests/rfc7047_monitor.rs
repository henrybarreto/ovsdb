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

//! RFC 7047 monitor operation integration tests.

mod support;

use ovsdb::client::error::Error;
use ovsdb::client::ops::Ops as ops;
use ovsdb::client::{Notification, RowUpdate, TableUpdates};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::Duration;

use support::{exec_text, unique_name, Context, RawJsonRpcStream, Result, TestOvsDBClient};

const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";
const NOTIFICATION_TIMEOUT: Duration = Duration::from_secs(5);

fn start_custom() -> Result<TestOvsDBClient> {
    TestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB)
}

fn scalar_row(name: &str) -> Value {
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

#[allow(clippy::struct_excessive_bools)]
struct MonitorSelect {
    initial: bool,
    insert: bool,
    delete: bool,
    modify: bool,
}

fn monitor_request(columns: Option<Vec<&str>>, select: &MonitorSelect) -> HashMap<String, Value> {
    let mut request = serde_json::Map::new();

    if let Some(columns) = columns {
        request.insert(
            "columns".to_string(),
            json!(columns.into_iter().map(str::to_string).collect::<Vec<_>>()),
        );
    }

    request.insert(
        "select".to_string(),
        json!({
            "initial": select.initial,
            "insert": select.insert,
            "delete": select.delete,
            "modify": select.modify
        }),
    );

    let mut map = HashMap::new();
    map.insert("ScalarTypes".to_string(), json!([Value::Object(request)]));
    map
}

fn monitor_all_events(columns: Vec<&str>) -> HashMap<String, Value> {
    monitor_request(
        Some(columns),
        &MonitorSelect {
            initial: true,
            insert: true,
            delete: true,
            modify: true,
        },
    )
}

fn monitor_cond_request(columns: Option<Vec<&str>>, where_clause: Value) -> HashMap<String, Value> {
    let mut request = serde_json::Map::new();
    if let Some(columns) = columns {
        request.insert(
            "columns".to_string(),
            json!(columns.into_iter().map(str::to_string).collect::<Vec<_>>()),
        );
    }
    request.insert("where".to_string(), where_clause);
    request.insert(
        "select".to_string(),
        json!({
            "initial": true,
            "insert": true,
            "delete": true,
            "modify": true
        }),
    );

    let mut map = HashMap::new();
    map.insert("ScalarTypes".to_string(), json!([Value::Object(request)]));
    map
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

fn update_scalar_s(tc: &mut TestOvsDBClient, name: &str, new_value: &str) -> Result<()> {
    tc.client.transact(
        RFC7047_DB,
        vec![ops::update(
            "ScalarTypes",
            &[json!(["name", "==", name])],
            json!({"s": new_value}),
        )],
    )?;

    Ok(())
}

fn delete_scalar(tc: &mut TestOvsDBClient, name: &str) -> Result<()> {
    tc.client.transact(
        RFC7047_DB,
        vec![ops::delete("ScalarTypes", &[json!(["name", "==", name])])],
    )?;

    Ok(())
}

fn poll_update(tc: &mut TestOvsDBClient) -> Result<Notification> {
    let notif = tc
        .client
        .poll_notification_timeout(NOTIFICATION_TIMEOUT)?
        .ok_or_else(|| err!("timeout waiting for monitor update"))?;

    assert_eq!(notif.method(), "update");

    Ok(notif)
}

fn assert_no_notification(tc: &mut TestOvsDBClient) -> Result<()> {
    let result = tc
        .client
        .poll_notification_timeout(Duration::from_millis(500))?;

    assert!(
        result.is_none(),
        "unexpected monitor notification arrived: {result:?}"
    );

    Ok(())
}

const fn updates(notif: &Notification) -> Option<&TableUpdates> {
    notif.updates()
}

fn table_updates<'a>(
    updates: &'a TableUpdates,
    table: &str,
) -> Option<&'a HashMap<String, RowUpdate>> {
    updates.get(table)
}

fn any_new_row<'a>(
    updates: &'a TableUpdates,
    table: &str,
) -> Option<&'a serde_json::Map<String, Value>> {
    table_updates(updates, table)?
        .values()
        .find_map(RowUpdate::new_row)
}

fn row_has_only_columns(row: &serde_json::Map<String, Value>, columns: &[&str]) -> bool {
    row.len() == columns.len() && columns.iter().all(|column| row.contains_key(*column))
}

fn contains_insert_update(notif: &Notification, table: &str) -> bool {
    updates(notif)
        .and_then(|u| u.get(table))
        .is_some_and(|table_updates| {
            table_updates
                .values()
                .any(|row_update| row_update.old().is_none() && row_update.new_row().is_some())
        })
}

fn contains_modify_update(notif: &Notification, table: &str) -> bool {
    updates(notif)
        .and_then(|u| u.get(table))
        .is_some_and(|table_updates| {
            table_updates
                .values()
                .any(|row_update| row_update.old().is_some() && row_update.new_row().is_some())
        })
}

fn contains_delete_update(notif: &Notification, table: &str) -> bool {
    updates(notif)
        .and_then(|u| u.get(table))
        .is_some_and(|table_updates| {
            table_updates
                .values()
                .any(|row_update| row_update.old().is_some() && row_update.new_row().is_none())
        })
}

#[test]
fn monitor_initial_snapshot() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-initial");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor"));
    let requests = monitor_all_events(vec!["name", "s"]);

    let initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    let row = any_new_row(&initial, "ScalarTypes")
        .context("expected initial monitor snapshot for ScalarTypes")?;
    assert_eq!(row.get("name").and_then(Value::as_str), Some(name.as_str()));
    assert_eq!(row.get("s").and_then(Value::as_str), Some("initial"));

    Ok(())
}

#[test]
fn monitor_unknown_table_fails() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor"));
    let mut requests = HashMap::new();
    requests.insert(
        "DoesNotExist".to_string(),
        json!([{
            "columns": ["name"],
            "select": {"initial": true, "insert": true, "delete": true, "modify": true}
        }]),
    );

    let result = tc.client.monitor(RFC7047_DB, &monitor_id, &requests);
    assert!(
        result.is_err(),
        "expected monitor on an unknown table to fail, got {result:?}"
    );

    Ok(())
}

#[test]
fn monitor_unknown_column_fails() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor"));
    let requests = monitor_all_events(vec!["does_not_exist"]);

    let result = tc.client.monitor(RFC7047_DB, &monitor_id, &requests);
    assert!(
        result.is_err(),
        "expected monitor on an unknown column to fail, got {result:?}"
    );

    Ok(())
}

#[test]
fn monitor_initial_false_returns_empty_result() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-no-initial");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor"));
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: false,
            insert: true,
            delete: true,
            modify: true,
        },
    );

    let initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    assert!(
        table_updates(&initial, "ScalarTypes").is_none_or(std::collections::HashMap::is_empty),
        "initial:false should not include existing row {name}, got {initial:?}"
    );

    Ok(())
}

#[test]
fn monitor_selected_columns() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-columns");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor"));
    let requests = monitor_all_events(vec!["name"]);

    let initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    let row = any_new_row(&initial, "ScalarTypes")
        .context("expected initial monitor snapshot for ScalarTypes")?;
    assert_eq!(row.get("name").and_then(Value::as_str), Some(name.as_str()));
    assert!(
        row_has_only_columns(row, &["name"]),
        "monitor selected only name, got row {row:?}"
    );

    Ok(())
}

#[test]
fn monitor_default_select_flags() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor-default"));
    let mut table_request = serde_json::Map::new();
    table_request.insert("columns".to_string(), json!(["name", "s"]));

    let mut requests = HashMap::new();
    requests.insert(
        "ScalarTypes".to_string(),
        json!([Value::Object(table_request)]),
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    let name = unique_name("monitor-default-row");

    insert_scalar(&mut tc, &name)?;

    let notif = poll_update(&mut tc)?;

    assert!(
        contains_insert_update(&notif, "ScalarTypes"),
        "default select should include insert updates, got {notif:?}"
    );

    Ok(())
}

#[test]
fn monitor_insert_update_has_new_only() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor-insert"));
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: false,
            insert: true,
            delete: true,
            modify: true,
        },
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    let name = unique_name("monitor-insert-row");
    insert_scalar(&mut tc, &name)?;

    let notif = poll_update(&mut tc)?;

    assert!(
        contains_insert_update(&notif, "ScalarTypes"),
        "insert update should have new only, got {notif:?}"
    );

    Ok(())
}

#[test]
fn monitor_modify_update_has_old_and_new() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-modify");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor-modify"));
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: false,
            insert: true,
            delete: true,
            modify: true,
        },
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    update_scalar_s(&mut tc, &name, "modified")?;

    let notif = poll_update(&mut tc)?;

    assert!(
        contains_modify_update(&notif, "ScalarTypes"),
        "modify update should have old and new, got {notif:?}"
    );

    Ok(())
}

#[test]
fn monitor_delete_update_has_old_only() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-delete");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor-delete"));
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: false,
            insert: true,
            delete: true,
            modify: true,
        },
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    delete_scalar(&mut tc, &name)?;

    let notif = poll_update(&mut tc)?;

    assert!(
        contains_delete_update(&notif, "ScalarTypes"),
        "delete update should have old only, got {notif:?}"
    );

    Ok(())
}

#[test]
fn monitor_insert_false_suppresses_insert() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor-no-insert"));
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: false,
            insert: false,
            delete: true,
            modify: true,
        },
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    let name = unique_name("monitor-no-insert-row");
    insert_scalar(&mut tc, &name)?;

    assert_no_notification(&mut tc)?;

    Ok(())
}

#[test]
fn monitor_modify_false_suppresses_modify() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-no-modify");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor-no-modify"));
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: false,
            insert: true,
            delete: true,
            modify: false,
        },
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    update_scalar_s(&mut tc, &name, "modified")?;

    assert_no_notification(&mut tc)?;

    Ok(())
}

#[test]
fn monitor_delete_false_suppresses_delete() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-no-delete");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor-no-delete"));
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: false,
            insert: true,
            delete: false,
            modify: true,
        },
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    delete_scalar(&mut tc, &name)?;

    assert_no_notification(&mut tc)?;

    Ok(())
}

#[test]
fn monitor_unmonitored_column_change_sends_no_useful_update() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-unmonitored");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor-unmonitored"));
    let requests = monitor_request(
        Some(vec!["name"]),
        &MonitorSelect {
            initial: false,
            insert: true,
            delete: true,
            modify: true,
        },
    );

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    update_scalar_s(&mut tc, &name, "changed-but-unmonitored")?;

    assert_no_notification(&mut tc)?;

    Ok(())
}

#[test]
fn monitor_multiple_requests_same_table_non_overlapping_columns_success() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-multi");

    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor-multi"));

    let mut requests = HashMap::new();
    requests.insert(
        "ScalarTypes".to_string(),
        json!([
            {
                "columns": ["name"],
                "select": {"initial": true, "insert": true, "delete": true, "modify": true}
            },
            {
                "columns": ["s"],
                "select": {"initial": true, "insert": true, "delete": true, "modify": true}
            }
        ]),
    );

    let initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;
    let row = any_new_row(&initial, "ScalarTypes")
        .context("expected initial monitor snapshot for ScalarTypes")?;
    assert_eq!(row.get("name").and_then(Value::as_str), Some(name.as_str()));
    assert_eq!(row.get("s").and_then(Value::as_str), Some("initial"));

    Ok(())
}

#[test]
fn monitor_duplicate_columns_fails() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor-dup-columns"));

    let mut requests = HashMap::new();
    requests.insert(
        "ScalarTypes".to_string(),
        json!([
            {
                "columns": ["name", "name"],
                "select": {"initial": true, "insert": true, "delete": true, "modify": true}
            }
        ]),
    );

    let result = tc.client.monitor(RFC7047_DB, &monitor_id, &requests);

    match result {
        Ok(value) => bail!("expected duplicate columns to fail, got {value:?}"),
        Err(Error::RpcError(_) | Error::Validation(_)) => Ok(()),
        Err(other) => bail!("unexpected error: {other:?}"),
    }
}

#[test]
fn monitor_overlapping_requests_same_table_fail() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor-overlap"));

    let mut requests = HashMap::new();
    requests.insert(
        "ScalarTypes".to_string(),
        json!([
            {
                "columns": ["name", "s"],
                "select": {"initial": true, "insert": true, "delete": true, "modify": true}
            },
            {
                "columns": ["s", "i"],
                "select": {"initial": true, "insert": true, "delete": true, "modify": true}
            }
        ]),
    );

    let result = tc.client.monitor(RFC7047_DB, &monitor_id, &requests);

    match result {
        Ok(value) => bail!("expected overlapping monitor columns to fail, got {value:?}"),
        Err(Error::RpcError(_) | Error::Validation(_)) => Ok(()),
        Err(other) => bail!("unexpected error: {other:?}"),
    }
}

#[test]
fn monitor_cancel_success() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor-cancel"));
    let requests = monitor_all_events(vec!["name", "s"]);

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    tc.client.monitor_cancel(&monitor_id)?;

    Ok(())
}

#[test]
fn monitor_cancel_stops_updates() -> Result<()> {
    let mut tc = start_custom()?;

    let monitor_id = json!(unique_name("monitor-cancel-stop"));
    let requests = monitor_all_events(vec!["name", "s"]);

    let _initial = tc.client.monitor(RFC7047_DB, &monitor_id, &requests)?;

    tc.client.monitor_cancel(&monitor_id)?;

    let name = unique_name("monitor-after-cancel");
    insert_scalar(&mut tc, &name)?;

    assert_no_notification(&mut tc)?;

    Ok(())
}

#[test]
fn monitor_cancel_unknown_monitor_fails() -> Result<()> {
    let mut tc = start_custom()?;

    let result = tc.client.monitor_cancel(&json!("does-not-exist"));

    match result {
        Err(Error::RpcError(rpc_err)) => {
            assert_eq!(rpc_err.error, "unknown monitor");
            Ok(())
        }
        Err(Error::Validation(_)) => Ok(()),
        other => bail!("expected unknown monitor error, got {other:?}"),
    }
}

/// `Connection::table_updates_from_update2` (the shared decoder behind
/// `update2`/`update3` notifications) has no prior-row state to merge a
/// `modify` diff against, so it deliberately fails to decode any
/// notification containing one. For the direct RPC *reply* to
/// `monitor_cond`/`monitor_cond_change` that surfaces as
/// `Error::Validation`, but a `modify` arriving as a later, independent
/// notification (this test's scenario: an already-matching row is updated
/// after the conditional monitor is established) takes a different path -
/// `try_absorb_notification` treats the undecodable notification as simply
/// not a notification at all and silently drops it, so `poll_notification`/
/// `poll_notification_timeout` never surfaces an error for it; they just
/// keep waiting as if nothing arrived. This test pins that (perhaps
/// surprising) behavior down explicitly.
#[test]
fn monitor_cond_modify_notification_is_silently_dropped() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("monitor-cond-modify");
    insert_scalar(&mut tc, &name)?;

    let monitor_id = json!(unique_name("monitor-cond-modify-id"));
    let requests = monitor_cond_request(
        Some(vec!["name", "s"]),
        json!([["name", "==", name.as_str()]]),
    );
    tc.client
        .monitor_cond(RFC7047_DB, &monitor_id, &requests)
        .context("start monitor_cond")?;

    update_scalar_s(&mut tc, &name, "changed")?;

    let result = tc
        .client
        .poll_notification_timeout(NOTIFICATION_TIMEOUT)
        .context("poll after a modify to an already-matching monitor_cond row")?;
    assert!(
        result.is_none(),
        "expected the undecodable 'modify' update2 notification to be silently \
         dropped rather than surfaced as a notification or an error, got {result:?}"
    );

    Ok(())
}

#[test]
fn raw_update_notification_has_null_id_and_method_update() -> Result<()> {
    let mut tc = start_custom()?;
    let stream = tc.raw_tcp_stream()?;
    let read_half = stream.try_clone()?;
    let write_half = stream;
    let mut rpc = RawJsonRpcStream::new(read_half, write_half);
    let monitor_id = "raw-monitor";
    let requests = monitor_request(
        Some(vec!["name", "s"]),
        &MonitorSelect {
            initial: true,
            insert: true,
            delete: true,
            modify: true,
        },
    );
    let raw_timeout = Duration::from_secs(20);

    rpc.send(&json!({
        "method": "monitor",
        "params": [RFC7047_DB, monitor_id, requests],
        "id": 1
    }))?;

    let monitor_response = match rpc.recv_responding_to_echo_timeout(raw_timeout) {
        Ok(value) => value,
        Err(err) => {
            let logs = exec_text(
                &tc.container,
                vec!["sh", "-c", "cat /tmp/ovsdb-custom.log || true"],
            )
            .unwrap_or_default();
            panic!("raw monitor response read failed: {err:?}\nlogs:\n{logs}");
        }
    };
    assert_eq!(monitor_response.get("id"), Some(&json!(1)));
    assert_eq!(monitor_response.get("error"), Some(&json!(null)));

    let name = unique_name("raw-monitor-insert");
    let mut client = tc.second_client()?;
    let insert_handle = std::thread::spawn(move || {
        client.transact(
            RFC7047_DB,
            vec![ops::insert(
                "ScalarTypes",
                scalar_row(&name),
                Some("row_uuid"),
            )],
        )
    });

    let update = match rpc.recv_responding_to_echo_timeout(raw_timeout) {
        Ok(value) => value,
        Err(err) => {
            let logs = exec_text(
                &tc.container,
                vec!["sh", "-c", "cat /tmp/ovsdb-custom.log || true"],
            )
            .unwrap_or_default();
            panic!("raw update read failed: {err:?}\nlogs:\n{logs}");
        }
    };

    assert_eq!(update.get("method"), Some(&json!("update")));
    assert_eq!(update.get("id"), Some(&json!(null)));

    let params = update
        .get("params")
        .and_then(Value::as_array)
        .context("update notification params should be array")?;

    assert_eq!(
        params.first(),
        Some(&json!(monitor_id)),
        "first update param should be monitor id: {update:?}"
    );

    insert_handle
        .join()
        .map_err(|_| err!("join raw insert thread failed"))?
        .context("raw insert transaction failed")?;

    Ok(())
}

#[test]
fn raw_monitor_cond_accepts_where_clause() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("raw-monitor-cond");
    insert_scalar(&mut tc, &name)?;

    let stream = tc.raw_tcp_stream()?;
    let read_half = stream.try_clone()?;
    let write_half = stream;
    let mut rpc = RawJsonRpcStream::new(read_half, write_half);

    let monitor_id = "raw-monitor-cond";
    let requests = monitor_cond_request(
        Some(vec!["name", "s"]),
        json!([["name", "==", name.as_str()]]),
    );

    rpc.send(&json!({
        "method": "monitor_cond",
        "params": [RFC7047_DB, monitor_id, requests],
        "id": 1
    }))?;

    let response = rpc.recv_responding_to_echo_timeout(Duration::from_secs(20))?;
    assert_eq!(response.get("id"), Some(&json!(1)));
    assert_eq!(response.get("error"), Some(&json!(null)));
    assert!(
        response.get("result").is_some_and(Value::is_object),
        "monitor_cond result should be a table-updates2 object: {response:?}"
    );

    Ok(())
}

#[test]
fn raw_monitor_cond_since_request_shape_and_result() -> Result<()> {
    let mut tc = start_custom()?;
    let stream = tc.raw_tcp_stream()?;
    let read_half = stream.try_clone()?;
    let write_half = stream;
    let mut rpc = RawJsonRpcStream::new(read_half, write_half);

    let monitor_id = "raw-monitor-cond-since";
    let requests = monitor_cond_request(Some(vec!["name", "s"]), json!([]));
    let last_txn_id = "00000000-0000-0000-0000-000000000000";

    rpc.send(&json!({
        "method": "monitor_cond_since",
        "params": [RFC7047_DB, monitor_id, requests, last_txn_id],
        "id": 1
    }))?;

    let response = rpc.recv_responding_to_echo_timeout(Duration::from_secs(20))?;
    assert_eq!(response.get("id"), Some(&json!(1)));
    assert_eq!(response.get("error"), Some(&json!(null)));

    let result = response
        .get("result")
        .and_then(Value::as_array)
        .context("monitor_cond_since result should be [found, last_txn_id, table_updates2]")?;
    assert_eq!(result.len(), 3);
    assert!(
        result.first().is_some_and(Value::is_boolean),
        "monitor_cond_since result[0] should be bool found: {response:?}"
    );
    assert!(
        result.get(1).is_some_and(Value::is_string),
        "monitor_cond_since result[1] should be last transaction id: {response:?}"
    );
    assert!(
        result.get(2).is_some_and(Value::is_object),
        "monitor_cond_since result[2] should be table-updates2 object: {response:?}"
    );

    Ok(())
}
