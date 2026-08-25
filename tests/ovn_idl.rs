#![allow(
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stderr,
    clippy::unused_async
)]

//! Integration tests for `ovsdb::idl` against a real `ovsdb-server` loaded
//! with OVN's actual Northbound schema (vendored at
//! `tests/schemas/ovn-nb.ovsschema`). Each test exercises one class of
//! operation the reference Python `ovs.db.idl` module supports on
//! `Row`/`Transaction`.

mod support;

use ovsdb::idl::{named_uuid, uuid_ref, Idl, Transaction};
use serde_json::{json, Value};
use support::{unique_name, Result, TestOvsDBClient};

const OVN_NB_SCHEMA_PATH: &str = "tests/schemas/ovn-nb.ovsschema";
const OVN_NB_DB: &str = "OVN_Northbound";

#[test]
fn ovn_nb_idl_replicates_inserts() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;
    assert!(idl
        .table("Logical_Switch")
        .is_none_or(std::collections::HashMap::is_empty));

    let name = unique_name("ls");
    let mut txn = Transaction::new();
    let placeholder = txn.insert("Logical_Switch", json!({"name": name}));
    let result = txn.commit(&mut idl)?;

    let uuid = result
        .inserted
        .get(&placeholder)
        .ok_or("insert did not return a row uuid")?;
    let row = idl
        .row("Logical_Switch", &uuid.0)
        .ok_or("inserted row was not replicated")?;
    assert_eq!(row.get("name").and_then(Value::as_str), Some(name.as_str()));

    Ok(())
}

#[test]
fn ovn_nb_idl_set_updates_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    let mut txn = Transaction::new();
    let placeholder = txn.insert("Logical_Switch", json!({"name": unique_name("ls")}));
    let result = txn.commit(&mut idl)?;
    let uuid = result.inserted.get(&placeholder).ok_or("no uuid")?.clone();

    let renamed = unique_name("ls-renamed");
    let mut txn = Transaction::new();
    txn.set(
        "Logical_Switch",
        &uuid_ref(&uuid.0),
        json!({"name": renamed}),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Logical_Switch", &uuid.0)
        .ok_or("row missing after set")?;
    assert_eq!(
        row.get("name").and_then(Value::as_str),
        Some(renamed.as_str())
    );

    Ok(())
}

#[test]
fn ovn_nb_idl_add_and_del_value_on_set_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    // `Logical_Switch_Port` is not a root table: a row inserted there is
    // garbage-collected immediately unless it's linked from a root-reachable
    // strong reference (here, `Logical_Switch.ports`) in the *same*
    // transaction, so the insert and the link both need `named_uuid`.
    let mut txn = Transaction::new();
    let switch = txn.insert("Logical_Switch", json!({"name": unique_name("ls")}));
    let port = txn.insert(
        "Logical_Switch_Port",
        json!({"name": unique_name("lsp"), "type": ""}),
    );
    txn.add_value(
        "Logical_Switch",
        &named_uuid(&switch)?,
        "ports",
        &named_uuid(&port)?,
    );
    let result = txn.commit(&mut idl)?;
    let switch_uuid = result
        .inserted
        .get(&switch)
        .ok_or("no switch uuid")?
        .clone();
    let port_uuid = result.inserted.get(&port).ok_or("no port uuid")?.clone();

    let row = idl
        .row("Logical_Switch", &switch_uuid.0)
        .ok_or("switch missing after insert+add_value")?;
    let ports = row.get("ports").ok_or("ports column missing")?;
    assert!(
        format!("{ports:?}").contains(&port_uuid.0),
        "expected {port_uuid:?} in ports column, got {ports:?}"
    );

    let mut txn = Transaction::new();
    txn.del_value(
        "Logical_Switch",
        &uuid_ref(&switch_uuid.0),
        "ports",
        &uuid_ref(&port_uuid.0),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Logical_Switch", &switch_uuid.0)
        .ok_or("switch missing after del_value")?;
    let ports = row.get("ports").ok_or("ports column missing")?;
    assert!(
        !format!("{ports:?}").contains(&port_uuid.0),
        "expected {port_uuid:?} removed from ports column, got {ports:?}"
    );

    Ok(())
}

#[test]
fn ovn_nb_idl_set_and_del_key_on_map_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    let mut txn = Transaction::new();
    let placeholder = txn.insert("Logical_Switch", json!({"name": unique_name("ls")}));
    let result = txn.commit(&mut idl)?;
    let uuid = result.inserted.get(&placeholder).ok_or("no uuid")?.clone();

    let mut txn = Transaction::new();
    txn.set_key(
        "Logical_Switch",
        &uuid_ref(&uuid.0),
        "external_ids",
        &json!("owner"),
        &json!("rust-idl"),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Logical_Switch", &uuid.0)
        .ok_or("row missing after set_key")?;
    let external_ids = row.get("external_ids").ok_or("external_ids missing")?;
    assert!(format!("{external_ids:?}").contains("rust-idl"));

    // RFC 7047's map "insert" mutator only adds a key if it's not already
    // present, so `set_key` must pair it with a "delete" mutator to actually
    // overwrite an existing key rather than silently no-op.
    let mut txn = Transaction::new();
    txn.set_key(
        "Logical_Switch",
        &uuid_ref(&uuid.0),
        "external_ids",
        &json!("owner"),
        &json!("rust-idl-2"),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Logical_Switch", &uuid.0)
        .ok_or("row missing after set_key overwrite")?;
    let external_ids = row.get("external_ids").ok_or("external_ids missing")?;
    let rendered = format!("{external_ids:?}");
    assert!(
        rendered.contains("rust-idl-2") && !rendered.contains("String(\"rust-idl\")"),
        "expected overwritten value rust-idl-2, got {rendered}"
    );

    let mut txn = Transaction::new();
    txn.del_key(
        "Logical_Switch",
        &uuid_ref(&uuid.0),
        "external_ids",
        &json!("owner"),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Logical_Switch", &uuid.0)
        .ok_or("row missing after del_key")?;
    let external_ids = row.get("external_ids").ok_or("external_ids missing")?;
    assert!(!format!("{external_ids:?}").contains("rust-idl"));

    Ok(())
}

#[test]
fn ovn_nb_idl_increment_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    let mut txn = Transaction::new();
    let placeholder = txn.insert("NB_Global", json!({"nb_cfg": 0}));
    let result = txn.commit(&mut idl)?;
    let uuid = result.inserted.get(&placeholder).ok_or("no uuid")?.clone();

    let mut txn = Transaction::new();
    txn.increment("NB_Global", &uuid_ref(&uuid.0), "nb_cfg");
    txn.increment("NB_Global", &uuid_ref(&uuid.0), "nb_cfg");
    txn.commit(&mut idl)?;

    let row = idl
        .row("NB_Global", &uuid.0)
        .ok_or("row missing after increment")?;
    assert_eq!(row.get("nb_cfg").and_then(Value::as_i64), Some(2));

    Ok(())
}

#[test]
fn ovn_nb_idl_verify_detects_stale_read() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    let mut txn = Transaction::new();
    let placeholder = txn.insert("Logical_Switch", json!({"name": unique_name("ls")}));
    let result = txn.commit(&mut idl)?;
    let uuid = result.inserted.get(&placeholder).ok_or("no uuid")?.clone();

    let stale_name = idl
        .row("Logical_Switch", &uuid.0)
        .and_then(|row| row.get("name"))
        .cloned()
        .ok_or("no name to verify")?;

    // Someone else renames the row before our verify-guarded transaction
    // commits.
    let mut racer = Transaction::new();
    racer.set(
        "Logical_Switch",
        &uuid_ref(&uuid.0),
        json!({"name": unique_name("ls-raced")}),
    );
    racer.commit(&mut idl)?;

    let mut txn = Transaction::new();
    txn.verify(
        "Logical_Switch",
        &uuid_ref(&uuid.0),
        &["name".to_string()],
        json!({"name": stale_name}),
    );
    txn.set(
        "Logical_Switch",
        &uuid_ref(&uuid.0),
        json!({"name": "should-not-apply"}),
    );
    let result = txn.commit(&mut idl)?;

    let outcome = result.response.get(0).ok_or("no outcome for wait op")?;
    assert!(
        matches!(outcome, ovsdb::client::TransactionOutcome::Error(_)),
        "expected the wait op to fail on a stale read, got {outcome:?}"
    );

    Ok(())
}

#[test]
fn ovn_nb_idl_commit_does_not_report_uuid_for_rolled_back_insert() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    // Stage an insert alongside a `verify` that is guaranteed to fail (it
    // targets a uuid that doesn't exist, so the current-vs-expected row
    // comparison can never match), so the whole transaction is rolled back
    // per RFC 7047 atomicity even though the insert's own result entry
    // still looks like a success.
    let name = unique_name("ls");
    let mut txn = Transaction::new();
    let placeholder = txn.insert("Logical_Switch", json!({"name": name}));
    txn.verify(
        "Logical_Switch",
        &uuid_ref("00000000-0000-0000-0000-000000000000"),
        &["name".to_string()],
        json!({"name": "unreachable"}),
    );
    let result = txn.commit(&mut idl)?;

    assert!(
        result.inserted.is_empty(),
        "commit() must not report a uuid for a row whose transaction was rolled back, got {:?}",
        result.inserted
    );
    assert!(!result.inserted.contains_key(&placeholder));

    idl.run()?;
    let replicated = idl
        .table("Logical_Switch")
        .into_iter()
        .flat_map(std::collections::HashMap::values)
        .any(|row| row.get("name").and_then(Value::as_str) == Some(name.as_str()));
    assert!(
        !replicated,
        "rolled-back insert must not appear in the replica"
    );

    Ok(())
}

/// `Transaction::comment`/`Transaction::assert_lock` are thin wrappers
/// around `Ops::comment`/`Ops::assert` (already well covered at the
/// lower-level `ops`/`rpc` layer via `tests/rfc7047_transactions.rs`), but
/// had no test exercising the `Idl`-level convenience methods themselves.
#[test]
fn ovn_nb_idl_comment_and_assert_lock_commit_successfully() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let lock_name = unique_name("ovn-idl-lock").replace('-', "_");
    assert!(
        tc.client.lock(&lock_name)?,
        "expected the freshly-named lock to be granted immediately"
    );

    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    let name = unique_name("ls");
    let mut txn = Transaction::new();
    txn.comment("ovn_nb_idl_comment_and_assert_lock_commit_successfully");
    txn.assert_lock(&lock_name);
    let placeholder = txn.insert("Logical_Switch", json!({"name": &name}));
    let result = txn.commit(&mut idl)?;

    let uuid = result
        .inserted
        .get(&placeholder)
        .ok_or("insert alongside comment/assert_lock did not return a row uuid")?;
    let row = idl
        .row("Logical_Switch", &uuid.0)
        .ok_or("inserted row was not replicated")?;
    assert_eq!(row.get("name").and_then(Value::as_str), Some(name.as_str()));

    Ok(())
}

#[test]
fn ovn_nb_idl_deletes_row() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_NB_SCHEMA_PATH, OVN_NB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_NB_DB)?;

    let mut txn = Transaction::new();
    let placeholder = txn.insert("Logical_Switch", json!({"name": unique_name("ls")}));
    let result = txn.commit(&mut idl)?;
    let uuid = result.inserted.get(&placeholder).ok_or("no uuid")?.clone();
    assert!(idl.row("Logical_Switch", &uuid.0).is_some());

    let mut txn = Transaction::new();
    txn.delete("Logical_Switch", &uuid_ref(&uuid.0));
    txn.commit(&mut idl)?;

    assert!(idl.row("Logical_Switch", &uuid.0).is_none());

    Ok(())
}
