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
//! with OVN's actual Southbound schema (vendored at
//! `tests/schemas/ovn-sb.ovsschema`). Mirrors `tests/ovn_idl.rs`'s coverage
//! of `Row`/`Transaction` operations, against a different real-world schema
//! to confirm the IDL is schema-agnostic.

mod support;

use ovsdb::client::Uuid;
use ovsdb::idl::{named_uuid, uuid_ref, Idl, Transaction};
use serde_json::{json, Map, Value};
use support::{error, unique_name, Result, TestOvsDBClient};

const OVN_SB_SCHEMA_PATH: &str = "tests/schemas/ovn-sb.ovsschema";
const OVN_SB_DB: &str = "OVN_Southbound";

/// Insert a `Chassis` row, satisfying its `encaps` column (`min: 1`, a
/// strong reference to `Encap`, itself not a root table) by inserting a
/// linked `Encap` row in the same transaction.
fn insert_chassis(idl: &mut Idl, mut row: Map<String, Value>) -> Result<Uuid> {
    let mut txn = Transaction::new();
    let encap = txn.insert("Encap", json!({"type": "geneve", "ip": "127.0.0.1"}));
    row.entry("name".to_string())
        .or_insert_with(|| json!(unique_name("chassis")));
    row.entry("hostname".to_string())
        .or_insert_with(|| json!("host-a"));
    row.insert("encaps".to_string(), json!(["set", [named_uuid(&encap)?]]));

    let chassis = txn.insert("Chassis", Value::Object(row));
    let result = txn.commit(idl)?;
    result
        .inserted
        .get(&chassis)
        .cloned()
        .ok_or_else(|| error("insert did not return a chassis uuid"))
}

#[test]
fn ovn_sb_idl_replicates_inserts() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_SB_SCHEMA_PATH, OVN_SB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_SB_DB)?;
    assert!(idl
        .table("Chassis")
        .is_none_or(std::collections::HashMap::is_empty));

    let name = unique_name("chassis");
    let uuid = insert_chassis(
        &mut idl,
        Map::from_iter([("name".to_string(), json!(name))]),
    )?;

    let row = idl
        .row("Chassis", &uuid.0)
        .ok_or("inserted row was not replicated")?;
    assert_eq!(row.get("name").and_then(Value::as_str), Some(name.as_str()));

    Ok(())
}

#[test]
fn ovn_sb_idl_set_updates_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_SB_SCHEMA_PATH, OVN_SB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_SB_DB)?;

    let uuid = insert_chassis(&mut idl, Map::new())?;

    let mut txn = Transaction::new();
    txn.set("Chassis", &uuid_ref(&uuid.0), json!({"hostname": "host-b"}));
    txn.commit(&mut idl)?;

    let row = idl.row("Chassis", &uuid.0).ok_or("row missing after set")?;
    assert_eq!(row.get("hostname").and_then(Value::as_str), Some("host-b"));

    Ok(())
}

#[test]
fn ovn_sb_idl_add_and_del_value_on_set_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_SB_SCHEMA_PATH, OVN_SB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_SB_DB)?;

    let uuid = insert_chassis(&mut idl, Map::new())?;

    let zone = unique_name("tz");
    let mut txn = Transaction::new();
    txn.add_value(
        "Chassis",
        &uuid_ref(&uuid.0),
        "transport_zones",
        &json!(zone),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Chassis", &uuid.0)
        .ok_or("row missing after add_value")?;
    let zones = row
        .get("transport_zones")
        .ok_or("transport_zones missing")?;
    assert!(format!("{zones:?}").contains(&zone));

    let mut txn = Transaction::new();
    txn.del_value(
        "Chassis",
        &uuid_ref(&uuid.0),
        "transport_zones",
        &json!(zone),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Chassis", &uuid.0)
        .ok_or("row missing after del_value")?;
    let zones = row
        .get("transport_zones")
        .ok_or("transport_zones missing")?;
    assert!(!format!("{zones:?}").contains(&zone));

    Ok(())
}

#[test]
fn ovn_sb_idl_set_and_del_key_on_map_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_SB_SCHEMA_PATH, OVN_SB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_SB_DB)?;

    let uuid = insert_chassis(&mut idl, Map::new())?;

    let mut txn = Transaction::new();
    txn.set_key(
        "Chassis",
        &uuid_ref(&uuid.0),
        "external_ids",
        &json!("owner"),
        &json!("rust-idl"),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Chassis", &uuid.0)
        .ok_or("row missing after set_key")?;
    let external_ids = row.get("external_ids").ok_or("external_ids missing")?;
    assert!(format!("{external_ids:?}").contains("rust-idl"));

    // RFC 7047's map "insert" mutator only adds a key if it's not already
    // present, so `set_key` must pair it with a "delete" mutator to actually
    // overwrite an existing key rather than silently no-op.
    let mut txn = Transaction::new();
    txn.set_key(
        "Chassis",
        &uuid_ref(&uuid.0),
        "external_ids",
        &json!("owner"),
        &json!("rust-idl-2"),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Chassis", &uuid.0)
        .ok_or("row missing after set_key overwrite")?;
    let external_ids = row.get("external_ids").ok_or("external_ids missing")?;
    let rendered = format!("{external_ids:?}");
    assert!(
        rendered.contains("rust-idl-2") && !rendered.contains("String(\"rust-idl\")"),
        "expected overwritten value rust-idl-2, got {rendered}"
    );

    let mut txn = Transaction::new();
    txn.del_key(
        "Chassis",
        &uuid_ref(&uuid.0),
        "external_ids",
        &json!("owner"),
    );
    txn.commit(&mut idl)?;

    let row = idl
        .row("Chassis", &uuid.0)
        .ok_or("row missing after del_key")?;
    let external_ids = row.get("external_ids").ok_or("external_ids missing")?;
    assert!(!format!("{external_ids:?}").contains("rust-idl"));

    Ok(())
}

#[test]
fn ovn_sb_idl_increment_column() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_SB_SCHEMA_PATH, OVN_SB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_SB_DB)?;

    let uuid = insert_chassis(&mut idl, Map::from_iter([("nb_cfg".to_string(), json!(0))]))?;

    let mut txn = Transaction::new();
    txn.increment("Chassis", &uuid_ref(&uuid.0), "nb_cfg");
    txn.increment("Chassis", &uuid_ref(&uuid.0), "nb_cfg");
    txn.commit(&mut idl)?;

    let row = idl
        .row("Chassis", &uuid.0)
        .ok_or("row missing after increment")?;
    assert_eq!(row.get("nb_cfg").and_then(Value::as_i64), Some(2));

    Ok(())
}

#[test]
fn ovn_sb_idl_verify_detects_stale_read() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_SB_SCHEMA_PATH, OVN_SB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_SB_DB)?;

    let uuid = insert_chassis(&mut idl, Map::new())?;

    let stale_hostname = idl
        .row("Chassis", &uuid.0)
        .and_then(|row| row.get("hostname"))
        .cloned()
        .ok_or("no hostname to verify")?;

    let mut racer = Transaction::new();
    racer.set("Chassis", &uuid_ref(&uuid.0), json!({"hostname": "host-c"}));
    racer.commit(&mut idl)?;

    let mut txn = Transaction::new();
    txn.verify(
        "Chassis",
        &uuid_ref(&uuid.0),
        &["hostname".to_string()],
        json!({"hostname": stale_hostname}),
    );
    txn.set(
        "Chassis",
        &uuid_ref(&uuid.0),
        json!({"hostname": "should-not-apply"}),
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
fn ovn_sb_idl_deletes_row() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(OVN_SB_SCHEMA_PATH, OVN_SB_DB)?;
    let mut idl = Idl::new(&mut tc.client, OVN_SB_DB)?;

    let uuid = insert_chassis(&mut idl, Map::new())?;
    assert!(idl.row("Chassis", &uuid.0).is_some());

    let mut txn = Transaction::new();
    txn.delete("Chassis", &uuid_ref(&uuid.0));
    txn.commit(&mut idl)?;

    assert!(idl.row("Chassis", &uuid.0).is_none());

    Ok(())
}
