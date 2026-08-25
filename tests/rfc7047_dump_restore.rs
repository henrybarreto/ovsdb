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

//! `Connection::dump`/`backup`/`restore` tests. None of this is RFC 7047
//! core (see `docs/rfc7047-compliance.md`) - it's a CLI convenience built
//! on top of already-compliant `select`/`insert`/`delete` primitives,
//! mirroring `ovsdb-client dump`/`backup`/`restore`.

mod support;

use ovsdb::client::ops::Ops as ops;
use ovsdb::client::TransactionOutcome;
use serde_json::{json, Value};

use support::{unique_name, Context, Result, TestOvsDBClient};

const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";

fn start_custom() -> Result<TestOvsDBClient> {
    TestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB)
}

fn insert_parent(tc: &mut TestOvsDBClient, name: &str) -> Result<()> {
    let reply = tc
        .client
        .transact(
            RFC7047_DB,
            vec![ops::insert("StrongParent", json!({"name": name}), None)],
        )
        .context("insert StrongParent")?;
    match reply.entries.as_slice() {
        [TransactionOutcome::Insert { .. }] => Ok(()),
        other => Err(err!("expected a single insert outcome, got {other:?}")),
    }
}

fn find_uuid(tc: &mut TestOvsDBClient, table: &str, name: &str) -> Result<Value> {
    let reply = tc
        .client
        .transact(
            RFC7047_DB,
            vec![ops::select(
                table,
                &[json!(["name", "==", name])],
                Some(&["name".to_string(), "_uuid".to_string()]),
            )],
        )
        .context("select by name")?;
    let TransactionOutcome::Select { rows } = &reply.entries[0] else {
        return Err(err!("expected a select outcome"));
    };
    rows.first()
        .and_then(|row| row.get("_uuid"))
        .cloned()
        .ok_or_else(|| err!("row {name} not found in table {table}"))
}

#[test]
fn dump_returns_inserted_rows() -> Result<()> {
    let mut tc = start_custom()?;
    let name_a = unique_name("dump-a");
    let name_b = unique_name("dump-b");
    insert_parent(&mut tc, &name_a)?;
    insert_parent(&mut tc, &name_b)?;

    let dumped = tc
        .client
        .dump(RFC7047_DB, &["StrongParent".to_string()])
        .context("dump StrongParent")?;
    let rows = dumped
        .get("StrongParent")
        .and_then(Value::as_array)
        .ok_or_else(|| err!("dump result missing StrongParent array"))?;

    let names: Vec<&str> = rows
        .iter()
        .filter_map(|row| row.get("name").and_then(Value::as_str))
        .collect();
    assert!(names.contains(&name_a.as_str()));
    assert!(names.contains(&name_b.as_str()));

    Ok(())
}

#[test]
fn dump_unknown_table_fails() -> Result<()> {
    let mut tc = start_custom()?;
    let result = tc.client.dump(RFC7047_DB, &["NoSuchTable".to_string()]);
    assert!(result.is_err(), "expected dump of an unknown table to fail");
    Ok(())
}

#[test]
fn backup_then_restore_round_trips_data() -> Result<()> {
    let mut tc = start_custom()?;
    let parent_name = unique_name("backup-parent");
    let child_name = unique_name("backup-child");
    insert_parent(&mut tc, &parent_name)?;
    let parent_uuid =
        find_uuid(&mut tc, "StrongParent", &parent_name).context("find_uuid before restore")?;

    let insert_reply = tc
        .client
        .transact(
            RFC7047_DB,
            vec![ops::insert(
                "StrongChild",
                json!({"name": child_name, "parent": parent_uuid}),
                None,
            )],
        )
        .context("insert StrongChild")?;
    assert!(matches!(
        insert_reply.entries.as_slice(),
        [TransactionOutcome::Insert { .. }]
    ));

    let backup = tc.client.backup(RFC7047_DB).context("backup")?;

    // Wipe both tables, then restore from the backup.
    let wipe = tc
        .client
        .transact(
            RFC7047_DB,
            vec![
                ops::delete("StrongChild", &[]),
                ops::delete("StrongParent", &[]),
            ],
        )
        .context("wipe tables before restore")?;
    assert_eq!(wipe.entries.len(), 2);

    tc.client
        .restore(RFC7047_DB, &backup)
        .context("restore from backup")?;

    let new_parent_uuid = find_uuid(&mut tc, "StrongParent", &parent_name)?;
    let new_child_uuid_reply = tc
        .client
        .transact(
            RFC7047_DB,
            vec![ops::select(
                "StrongChild",
                &[json!(["name", "==", child_name.as_str()])],
                Some(&["parent".to_string()]),
            )],
        )
        .context("select restored child")?;
    let TransactionOutcome::Select { rows } = &new_child_uuid_reply.entries[0] else {
        return Err(err!("expected a select outcome"));
    };
    let restored_parent_ref = rows
        .first()
        .and_then(|row| row.get("parent"))
        .cloned()
        .ok_or_else(|| err!("restored child row missing parent column"))?;

    assert_eq!(
        restored_parent_ref, new_parent_uuid,
        "restored child's parent reference should point at the restored parent's new UUID, \
         not the original one"
    );

    Ok(())
}

#[test]
fn restore_rejects_malformed_backup() -> Result<()> {
    let mut tc = start_custom()?;
    let result = tc.client.restore(RFC7047_DB, &json!({}));
    assert!(
        result.is_err(),
        "expected restore to reject a backup missing 'schema'/'data'"
    );
    Ok(())
}

#[test]
fn dump_with_empty_tables_arg_dumps_every_table() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("dump-all-tables");
    insert_parent(&mut tc, &name)?;

    let dumped = tc.client.dump(RFC7047_DB, &[]).context("dump all tables")?;
    let obj = dumped
        .as_object()
        .ok_or_else(|| err!("dump result should be a JSON object"))?;

    // Every table in the schema should have an entry, not just the one with
    // data, and the one we inserted into should contain our row.
    assert!(obj.contains_key("ScalarTypes"));
    assert!(obj.contains_key("SetTypes"));
    let parent_rows = obj
        .get("StrongParent")
        .and_then(Value::as_array)
        .ok_or_else(|| err!("dump result missing StrongParent array"))?;
    assert!(parent_rows
        .iter()
        .any(|row| row.get("name").and_then(Value::as_str) == Some(name.as_str())));

    Ok(())
}

#[test]
fn dump_and_backup_of_empty_database() -> Result<()> {
    let mut tc = start_custom()?;

    let dumped = tc
        .client
        .dump(RFC7047_DB, &[])
        .context("dump of an empty database")?;
    let scalar_rows = dumped
        .get("ScalarTypes")
        .and_then(Value::as_array)
        .ok_or_else(|| err!("dump result missing ScalarTypes array"))?;
    assert_eq!(scalar_rows.len(), 0);

    let backup = tc
        .client
        .backup(RFC7047_DB)
        .context("backup of an empty database")?;
    let data = backup
        .get("data")
        .and_then(Value::as_object)
        .ok_or_else(|| err!("backup result missing data object"))?;
    let scalar_data = data
        .get("ScalarTypes")
        .and_then(Value::as_object)
        .ok_or_else(|| err!("backup data missing ScalarTypes object"))?;
    assert_eq!(scalar_data.len(), 0);

    Ok(())
}

#[test]
fn backup_excludes_ephemeral_column_values() -> Result<()> {
    let mut tc = start_custom()?;
    let name = unique_name("backup-ephemeral");

    tc.client
        .transact(
            RFC7047_DB,
            vec![ops::insert(
                "Ephemeral",
                json!({"name": name, "temporary": "should-not-be-backed-up"}),
                None,
            )],
        )
        .context("insert Ephemeral row")?;

    let backup = tc.client.backup(RFC7047_DB).context("backup")?;
    let rows = backup
        .get("data")
        .and_then(|d| d.get("Ephemeral"))
        .and_then(Value::as_object)
        .ok_or_else(|| err!("backup data missing Ephemeral object"))?;
    let row = rows
        .values()
        .find(|row| row.get("name").and_then(Value::as_str) == Some(name.as_str()))
        .ok_or_else(|| err!("backed-up Ephemeral row not found"))?;
    assert!(
        row.get("temporary").is_none(),
        "expected the ephemeral 'temporary' column to be excluded from backup, got {row:?}"
    );

    Ok(())
}

#[test]
fn backup_restore_round_trips_set_of_uuid_references() -> Result<()> {
    let mut tc = start_custom()?;
    let parent_name = unique_name("backup-set-parent");
    insert_parent(&mut tc, &parent_name)?;
    let parent_uuid = find_uuid(&mut tc, "StrongParent", &parent_name)?;

    let set_name = unique_name("backup-set-row");
    tc.client
        .transact(
            RFC7047_DB,
            vec![ops::insert(
                "SetTypes",
                json!({
                    "name": set_name,
                    "ints": ["set", []],
                    "strings": ["set", []],
                    "uuids": ["set", [parent_uuid]],
                    "small_set": "required"
                }),
                None,
            )],
        )
        .context("insert SetTypes row referencing StrongParent")?;

    let backup = tc.client.backup(RFC7047_DB).context("backup")?;

    tc.client
        .transact(
            RFC7047_DB,
            vec![
                ops::delete("SetTypes", &[]),
                ops::delete("StrongParent", &[]),
            ],
        )
        .context("wipe tables before restore")?;

    tc.client
        .restore(RFC7047_DB, &backup)
        .context("restore from backup")?;

    let new_parent_uuid = find_uuid(&mut tc, "StrongParent", &parent_name)?;
    let select_reply = tc
        .client
        .transact(
            RFC7047_DB,
            vec![ops::select(
                "SetTypes",
                &[json!(["name", "==", set_name.as_str()])],
                Some(&["uuids".to_string()]),
            )],
        )
        .context("select restored SetTypes row")?;
    let TransactionOutcome::Select { rows } = &select_reply.entries[0] else {
        return Err(err!("expected a select outcome"));
    };
    let restored_uuids = rows
        .first()
        .and_then(|row| row.get("uuids"))
        .cloned()
        .ok_or_else(|| err!("restored row missing uuids column"))?;

    assert!(
        format!("{restored_uuids:?}").contains(
            new_parent_uuid
                .get(1)
                .and_then(Value::as_str)
                .ok_or_else(|| err!("new_parent_uuid missing atom"))?
        ),
        "expected the restored set-of-uuids column to reference the restored \
         parent's new UUID, got {restored_uuids:?}"
    );

    Ok(())
}

#[test]
fn restore_rejects_non_object_table_data() -> Result<()> {
    let mut tc = start_custom()?;
    let result = tc.client.restore(
        RFC7047_DB,
        &json!({"schema": {}, "data": {"StrongParent": "not-an-object"}}),
    );
    assert!(
        result.is_err(),
        "expected restore to reject a table whose data isn't an object"
    );
    Ok(())
}

#[test]
fn restore_rejects_non_object_row_data() -> Result<()> {
    let mut tc = start_custom()?;
    let result = tc.client.restore(
        RFC7047_DB,
        &json!({
            "schema": {},
            "data": {"StrongParent": {"00000000-0000-0000-0000-000000000001": "not-an-object"}}
        }),
    );
    assert!(
        result.is_err(),
        "expected restore to reject a row whose data isn't an object"
    );
    Ok(())
}

/// A row's *own* uuid key always has an entry in `restore`'s internal name
/// map (the map is derived from the exact same `data` this loop iterates,
/// see `src/client/dump.rs`'s `restore`/`name_map`), so a standalone row
/// with no other rows referencing it still restores normally - there is no
/// reachable "orphan row" skip in `restore` itself. What *is* skipped is a
/// column value's reference to a uuid that isn't a row key anywhere in the
/// backup: `remap_uuids` leaves that reference as a raw (unrewritten)
/// `["uuid", ...]` atom rather than a `named-uuid`, since it has no name to
/// rewrite it to.
#[test]
fn restore_leaves_reference_to_uuid_outside_backup_unrewritten() -> Result<()> {
    let mut tc = start_custom()?;
    let parent_name = unique_name("restore-orphan-ref-parent");
    // WeakChild.parent's refTable is WeakParent (not StrongParent) - the
    // reference has to target the right table or the server's weak-reference
    // garbage collection treats it as genuinely dangling and clears it,
    // regardless of whether *some* row with that uuid exists elsewhere.
    tc.client
        .transact(
            RFC7047_DB,
            vec![ops::insert(
                "WeakParent",
                json!({"name": parent_name}),
                None,
            )],
        )
        .context("insert WeakParent")?;
    let parent_uuid = find_uuid(&mut tc, "WeakParent", &parent_name)?;
    let parent_uuid_str = parent_uuid
        .get(1)
        .and_then(Value::as_str)
        .ok_or_else(|| err!("parent_uuid missing atom"))?;

    // A synthetic single-row backup for WeakChild referencing the real
    // parent's uuid, but the backup's `data` never includes WeakParent
    // itself - so `parent_uuid_str` is not a row key anywhere in `data`.
    let result = tc.client.restore(
        RFC7047_DB,
        &json!({
            "schema": {},
            "data": {
                "WeakChild": {
                    "00000000-0000-0000-0000-000000000003": {
                        "name": "restore-orphan-ref-child",
                        "parent": ["uuid", parent_uuid_str]
                    }
                }
            }
        }),
    );
    result.context("restore referencing a uuid outside the backup should not error")?;

    let select_reply = tc
        .client
        .transact(
            RFC7047_DB,
            vec![ops::select(
                "WeakChild",
                &[json!(["name", "==", "restore-orphan-ref-child"])],
                Some(&["parent".to_string()]),
            )],
        )
        .context("select restored WeakChild row")?;
    let TransactionOutcome::Select { rows } = &select_reply.entries[0] else {
        return Err(err!("expected a select outcome"));
    };
    let restored_parent = rows
        .first()
        .and_then(|row| row.get("parent"))
        .cloned()
        .ok_or_else(|| err!("restored WeakChild row missing parent column"))?;

    assert!(
        format!("{restored_parent:?}").contains(parent_uuid_str),
        "expected the reference to the out-of-backup parent to stay a raw \
         uuid pointing at the still-existing parent row, got {restored_parent:?}"
    );

    Ok(())
}
