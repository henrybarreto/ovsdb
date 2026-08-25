#![allow(
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stderr,
    clippy::unused_async
)]

//! Tests for the Open vSwitch `convert` server-extension RPC
//! (`Connection::convert`). This is an OVS extension, not RFC 7047 core, so
//! it is documented in the "OVS extension: `convert`" section of
//! `docs/rfc7047-compliance.md` rather than the core compliance matrix (see
//! that doc's scope rules).

mod support;

use ovsdb::client::error::Error;
use ovsdb::model::DatabaseSchema;

use support::{Context, Result, TestOvsDBClient};

const OPEN_VSWITCH_DB: &str = "Open_vSwitch";
const UNKNOWN_DB: &str = "does_not_exist";
const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_SCHEMA_V2_PATH: &str = "tests/schemas/rfc7047_compliance_v2.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";

#[test]
fn convert_same_schema_is_a_noop_success() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    let schema = tc.client.get_schema(OPEN_VSWITCH_DB)?;

    tc.client
        .convert(OPEN_VSWITCH_DB, &schema)
        .context("re-converting a database to its own current schema")?;

    let schema_after = tc.client.get_schema(OPEN_VSWITCH_DB)?;
    assert_eq!(
        schema_after.version, schema.version,
        "converting to the same schema should not change its version"
    );

    Ok(())
}

/// Unlike `convert_same_schema_is_a_noop_success`, this actually changes the
/// schema (adds a `converted_marker` column to `ScalarTypes`) and confirms
/// both that the new column shows up and that a pre-existing row survives
/// the conversion.
#[test]
fn convert_to_different_schema_applies_and_preserves_rows() -> Result<()> {
    let mut tc = TestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB)?;

    let name = support::unique_name("convert-row");
    tc.client
        .transact(
            RFC7047_DB,
            vec![ovsdb::client::ops::Ops::insert(
                "ScalarTypes",
                serde_json::json!({
                    "name": name,
                    "i": 1,
                    "r": 1.0,
                    "b": true,
                    "s": "before-convert",
                    "u": ["uuid", "550e8400-e29b-41d4-a716-446655440001"],
                    "enum_s": "a",
                    "limited_i": 1,
                    "limited_r": 1.0,
                    "limited_s": "ok"
                }),
                None,
            )],
        )
        .context("insert row before convert")?;

    let v2_json = std::fs::read_to_string(RFC7047_SCHEMA_V2_PATH)
        .context("read rfc7047_compliance_v2 schema fixture")?;
    let v2_schema: DatabaseSchema =
        serde_json::from_str(&v2_json).context("parse rfc7047_compliance_v2 schema fixture")?;

    tc.client
        .convert(RFC7047_DB, &v2_schema)
        .context("convert to a different (v2) schema")?;

    // Unlike the same-schema no-op in `convert_same_schema_is_a_noop_success`,
    // an actual conversion makes the server reload the database file and
    // close existing JSON-RPC sessions, so the connection used to send
    // `convert` itself is no longer usable afterward.
    tc.client
        .reconnect()
        .context("reconnect after a real schema conversion")?;

    tc.client
        .clear_schema_cache()
        .context("clear_schema_cache after convert")?;
    let schema_after = tc
        .client
        .get_schema(RFC7047_DB)
        .context("get_schema after convert")?;
    assert_eq!(schema_after.version, "1.1.0");
    assert!(
        schema_after
            .tables
            .get("ScalarTypes")
            .is_some_and(|t| t.columns.contains_key("converted_marker")),
        "expected the converted schema's ScalarTypes table to have the new converted_marker column"
    );

    let dumped = tc
        .client
        .dump(RFC7047_DB, &["ScalarTypes".to_string()])
        .context("dump after convert")?;
    let rows = dumped
        .get("ScalarTypes")
        .and_then(serde_json::Value::as_array)
        .context("dump result missing ScalarTypes array")?;
    assert!(
        rows.iter()
            .any(|row| row.get("name").and_then(serde_json::Value::as_str) == Some(name.as_str())),
        "expected the pre-conversion row {name} to survive the schema conversion, got {rows:?}"
    );

    Ok(())
}

#[test]
fn convert_unknown_database_returns_rpc_error() -> Result<()> {
    let mut tc = TestOvsDBClient::start_plain()?;

    let schema = tc.client.get_schema(OPEN_VSWITCH_DB)?;

    let err = tc.client.convert(UNKNOWN_DB, &schema);

    match err {
        Err(Error::RpcError(rpc_err)) => {
            assert_eq!(rpc_err.error, "unknown database");
        }
        other => {
            panic!("expected unknown database RpcError, got {other:?}");
        }
    }

    Ok(())
}
