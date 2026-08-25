#![allow(
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stderr,
    clippy::unused_async
)]

//! RFC 7047 custom schema integration tests against a real OVSDB server.

mod support;

use ovsdb::model::{AtomicType, BaseType, RefType, Type};
use support::{Context, Result, TestOvsDBClient};

const RFC7047_SCHEMA_PATH: &str = "tests/schemas/rfc7047_compliance.ovsschema";
const RFC7047_DB: &str = "RFC7047_Test";

fn start_custom() -> Result<TestOvsDBClient> {
    TestOvsDBClient::start_with_schema(RFC7047_SCHEMA_PATH, RFC7047_DB)
}

/// A single-valued column (scalar, not a set/map) is represented on the
/// wire as `{"key": {...}}` with no explicit `min`/`max`, which this
/// model decodes as `Type::Complex` with the default 1..1 cardinality
/// rather than `Type::Atomic`. This pulls out the key's `BaseType`
/// regardless of which shape the server used.
const fn key_base_type(typ: &Type) -> &BaseType {
    match typ {
        Type::Atomic(base) => base,
        Type::Complex { key, .. } => key,
    }
}

/// SCHEMA-002: the server-supplied `cksum` field is parsed rather than
/// dropped or causing a decode failure.
#[test]
fn schema_cksum_accepted() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    assert!(
        schema.cksum.is_some(),
        "expected a cksum field to be present in the parsed schema"
    );

    Ok(())
}

/// SCHEMA-003: `isRoot` is parsed for both root (`ScalarTypes`) and
/// non-root (`NonRoot`) tables.
#[test]
fn schema_is_root_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let scalar = schema
        .tables
        .get("ScalarTypes")
        .context("missing ScalarTypes table")?;
    assert_eq!(scalar.is_root, Some(true));

    let non_root = schema
        .tables
        .get("NonRoot")
        .context("missing NonRoot table")?;
    // RFC 7047 defaults isRoot to false, and the real ovsdb-server omits the
    // field on the wire when it's false, so a not-root table parses as
    // `None` rather than `Some(false)`; either represents "not root".
    assert_ne!(non_root.is_root, Some(true));

    Ok(())
}

/// SCHEMA-004: `maxRows` is parsed on the table that declares it.
#[test]
fn schema_max_rows_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let max_rows_table = schema
        .tables
        .get("MaxRows")
        .context("missing MaxRows table")?;
    assert_eq!(max_rows_table.max_rows, Some(1));

    let scalar = schema
        .tables
        .get("ScalarTypes")
        .context("missing ScalarTypes table")?;
    assert_eq!(scalar.max_rows, None);

    Ok(())
}

/// SCHEMA-005: table `indexes` are parsed.
#[test]
fn schema_indexes_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let indexed_table = schema
        .tables
        .get("Indexed")
        .context("missing Indexed table")?;
    let indexes = indexed_table
        .indexes
        .as_ref()
        .context("expected indexes on Indexed table")?;

    assert!(
        indexes
            .iter()
            .any(|index| index == &vec!["tenant".to_string(), "key".to_string()]),
        "expected a compound (tenant, key) index, got {indexes:?}"
    );

    Ok(())
}

/// SCHEMA-006: column `mutable: false` is parsed.
#[test]
fn schema_mutable_false_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let readonly = schema
        .tables
        .get("Readonly")
        .context("missing Readonly table")?;
    let immutable = readonly
        .columns
        .get("immutable")
        .context("missing immutable column")?;

    assert_eq!(immutable.mutable, Some(false));

    let name = readonly
        .columns
        .get("name")
        .context("missing name column")?;
    assert_ne!(name.mutable, Some(false));

    Ok(())
}

/// SCHEMA-007: column `ephemeral: true` is parsed.
#[test]
fn schema_ephemeral_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let ephemeral_table = schema
        .tables
        .get("Ephemeral")
        .context("missing Ephemeral table")?;
    let temporary = ephemeral_table
        .columns
        .get("temporary")
        .context("missing temporary column")?;

    assert_eq!(temporary.ephemeral, Some(true));

    Ok(())
}

/// SCHEMA-008: every atomic base type (integer, real, boolean, string,
/// uuid) is parsed correctly.
#[test]
fn schema_atomic_types_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let scalar = schema
        .tables
        .get("ScalarTypes")
        .context("missing ScalarTypes table")?;

    let expected: &[(&str, AtomicType)] = &[
        ("i", AtomicType::Integer),
        ("r", AtomicType::Real),
        ("b", AtomicType::Boolean),
        ("s", AtomicType::String),
        ("u", AtomicType::Uuid),
    ];

    for (column, expected_type) in expected {
        let col = scalar
            .columns
            .get(*column)
            .with_context(|| format!("missing column {column}"))?;
        let Type::Atomic(base) = &col.r#type else {
            return Err(support::error(format!(
                "expected atomic type for column {column}, got {:?}",
                col.r#type
            )));
        };
        let atomic = base.atomic_type();
        assert_eq!(
            atomic, expected_type,
            "column {column} expected {expected_type:?}, got {atomic:?}"
        );
    }

    Ok(())
}

/// SCHEMA-009: enum constraints are parsed.
#[test]
fn schema_enum_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let scalar = schema
        .tables
        .get("ScalarTypes")
        .context("missing ScalarTypes table")?;
    let enum_col = scalar
        .columns
        .get("enum_s")
        .context("missing enum_s column")?;

    let BaseType::Configured { r#enum, .. } = key_base_type(&enum_col.r#type) else {
        return Err(support::error(format!(
            "expected a configured atomic type with an enum constraint, got {:?}",
            enum_col.r#type
        )));
    };

    assert!(
        r#enum.is_some(),
        "expected enum_s to carry an enum constraint"
    );

    Ok(())
}

/// SCHEMA-010: min/max constraints are parsed for integer, real, and
/// string atomic types.
#[test]
fn schema_min_max_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let scalar = schema
        .tables
        .get("ScalarTypes")
        .context("missing ScalarTypes table")?;

    let limited_i = scalar
        .columns
        .get("limited_i")
        .context("missing limited_i column")?;
    let BaseType::Configured {
        min_integer,
        max_integer,
        ..
    } = key_base_type(&limited_i.r#type)
    else {
        return Err(support::error("expected configured integer type"));
    };
    assert_eq!(*min_integer, Some(0));
    assert_eq!(*max_integer, Some(10));

    let limited_r = scalar
        .columns
        .get("limited_r")
        .context("missing limited_r column")?;
    let BaseType::Configured {
        min_real, max_real, ..
    } = key_base_type(&limited_r.r#type)
    else {
        return Err(support::error("expected configured real type"));
    };
    assert_eq!(*min_real, Some(0.0));
    assert_eq!(*max_real, Some(10.0));

    let limited_s = scalar
        .columns
        .get("limited_s")
        .context("missing limited_s column")?;
    let BaseType::Configured {
        min_length,
        max_length,
        ..
    } = key_base_type(&limited_s.r#type)
    else {
        return Err(support::error("expected configured string type"));
    };
    assert_eq!(*min_length, Some(1));
    assert_eq!(*max_length, Some(8));

    Ok(())
}

/// SCHEMA-011: strong and weak `refTable`/`refType` are parsed.
#[test]
fn schema_refs_parsed() -> Result<()> {
    let mut tc = start_custom()?;
    let schema = tc.client.get_schema(RFC7047_DB)?;

    let strong_child = schema
        .tables
        .get("StrongChild")
        .context("missing StrongChild table")?;
    let strong_parent = strong_child
        .columns
        .get("parent")
        .context("missing parent column on StrongChild")?;
    let BaseType::Configured {
        ref_table,
        ref_type,
        ..
    } = key_base_type(&strong_parent.r#type)
    else {
        return Err(support::error("expected configured uuid type"));
    };
    assert_eq!(ref_table.as_deref(), Some("StrongParent"));
    // RFC 7047 defaults refType to "strong", and the real ovsdb-server
    // omits it on the wire in that case, so it parses as `None` rather
    // than `Some(RefType::Strong)`; either represents a strong reference.
    assert_ne!(*ref_type, Some(RefType::Weak));

    let weak_child = schema
        .tables
        .get("WeakChild")
        .context("missing WeakChild table")?;
    let weak_parent = weak_child
        .columns
        .get("parent")
        .context("missing parent column on WeakChild")?;
    let BaseType::Configured {
        ref_table,
        ref_type,
        ..
    } = key_base_type(&weak_parent.r#type)
    else {
        return Err(support::error("expected configured uuid type"));
    };
    assert_eq!(ref_table.as_deref(), Some("WeakParent"));
    assert_eq!(*ref_type, Some(RefType::Weak));

    Ok(())
}
