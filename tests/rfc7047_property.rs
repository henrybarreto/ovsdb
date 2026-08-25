#![allow(
    clippy::too_many_lines,
    missing_docs,
    dead_code,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::print_stderr,
    clippy::unused_async
)]

//! Property-based tests for RFC 7047 notation encode/decode and the
//! client's JSON-RPC response/notification decoders.
//!
//! These tests drive [`ovsdb::model::Datum`] (atom/set/map notation) and
//! [`ovsdb::client::rpc::Rpc::decode`] /
//! [`ovsdb::client::Connection::parse_notification_for_test`] (the RPC
//! decoding surfaces) with proptest-generated inputs to check both positive
//! round-trip properties and negative "never panics, rejects malformed
//! input" properties.

use ovsdb::client::rpc::Rpc;
use ovsdb::client::Connection;
use ovsdb::model::Datum;
use proptest::prelude::*;
use serde_json::{json, Value};

/// A strategy producing arbitrary atomic (non-collection) `Datum` values.
fn atom_datum_strategy() -> impl Strategy<Value = Datum> {
    prop_oneof![
        any::<i64>().prop_map(Datum::Integer),
        finite_f64().prop_map(Datum::Real),
        any::<bool>().prop_map(Datum::Boolean),
        no_null_string().prop_map(Datum::String),
        no_null_string().prop_map(Datum::Uuid),
        no_null_string().prop_map(Datum::NamedUuid),
    ]
}

/// A strategy producing finite, non-NaN `f64` values (OVSDB reals have no
/// concept of NaN/Infinity, and JSON cannot represent them either).
fn finite_f64() -> impl Strategy<Value = f64> {
    any::<f64>().prop_filter("finite reals only", |f| f.is_finite())
}

/// A strategy producing strings without embedded NUL bytes, since the
/// model's atom decoder rejects those.
fn no_null_string() -> impl Strategy<Value = String> {
    any::<String>().prop_map(|s| s.replace('\0', ""))
}

fn assert_real_eq(a: f64, b: f64) {
    // Real round trips through `serde_json::Value` are exact for finite
    // f64 (no precision loss), so plain bit-for-bit comparison is safe
    // here; `assert_eq!` on floats is denied by clippy, so compare bits.
    assert_eq!(
        a.to_bits(),
        b.to_bits(),
        "real datum did not round-trip exactly"
    );
}

fn assert_datum_eq(a: &Datum, b: &Datum) {
    match (a, b) {
        (Datum::Real(x), Datum::Real(y)) => assert_real_eq(*x, *y),
        (Datum::Set(xs), Datum::Set(ys)) => {
            assert_eq!(xs.len(), ys.len(), "set length mismatch");
            for (x, y) in xs.iter().zip(ys.iter()) {
                assert_datum_eq(x, y);
            }
        }
        (Datum::Map(xs), Datum::Map(ys)) => {
            assert_eq!(xs.len(), ys.len(), "map length mismatch");
            for ((xk, xv), (yk, yv)) in xs.iter().zip(ys.iter()) {
                assert_datum_eq(xk, yk);
                assert_datum_eq(xv, yv);
            }
        }
        _ => assert_eq!(a, b, "datum did not round-trip"),
    }
}

proptest! {
    /// PROP-001 (positive half): every atomic `Datum` encodes to OVSDB JSON
    /// notation and decodes back to an equal value.
    #[test]
    fn prop_atom_round_trip(datum in atom_datum_strategy()) {
        let expected = datum.clone();
        let encoded: Value = datum.into();
        // `return` here exits the closure `TestRunner::run` invokes (which
        // returns `TestCaseResult`), not this `{}` body block, so this is a
        // real early return rather than a panic-on-failure `.expect()`.
        let Ok(decoded) = Datum::try_from(encoded) else {
            return Err(TestCaseError::fail("valid atom must decode"));
        };
        assert_datum_eq(&expected, &decoded);
    }

    /// PROP-001 (negative half): malformed atom notation is rejected with
    /// `Err`, never panics.
    #[test]
    fn prop_invalid_atoms_rejected(bad in invalid_atom_strategy()) {
        let result = Datum::try_from(bad);
        prop_assert!(result.is_err());
    }

    /// PROP-002 (positive half): sets of atoms round-trip through OVSDB set
    /// notation.
    #[test]
    fn prop_set_round_trip(items in proptest::collection::vec(atom_datum_strategy(), 0..8)) {
        let datum = Datum::Set(items);
        let expected = datum.clone();
        let encoded: Value = datum.into();
        let Ok(decoded) = Datum::try_from(encoded) else {
            return Err(TestCaseError::fail("valid set must decode"));
        };
        assert_datum_eq(&expected, &decoded);
    }

    /// PROP-002 (negative half): malformed set notation is rejected with
    /// `Err`, never panics.
    #[test]
    fn prop_invalid_sets_rejected(bad in invalid_set_strategy()) {
        let result = Datum::try_from(bad);
        prop_assert!(result.is_err());
    }

    /// PROP-003 (positive half): key/value maps round-trip through OVSDB
    /// map notation.
    #[test]
    fn prop_map_round_trip(
        items in proptest::collection::vec(
            (atom_datum_strategy(), atom_datum_strategy()),
            0..8,
        )
    ) {
        let datum = Datum::Map(items);
        let expected = datum.clone();
        let encoded: Value = datum.into();
        let Ok(decoded) = Datum::try_from(encoded) else {
            return Err(TestCaseError::fail("valid map must decode"));
        };
        assert_datum_eq(&expected, &decoded);
    }

    /// PROP-003 (negative half): malformed map notation is rejected with
    /// `Err`, never panics.
    #[test]
    fn prop_invalid_maps_rejected(bad in invalid_map_strategy()) {
        let result = Datum::try_from(bad);
        prop_assert!(result.is_err());
    }

    /// PROP-004: `Rpc::decode` (the JSON-RPC response decoder) never
    /// panics, for arbitrary raw JSON shaped roughly like an RPC response,
    /// no matter what `Result` it returns.
    #[test]
    fn prop_response_decoder_never_panics(
        method in rpc_method_strategy(),
        params in arbitrary_json(3),
        resp in arbitrary_response_shape(),
    ) {
        // The lack of a panic (proptest fails the case on panic
        // automatically) is the property under test; the returned
        // `Result` is not asserted either way, since both `Ok` and `Err`
        // are legitimate outcomes for arbitrary/malformed input.
        let _ = Rpc::decode(&method, &params, resp);
    }

    /// PROP-005: the notification decoder (`update`, `locked`, `stolen`,
    /// `echo`) never panics on arbitrary JSON.
    #[test]
    fn prop_notification_decoder_never_panics(
        method in notification_method_strategy(),
        msg in arbitrary_notification_message(),
    ) {
        let _ = Connection::parse_notification_for_test(&method, &msg);
    }
}

// ---------------------------------------------------------------------
// Strategies for malformed / arbitrary input.
// ---------------------------------------------------------------------

/// JSON values that are not valid OVSDB atoms under [`Datum::try_from`]:
/// wrong-shaped tagged arrays, unrecognized tags, and strings with NUL
/// bytes. `Null` and bare JSON objects are also invalid atoms.
fn invalid_atom_strategy() -> impl Strategy<Value = Value> {
    prop_oneof![
        // Null is not a valid OVSDB atom.
        Just(Value::Null),
        // A bare JSON object is not a valid OVSDB atom.
        proptest::collection::hash_map(any::<String>(), any::<i64>(), 0..4).prop_map(|m| json!(m)),
        // Strings with an embedded NUL byte are rejected.
        any::<String>().prop_map(|s| json!(format!("{s}\0"))),
        // Tagged arrays with an unrecognized tag.
        (unrecognized_tag(), any::<i64>()).prop_map(|(tag, v)| json!([tag, v])),
        // uuid/named-uuid payload that isn't a string.
        proptest::sample::select(vec!["uuid", "named-uuid"])
            .prop_flat_map(|tag| any::<i64>().prop_map(move |n| json!([tag, n]))),
        // Arrays of the wrong arity to be a tagged value at all.
        proptest::collection::vec(any::<i64>(), 0..1).prop_map(|v| json!(v)),
        proptest::collection::vec(any::<i64>(), 3..6).prop_map(|v| json!(v)),
    ]
}

/// A tag string guaranteed not to collide with `uuid`, `named-uuid`,
/// `set`, or `map`.
fn unrecognized_tag() -> impl Strategy<Value = String> {
    "[a-z]{1,8}".prop_filter("must not be a real tag", |s| {
        !matches!(s.as_str(), "uuid" | "named-uuid" | "set" | "map")
    })
}

/// JSON values that are not valid OVSDB set notation.
fn invalid_set_strategy() -> impl Strategy<Value = Value> {
    prop_oneof![
        // `["set", <non-array>]`.
        any::<i64>().prop_map(|n| json!(["set", n])),
        // `["set", [...]]` with wrong arity (not a 2-element tagged array).
        Just(json!(["set"])),
        Just(json!(["set", [], "extra"])),
        // A set whose inner elements are themselves invalid atoms.
        invalid_atom_strategy().prop_map(|bad| json!(["set", [bad]])),
    ]
}

/// JSON values that are not valid OVSDB map notation.
fn invalid_map_strategy() -> impl Strategy<Value = Value> {
    prop_oneof![
        // `["map", <non-array>]`.
        any::<i64>().prop_map(|n| json!(["map", n])),
        // `["map", [...]]` with wrong arity.
        Just(json!(["map"])),
        Just(json!(["map", [], "extra"])),
        // Map entries that are not 2-element arrays (odd-length pairs).
        proptest::collection::vec(any::<i64>(), 1..2).prop_map(|pair| json!(["map", [pair]])),
        proptest::collection::vec(any::<i64>(), 3..4).prop_map(|pair| json!(["map", [pair]])),
        // A map entry that isn't an array at all.
        any::<i64>().prop_map(|n| json!(["map", [n]])),
        // A JSON object used in place of `["map", [...]]` decodes as a
        // bare (invalid) atom, not as map notation.
        proptest::collection::hash_map(any::<String>(), any::<i64>(), 1..4).prop_map(|m| json!(m)),
    ]
}

/// RPC methods recognized by `Rpc::decode`'s response-shape validation.
fn rpc_method_strategy() -> impl Strategy<Value = String> {
    proptest::sample::select(vec![
        "list_dbs",
        "get_schema",
        "transact",
        "monitor",
        "monitor_cond",
        "monitor_cancel",
        "lock",
        "steal",
        "unlock",
        "echo",
        "totally_unknown_method",
    ])
    .prop_map(String::from)
}

/// RPC methods recognized by the notification decoder.
fn notification_method_strategy() -> impl Strategy<Value = String> {
    proptest::sample::select(vec![
        "update", "update2", "update3", "locked", "stolen", "echo", "unknown",
    ])
    .prop_map(String::from)
}

/// A small recursive JSON value generator, bounded by `depth`, used to
/// build arbitrary `params`/`result` payloads.
fn arbitrary_json(depth: u32) -> BoxedStrategy<Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(|n| json!(n)),
        finite_f64().prop_map(|f| json!(f)),
        any::<String>().prop_map(Value::String),
    ];
    if depth == 0 {
        leaf.boxed()
    } else {
        leaf.prop_recursive(depth, 16, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
                proptest::collection::hash_map(any::<String>(), inner, 0..4).prop_map(|m| json!(m)),
            ]
        })
        .boxed()
    }
}

/// Arbitrary shapes for a raw JSON-RPC response object passed to
/// `Rpc::decode`: sometimes a well-formed envelope, sometimes not an
/// object at all, sometimes missing required fields.
fn arbitrary_response_shape() -> BoxedStrategy<Value> {
    prop_oneof![
        // Not even an object.
        arbitrary_json(2),
        // An object with an arbitrary, possibly-missing set of the
        // `id`/`error`/`result` fields and arbitrary payloads.
        (
            proptest::option::of(any::<i64>()),
            proptest::option::of(arbitrary_json(2)),
            proptest::option::of(arbitrary_json(2)),
        )
            .prop_map(|(id, error, result)| {
                let mut obj = serde_json::Map::new();
                if let Some(id) = id {
                    obj.insert("id".to_string(), json!(id));
                }
                if let Some(error) = error {
                    obj.insert("error".to_string(), error);
                }
                if let Some(result) = result {
                    obj.insert("result".to_string(), result);
                }
                Value::Object(obj)
            }),
    ]
    .boxed()
}

/// Arbitrary shapes for a raw notification message: an object with a
/// `params` field of arbitrary shape, or not even an object.
fn arbitrary_notification_message() -> BoxedStrategy<Value> {
    prop_oneof![
        arbitrary_json(2),
        proptest::option::of(arbitrary_json(2)).prop_map(|params| {
            let mut obj = serde_json::Map::new();
            if let Some(params) = params {
                obj.insert("params".to_string(), params);
            }
            Value::Object(obj)
        }),
    ]
    .boxed()
}
