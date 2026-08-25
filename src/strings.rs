/// Reject strings containing null bytes.
///
/// # Examples
///
/// ```rust
/// use ovsdb::strings::reject_null_bytes;
///
/// assert!(reject_null_bytes("tcp:127.0.0.1:6640").is_ok());
/// assert!(reject_null_bytes("bad\0value").is_err());
/// ```
///
/// # Errors
///
/// Returns `Err` when the string contains a null byte.
pub fn reject_null_bytes(val: &str) -> Result<(), &'static str> {
    if val.contains('\0') {
        Err("string value contains forbidden null byte")
    } else {
        Ok(())
    }
}

/// Check a string against RFC 7047's `<id>` grammar: `[a-zA-Z_][a-zA-Z0-9_]*`.
///
/// # Examples
///
/// ```rust
/// use ovsdb::strings::is_id;
///
/// assert!(is_id("row_0"));
/// assert!(is_id("_row"));
/// assert!(!is_id("0row"));
/// assert!(!is_id("bad name"));
/// assert!(!is_id(""));
/// ```
#[must_use]
pub fn is_id(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Check a string against RFC 4122 UUID text form: 36 bytes of hex digits
/// with hyphens at positions 8, 13, 18, and 23.
///
/// # Examples
///
/// ```rust
/// use ovsdb::strings::is_uuid_text;
///
/// assert!(is_uuid_text("550e8400-e29b-41d4-a716-446655440000"));
/// assert!(!is_uuid_text("not-a-uuid"));
/// ```
#[must_use]
pub fn is_uuid_text(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, ch) in bytes.iter().enumerate() {
        if matches!(idx, 8 | 13 | 18 | 23) {
            if *ch != b'-' {
                return false;
            }
        } else if !ch.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

/// Check whether a value has the `["uuid", <string>]` tagged-array shape
/// RFC 7047 uses to encode a `<uuid>` atom on the wire.
///
/// # Examples
///
/// ```rust
/// use ovsdb::strings::is_uuid_shape;
/// use serde_json::json;
///
/// assert!(is_uuid_shape(&json!(["uuid", "550e8400-e29b-41d4-a716-446655440000"])));
/// assert!(!is_uuid_shape(&json!(["set", []])));
/// ```
#[must_use]
pub fn is_uuid_shape(value: &serde_json::Value) -> bool {
    matches!(
        value.as_array(),
        Some(arr) if matches!(arr.first(), Some(serde_json::Value::String(tag)) if tag == "uuid")
            && matches!(arr.get(1), Some(serde_json::Value::String(_)))
    )
}
