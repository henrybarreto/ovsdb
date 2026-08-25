use serde_json::{json, Value};

/// A `<function>` value from RFC 7047 §5.1, used inside a `<condition>`
/// 3-tuple to compare a column's value against a constant.
///
/// This is the Rust equivalent of the reference C client's
/// `enum ovsdb_function` (`lib/ovsdb-condition.h`), which the same eight
/// wire strings map to via `ovsdb_function_from_string`/`_to_string`
/// (`lib/ovsdb-condition.c`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Function {
    /// `==`: the column's value equals the given value.
    Equals,
    /// `!=`: the column's value does not equal the given value.
    NotEquals,
    /// `includes`: the column's value (a set or map) includes the given value.
    Includes,
    /// `excludes`: the column's value (a set or map) excludes the given value.
    Excludes,
    /// `<`: the column's value is less than the given value.
    LessThan,
    /// `<=`: the column's value is less than or equal to the given value.
    LessThanOrEqual,
    /// `>`: the column's value is greater than the given value.
    GreaterThan,
    /// `>=`: the column's value is greater than or equal to the given value.
    GreaterThanOrEqual,
}

impl Function {
    /// The RFC 7047 wire string for this function.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ovsdb::client::condition::Function;
    ///
    /// assert_eq!(Function::Equals.as_str(), "==");
    /// assert_eq!(Function::Includes.as_str(), "includes");
    /// ```
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Equals => "==",
            Self::NotEquals => "!=",
            Self::Includes => "includes",
            Self::Excludes => "excludes",
            Self::LessThan => "<",
            Self::LessThanOrEqual => "<=",
            Self::GreaterThan => ">",
            Self::GreaterThanOrEqual => ">=",
        }
    }
}

/// A single `<condition>` 3-tuple builder (RFC 7047 §5.1).
///
/// This is the Rust equivalent of the reference C client's
/// `ovsdb_idl_condition_add_clause` (`lib/ovsdb-idl.c`) plus
/// `ovsdb_function_from_string`/`_to_string` (`lib/ovsdb-condition.c`).
///
/// A `<condition>` is `[<column>, <function>, <value>]`; a `"where"` array
/// (used by transact ops and `monitor_cond`/`monitor_cond_change`) is a
/// list of these, `AND`ed together.
///
/// # Examples
///
/// ```rust
/// use ovsdb::client::condition::{Condition, Function};
/// use serde_json::json;
///
/// let clause = Condition::new("name", Function::Equals, json!("br0"));
/// assert_eq!(clause.to_json(), json!(["name", "==", "br0"]));
/// ```
#[derive(Debug, Clone)]
pub struct Condition {
    column: String,
    function: Function,
    value: Value,
}

impl Condition {
    /// Build a condition comparing `column` against `value` using `function`.
    pub fn new(column: impl Into<String>, function: Function, value: Value) -> Self {
        Self {
            column: column.into(),
            function,
            value,
        }
    }

    /// Encode this condition as the RFC 7047 `<condition>` 3-tuple.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!([self.column, self.function.as_str(), self.value])
    }
}

/// Build a `"where"` array (a list of `AND`ed `<condition>` tuples) from a
/// slice of [`Condition`]s, for use in a transact op or a
/// `monitor_cond`/`monitor_cond_change` request.
///
/// # Examples
///
/// ```rust
/// use ovsdb::client::condition::{where_clause, Condition, Function};
/// use serde_json::json;
///
/// let clauses = [Condition::new("name", Function::Equals, json!("br0"))];
/// assert_eq!(where_clause(&clauses), json!([["name", "==", "br0"]]));
/// ```
#[must_use]
pub fn where_clause(conditions: &[Condition]) -> Value {
    Value::Array(conditions.iter().map(Condition::to_json).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn function_as_str_covers_all_variants() {
        for (function, expected) in [
            (Function::Equals, "=="),
            (Function::NotEquals, "!="),
            (Function::Includes, "includes"),
            (Function::Excludes, "excludes"),
            (Function::LessThan, "<"),
            (Function::LessThanOrEqual, "<="),
            (Function::GreaterThan, ">"),
            (Function::GreaterThanOrEqual, ">="),
        ] {
            assert_eq!(function.as_str(), expected);
        }
    }

    #[test]
    fn where_clause_builds_conjunction() {
        let clauses = [
            Condition::new("name", Function::Equals, json!("br0")),
            Condition::new("i", Function::GreaterThan, json!(0)),
        ];
        assert_eq!(
            where_clause(&clauses),
            json!([["name", "==", "br0"], ["i", ">", 0]])
        );
    }
}
