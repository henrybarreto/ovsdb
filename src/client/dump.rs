//! `dump`/`backup`/`restore` helpers built on top of `select`/`insert`/
//! `delete`, mirroring `ovsdb-client`'s CLI commands of the same names.
//! None of this is RFC 7047 core - see the crate's compliance notes.

use super::ops::Ops;
use super::{error::Error, Connection};
use crate::model::DatabaseSchema;
use serde_json::{json, Map, Value};
use std::collections::HashMap;

impl Connection {
    /// Select every row of `tables` (all tables if empty), all columns.
    /// Returns `{table: [row, ...]}`.
    ///
    /// # Errors
    ///
    /// Returns an error if `database` or any named table doesn't exist, or
    /// the request fails.
    pub fn dump(&mut self, database: &str, tables: &[String]) -> Result<Value, Error> {
        let schema = self.get_schema(database)?;
        let table_names = resolve_tables(&schema, tables)?;
        let rows_by_table = self.select_all(database, &schema, &table_names, false)?;
        Ok(Value::Object(
            rows_by_table
                .into_iter()
                .map(|(table, rows)| (table, Value::Array(rows)))
                .collect(),
        ))
    }

    /// Select every persistent (non-ephemeral) column of every row in every
    /// table, keyed by each row's original `_uuid`, alongside the schema.
    /// This is what [`restore`](Self::restore) consumes.
    ///
    /// # Errors
    ///
    /// Returns an error if `database` doesn't exist or the request fails.
    pub fn backup(&mut self, database: &str) -> Result<Value, Error> {
        let schema = self.get_schema(database)?;
        let mut table_names: Vec<String> = schema.tables.keys().cloned().collect();
        table_names.sort();
        let rows_by_table = self.select_all(database, &schema, &table_names, true)?;

        let mut data = Map::new();
        for (table, rows) in rows_by_table {
            let mut by_uuid = Map::new();
            for row in rows {
                let uuid = row_uuid(&row)?;
                by_uuid.insert(uuid, row);
            }
            data.insert(table, Value::Object(by_uuid));
        }

        Ok(json!({"schema": schema, "data": Value::Object(data)}))
    }

    /// Wipe every table present in `backup` and re-insert its rows in a
    /// single transaction, following `ovsdb-client restore`'s algorithm:
    /// each row is inserted with a `uuid-name` derived from its original
    /// `_uuid` (the server always assigns a fresh real UUID on insert), and
    /// any column value referencing another backed-up row's original UUID
    /// is rewritten to a `named-uuid` reference so cross-table links stay
    /// consistent under the new UUIDs.
    ///
    /// # Errors
    ///
    /// Returns an error if `backup` isn't shaped like a
    /// [`backup`](Self::backup) result, or the request fails.
    pub fn restore(&mut self, database: &str, backup: &Value) -> Result<(), Error> {
        let obj = backup
            .as_object()
            .ok_or_else(|| Error::Validation("backup must be a JSON object".into()))?;
        let data = obj
            .get("data")
            .and_then(Value::as_object)
            .ok_or_else(|| Error::Validation("backup must contain a 'data' object".into()))?;
        if !obj.contains_key("schema") {
            return Err(Error::Validation(
                "backup must contain a 'schema' object".into(),
            ));
        }

        let names = name_map(data)?;
        let mut ops = vec![json!(database)];
        for (table, rows) in data {
            let rows = rows.as_object().ok_or_else(|| {
                Error::Validation(format!("table {table} data must be an object"))
            })?;
            ops.push(Ops::delete(table, &[]));
            for (uuid, row) in rows {
                let row = row.as_object().ok_or_else(|| {
                    Error::Validation(format!("row {uuid} in table {table} must be an object"))
                })?;
                let Some(name) = names.get(uuid) else {
                    continue;
                };
                let fields = remap_row(row, &names);
                ops.push(Ops::insert(table, Value::Object(fields), Some(name)));
            }
        }

        self.request("transact", &Value::Array(ops))?;
        Ok(())
    }

    fn select_all(
        &mut self,
        database: &str,
        schema: &DatabaseSchema,
        table_names: &[String],
        exclude_ephemeral: bool,
    ) -> Result<Vec<(String, Vec<Value>)>, Error> {
        let mut params = vec![json!(database)];
        for table in table_names {
            let table_schema = schema
                .tables
                .get(table)
                .ok_or_else(|| Error::Validation(format!("unknown table {table}")))?;
            let mut columns: Vec<String> = table_schema
                .columns
                .iter()
                .filter(|(_, col)| !exclude_ephemeral || !col.ephemeral.unwrap_or(false))
                .map(|(name, _)| name.clone())
                .collect();
            columns.sort();
            columns.insert(0, "_uuid".to_string());
            params.push(Ops::select(table, &[], Some(&columns)));
        }

        let result = self.request("transact", &Value::Array(params))?;
        let entries = result
            .as_array()
            .ok_or_else(|| Error::Validation("transact result must be an array".into()))?
            .clone();

        table_names
            .iter()
            .zip(entries)
            .map(|(table, entry)| {
                let rows = entry
                    .get("rows")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        Error::Validation(format!("select result for table {table} missing rows"))
                    })?
                    .clone();
                Ok((table.clone(), rows))
            })
            .collect()
    }
}

fn resolve_tables(schema: &DatabaseSchema, tables: &[String]) -> Result<Vec<String>, Error> {
    if tables.is_empty() {
        let mut names: Vec<String> = schema.tables.keys().cloned().collect();
        names.sort();
        return Ok(names);
    }
    for table in tables {
        if !schema.tables.contains_key(table) {
            return Err(Error::Validation(format!("unknown table {table}")));
        }
    }
    Ok(tables.to_vec())
}

fn row_uuid(row: &Value) -> Result<String, Error> {
    row.get("_uuid")
        .and_then(Value::as_array)
        .and_then(|uuid| uuid.get(1))
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| Error::Validation("row is missing a _uuid atom".into()))
}

/// A `uuid-name` must match `<id>` (`[a-zA-Z_][a-zA-Z0-9_]*`); a UUID's
/// hyphens don't, so prefix with a letter and swap them for underscores.
fn derived_name(uuid: &str) -> String {
    format!("row_{}", uuid.replace('-', "_"))
}

fn name_map(data: &Map<String, Value>) -> Result<HashMap<String, String>, Error> {
    let mut names = HashMap::new();
    for (table, rows) in data {
        let rows = rows
            .as_object()
            .ok_or_else(|| Error::Validation(format!("table {table} data must be an object")))?;
        for uuid in rows.keys() {
            names.insert(uuid.clone(), derived_name(uuid));
        }
    }
    Ok(names)
}

/// Copy a backed-up row's columns, dropping the implicit `_uuid`/
/// `_version` columns and remapping any UUID references to `named-uuid`s
/// for the transaction being built.
fn remap_row(row: &Map<String, Value>, names: &HashMap<String, String>) -> Map<String, Value> {
    row.iter()
        .filter(|(column, _)| *column != "_uuid" && *column != "_version")
        .map(|(column, value)| (column.clone(), remap_uuids(value, names)))
        .collect()
}

/// Rewrite any `["uuid", "<uuid>"]` atom (bare, or nested inside a `set` or
/// `map`) that references another backed-up row into a
/// `["named-uuid", <name>]` reference, leaving everything else as-is.
fn remap_uuids(value: &Value, names: &HashMap<String, String>) -> Value {
    let Some(arr) = value.as_array() else {
        return value.clone();
    };
    if let [tag, inner] = arr.as_slice() {
        if tag.as_str() == Some("uuid") {
            if let Some(name) = inner.as_str().and_then(|uuid| names.get(uuid)) {
                return json!(["named-uuid", name]);
            }
            return value.clone();
        }
    }
    Value::Array(
        arr.iter()
            .map(|element| remap_uuids(element, names))
            .collect(),
    )
}
