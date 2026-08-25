use crate::commands::error::Error;
use ovsdb::client::Connection;
use ovsdb::client::Notification;
use ovsdb::client::TableUpdates;
use serde_json::{json, Value};
use std::collections::HashMap;

pub struct Monitor<'a> {
    client: &'a mut Connection,
}

impl<'a> Monitor<'a> {
    pub const fn new(client: &'a mut Connection) -> Self {
        Self { client }
    }

    pub fn monitor(
        &mut self,
        database: &str,
        table: &str,
        columns: &[String],
    ) -> Result<TableUpdates, Error> {
        self.monitor_table(database, table, columns)
    }

    pub fn monitor_cond(
        &mut self,
        database: &str,
        condition: &str,
        table: &str,
        columns: &[String],
    ) -> Result<TableUpdates, Error> {
        self.monitor_table_conditional(database, table, columns, condition, None)
    }

    pub fn monitor_cond_since(
        &mut self,
        database: &str,
        last_id: Option<&str>,
        condition: &str,
        table: &str,
        columns: &[String],
    ) -> Result<TableUpdates, Error> {
        self.monitor_table_conditional(database, table, columns, condition, last_id)
    }

    pub fn next_notification(&mut self) -> Result<Notification, Error> {
        Ok(self.client.poll_notification()?)
    }

    fn monitor_table(
        &mut self,
        database: &str,
        table: &str,
        columns: &[String],
    ) -> Result<TableUpdates, Error> {
        let monitor_id = format!("monitor-{}", self.client.next_id());
        let mut requests = HashMap::new();
        requests.insert(
            table.to_string(),
            json!([Self::monitor_entry(columns, None)]),
        );
        Ok(self
            .client
            .monitor(database, &json!(monitor_id), &requests)?)
    }

    fn monitor_table_conditional(
        &mut self,
        database: &str,
        table: &str,
        columns: &[String],
        condition: &str,
        last_id: Option<&str>,
    ) -> Result<TableUpdates, Error> {
        let monitor_id = format!("monitor-{}", self.client.next_id());
        let where_clause: Value = serde_json::from_str(condition)?;
        let mut requests = HashMap::new();
        requests.insert(
            table.to_string(),
            json!([Self::monitor_entry(columns, Some(where_clause))]),
        );

        let result = if let Some(last_id) = last_id {
            self.client.request(
                "monitor_cond_since",
                &json!([database, monitor_id, requests, last_id]),
            )?
        } else {
            self.client
                .request("monitor_cond", &json!([database, monitor_id, requests]))?
        };
        Self::decode_conditional_monitor_result(result)
    }

    fn monitor_entry(columns: &[String], where_clause: Option<Value>) -> Value {
        let mut entry = serde_json::Map::new();
        // RFC 7047 4.1.5: omitting "columns" monitors all columns except
        // "_uuid", so an empty column list must omit the key rather than send
        // an empty array (which would monitor nothing).
        if !columns.is_empty() {
            entry.insert("columns".to_string(), json!(columns));
        }
        if let Some(where_clause) = where_clause {
            entry.insert("where".to_string(), where_clause);
        }
        entry.insert(
            "select".to_string(),
            json!({
                "initial": true,
                "insert": true,
                "delete": true,
                "modify": true
            }),
        );
        Value::Object(entry)
    }

    fn decode_conditional_monitor_result(value: Value) -> Result<TableUpdates, Error> {
        let updates_value = if let Some(arr) = value.as_array() {
            arr.get(2)
                .cloned()
                .ok_or(Error::MonitorCondSinceResultShape)?
        } else {
            value
        };
        // monitor_cond_since replies [false, <last-id>, <table-updates>]. When
        // the given last_id is not in the server's transaction history,
        // ovsdb-server sends a full initial table snapshot rather than null,
        // so this guard is unreachable against a real ovsdb-server; it is
        // kept as defense in depth for non-OVS implementations.
        if updates_value.is_null() {
            return Ok(TableUpdates::default());
        }
        Ok(Connection::parse_table_updates2(&updates_value)?)
    }
}
