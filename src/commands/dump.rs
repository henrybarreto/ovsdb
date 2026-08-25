use crate::commands::error::Error;
use ovsdb::client::Connection;
use serde_json::Value;

pub struct Dump<'a> {
    client: &'a mut Connection,
}

impl<'a> Dump<'a> {
    pub const fn new(client: &'a mut Connection) -> Self {
        Self { client }
    }

    pub fn dump(&mut self, database: &str, tables: &[String]) -> Result<Value, Error> {
        Ok(self.client.dump(database, tables)?)
    }

    pub fn backup(&mut self, database: &str) -> Result<Value, Error> {
        Ok(self.client.backup(database)?)
    }

    pub fn restore(&mut self, database: &str, backup: &Value) -> Result<(), Error> {
        Ok(self.client.restore(database, backup)?)
    }
}
