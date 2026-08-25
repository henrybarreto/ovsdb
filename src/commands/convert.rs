use crate::commands::error::Error;
use ovsdb::client::Connection;
use ovsdb::model::DatabaseSchema;
use serde_json::Value;

pub struct Convert<'a> {
    client: &'a mut Connection,
}

impl<'a> Convert<'a> {
    pub const fn new(client: &'a mut Connection) -> Self {
        Self { client }
    }

    pub fn convert(&mut self, schema_path: &str) -> Result<(), Error> {
        let local_schema: DatabaseSchema =
            serde_json::from_value(Self::load_schema_file(schema_path)?)?;
        self.client.convert(&local_schema.name, &local_schema)?;
        Ok(())
    }

    pub fn needs_conversion(&mut self, schema_path: &str) -> Result<bool, Error> {
        let local_schema: DatabaseSchema =
            serde_json::from_value(Self::load_schema_file(schema_path)?)?;
        let remote_schema = self.client.get_schema(&local_schema.name)?;
        let needs = remote_schema.version != local_schema.version
            || remote_schema.cksum != local_schema.cksum;
        Ok(needs)
    }

    fn load_schema_file(path: &str) -> Result<Value, Error> {
        let data = std::fs::read_to_string(path)?;
        Ok(serde_json::from_str(&data)?)
    }
}
