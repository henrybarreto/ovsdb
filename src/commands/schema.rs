use crate::commands::error::Error;
use ovsdb::client::Connection;
use ovsdb::model::DatabaseSchema;

pub struct Schema<'a> {
    client: &'a mut Connection,
}

impl<'a> Schema<'a> {
    pub const fn new(client: &'a mut Connection) -> Self {
        Self { client }
    }

    pub fn list_dbs(&mut self) -> Result<Vec<String>, Error> {
        Ok(self.client.list_dbs()?)
    }

    pub fn get_schema(&mut self, database: &str) -> Result<DatabaseSchema, Error> {
        Ok(self.client.get_schema(database)?)
    }

    pub fn get_schema_version(&mut self, database: &str) -> Result<String, Error> {
        Ok(self.client.get_schema(database)?.version)
    }

    pub fn get_schema_cksum(&mut self, database: &str) -> Result<Option<String>, Error> {
        Ok(self.client.get_schema(database)?.cksum)
    }

    pub fn list_tables(&mut self, database: &str) -> Result<Vec<String>, Error> {
        let schema = self.client.get_schema(database)?;
        let mut names: Vec<String> = schema.tables.keys().cloned().collect();
        names.sort();
        Ok(names)
    }

    pub fn list_columns(
        &mut self,
        database: &str,
        table: Option<&str>,
    ) -> Result<Vec<(String, String)>, Error> {
        let schema = self.client.get_schema(database)?;
        let mut result = Vec::new();
        if let Some(table) = table {
            let t = schema
                .tables
                .get(table)
                .ok_or_else(|| Error::MissingTable {
                    table: table.to_string(),
                })?;
            let mut names: Vec<&String> = t.columns.keys().collect();
            names.sort();
            for name in names {
                result.push((table.to_string(), name.clone()));
            }
        } else {
            let mut table_names: Vec<&String> = schema.tables.keys().collect();
            table_names.sort();
            for table_name in table_names {
                let Some(t) = schema.tables.get(table_name) else {
                    continue;
                };
                let mut col_names: Vec<&String> = t.columns.keys().collect();
                col_names.sort();
                for col_name in col_names {
                    result.push((table_name.clone(), col_name.clone()));
                }
            }
        }
        Ok(result)
    }
}
