use crate::commands::error::Error;
use ovsdb::client::ops::Ops;
use ovsdb::client::Connection;
use serde_json::Value;

pub struct Transact<'a> {
    client: &'a mut Connection,
}

impl<'a> Transact<'a> {
    pub const fn new(client: &'a mut Connection) -> Self {
        Self { client }
    }

    pub fn transact(&mut self, transaction: &str) -> Result<Value, Error> {
        let transaction: Value = serde_json::from_str(transaction)?;
        Ok(self.client.request("transact", &transaction)?)
    }

    pub fn query(&mut self, transaction: &str) -> Result<Value, Error> {
        let mut transaction: Value = serde_json::from_str(transaction)?;
        let arr = transaction
            .as_array_mut()
            .ok_or(Error::QueryTransactionMustBeArray)?;
        arr.push(Ops::abort());
        let reply = self.client.request("transact", &transaction)?;
        if let Some(arr) = reply.as_array() {
            let trimmed = match arr.split_last() {
                Some((_last, prefix)) => Value::Array(prefix.to_vec()),
                None => reply,
            };
            Ok(trimmed)
        } else {
            Ok(reply)
        }
    }
}
