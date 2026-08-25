use crate::commands::error::Error;
use ovsdb::client::Connection;

pub struct Control<'a> {
    client: &'a mut Connection,
}

impl<'a> Control<'a> {
    pub const fn new(client: &'a mut Connection) -> Self {
        Self { client }
    }

    pub fn lock(&mut self, lock_id: &str) -> Result<bool, Error> {
        Ok(self.client.lock(lock_id)?)
    }

    pub fn steal(&mut self, lock_id: &str) -> Result<bool, Error> {
        Ok(self.client.steal(lock_id)?)
    }

    pub fn unlock(&mut self, lock_id: &str) -> Result<(), Error> {
        self.client.unlock(lock_id)?;
        Ok(())
    }

    pub fn wait_for_database(&mut self, database: &str, state: &str) -> Result<(), Error> {
        let want_present = matches!(state, "added" | "connected");
        let want_absent = state == "removed";
        if !want_present && !want_absent {
            return Err(Error::InvalidWaitState);
        }

        for _ in 0..60 {
            let dbs = self.client.list_dbs()?;
            let present = dbs.iter().any(|db| db == database);
            if (want_present && present) || (want_absent && !present) {
                return Ok(());
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        Err(Error::WaitTimedOut)
    }
}
