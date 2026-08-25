//! Command dispatch — maps `Handler` variants to the appropriate subcommand.

use crate::cli::Handler;
use crate::commands::convert::Convert;
use crate::commands::dump::Dump;
use crate::commands::error::Error;
use crate::commands::lock::Control;
use crate::commands::monitor::Monitor;
use crate::commands::output::{print_json, print_lines};
use crate::commands::schema::Schema;
use crate::commands::transact::Transact;
use ovsdb::client::Connection as Client;
use std::io::Write;

/// Routes a `Handler` to the matching subcommand.
pub fn handler(client: &mut Client, handler: Handler, pretty: bool) -> Result<(), Error> {
    match handler {
        Handler::ListDbs
        | Handler::GetSchema { .. }
        | Handler::GetSchemaVersion { .. }
        | Handler::GetSchemaCksum { .. }
        | Handler::ListTables { .. }
        | Handler::ListColumns { .. } => schema(client, handler, pretty),
        Handler::Transact { .. } | Handler::Query { .. } => transact(client, handler, pretty),
        Handler::Monitor { .. }
        | Handler::MonitorCond { .. }
        | Handler::MonitorCondSince { .. } => monitor(client, handler, pretty),
        Handler::Convert { .. } | Handler::NeedsConversion { .. } => {
            convert(client, handler, pretty)
        }
        Handler::Wait { .. }
        | Handler::Lock { .. }
        | Handler::Steal { .. }
        | Handler::Unlock { .. } => control(client, handler, pretty),
        Handler::Dump { .. } | Handler::Backup { .. } | Handler::Restore { .. } => {
            dump(client, handler, pretty)
        }
    }
}

/// Executes schema-related commands (list databases, tables, columns, etc.).
pub fn schema(client: &mut Client, handler: Handler, pretty: bool) -> Result<(), Error> {
    match handler {
        Handler::ListDbs => {
            let dbs = Schema::new(client).list_dbs()?;
            print_lines(&dbs);
        }
        Handler::GetSchema { database } => {
            let schema = Schema::new(client).get_schema(&database)?;
            print_json(&schema, pretty)?;
        }
        Handler::GetSchemaVersion { database } => {
            let version = Schema::new(client).get_schema_version(&database)?;
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout, "{version}")?;
        }
        Handler::GetSchemaCksum { database } => {
            let cksum = Schema::new(client).get_schema_cksum(&database)?;
            let mut stdout = std::io::stdout().lock();
            if let Some(cksum) = cksum {
                writeln!(stdout, "{cksum}")?;
            } else {
                writeln!(stdout)?;
            }
        }
        Handler::ListTables { database } => {
            let tables = Schema::new(client).list_tables(&database)?;
            let mut stdout = std::io::stdout().lock();
            for name in &tables {
                writeln!(stdout, "{name}")?;
            }
        }
        Handler::ListColumns { database, table } => {
            let columns = Schema::new(client).list_columns(&database, table.as_deref())?;
            let mut stdout = std::io::stdout().lock();
            for (table_name, col_name) in &columns {
                writeln!(stdout, "{table_name}\t{col_name}")?;
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Executes transact and query commands.
pub fn transact(client: &mut Client, handler: Handler, pretty: bool) -> Result<(), Error> {
    match handler {
        Handler::Transact { transaction } => {
            let result = Transact::new(client).transact(&transaction)?;
            print_json(&result, pretty)?;
        }
        Handler::Query { transaction } => {
            let result = Transact::new(client).query(&transaction)?;
            print_json(&result, pretty)?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Executes monitor commands and streams notifications.
pub fn monitor(client: &mut Client, handler: Handler, pretty: bool) -> Result<(), Error> {
    match handler {
        Handler::Monitor {
            database,
            table,
            columns,
        } => {
            let mut monitor = Monitor::new(client);
            let initial = monitor.monitor(&database, &table, &columns)?;
            print_json(&initial, pretty)?;
            stream(&mut monitor, pretty)?;
        }
        Handler::MonitorCond {
            database,
            condition,
            table,
            columns,
        } => {
            let mut monitor = Monitor::new(client);
            let initial = monitor.monitor_cond(&database, &condition, &table, &columns)?;
            print_json(&initial, pretty)?;
            stream(&mut monitor, pretty)?;
        }
        Handler::MonitorCondSince {
            database,
            last_id,
            condition,
            table,
            columns,
        } => {
            let mut monitor = Monitor::new(client);
            let initial = monitor.monitor_cond_since(
                &database,
                last_id.as_deref(),
                &condition,
                &table,
                &columns,
            )?;
            print_json(&initial, pretty)?;
            stream(&mut monitor, pretty)?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn stream(monitor: &mut Monitor, pretty: bool) -> Result<(), Error> {
    loop {
        let msg = monitor.next_notification()?;
        print_json(&msg, pretty)?;
    }
}

/// Executes convert and needs-conversion commands.
pub fn convert(client: &mut Client, handler: Handler, _pretty: bool) -> Result<(), Error> {
    match handler {
        Handler::Convert { schema } => {
            Convert::new(client).convert(&schema)?;
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout)?;
        }
        Handler::NeedsConversion { schema } => {
            let needs = Convert::new(client).needs_conversion(&schema)?;
            let mut stdout = std::io::stdout().lock();
            if needs {
                writeln!(stdout, "yes")?;
            } else {
                writeln!(stdout, "no")?;
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Executes dump, backup, and restore commands.
pub fn dump(client: &mut Client, handler: Handler, pretty: bool) -> Result<(), Error> {
    match handler {
        Handler::Dump { database, tables } => {
            let result = Dump::new(client).dump(&database, &tables)?;
            print_json(&result, pretty)?;
        }
        Handler::Backup { database } => {
            let result = Dump::new(client).backup(&database)?;
            print_json(&result, pretty)?;
        }
        Handler::Restore { database } => {
            let backup: serde_json::Value = serde_json::from_reader(std::io::stdin())?;
            Dump::new(client).restore(&database, &backup)?;
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout)?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Executes lock, steal, unlock, and wait commands.
pub fn control(client: &mut Client, handler: Handler, pretty: bool) -> Result<(), Error> {
    match handler {
        Handler::Lock { lock_id } => {
            let acquired = Control::new(client).lock(&lock_id)?;
            print_json(&acquired, pretty)?;
        }
        Handler::Steal { lock_id } => {
            let acquired = Control::new(client).steal(&lock_id)?;
            print_json(&acquired, pretty)?;
        }
        Handler::Unlock { lock_id } => {
            Control::new(client).unlock(&lock_id)?;
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout)?;
        }
        Handler::Wait { database, state } => {
            Control::new(client).wait_for_database(&database, &state)?;
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout)?;
        }
        _ => unreachable!(),
    }
    Ok(())
}
