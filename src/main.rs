//! Command-line client for interacting with OVSDB servers.

mod cli;
mod commands;
mod run;

use cli::{parse, Command};
use commands::error::Error;
use ovsdb::client::Connection as Client;
use std::io::Write;
use std::process::ExitCode;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let mut stderr = std::io::stderr().lock();
            writeln!(stderr, "{err}").ok();
            ExitCode::from(1)
        }
    }
}

fn run() -> Result<(), Error> {
    let (command, pretty) = parse()?;
    match command {
        Command::Client {
            server,
            handler,
            tls,
        } => {
            let mut client = Client::connect(&server, tls.as_ref())?;
            run::handler(&mut client, *handler, pretty)?;
        }
    }

    Ok(())
}

impl From<cli::CliError> for Error {
    fn from(err: cli::CliError) -> Self {
        Self::Cli(err)
    }
}
