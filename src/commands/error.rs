use ovsdb::client::error as client_error;
use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};

/// Error type for CLI run operations.
#[derive(Debug)]
pub enum Error {
    /// A query transaction must be a JSON array.
    QueryTransactionMustBeArray,
    /// `monitor_cond_since` result shape was unexpected.
    MonitorCondSinceResultShape,
    /// Wait state must be `added`, `connected`, or `removed`.
    InvalidWaitState,
    /// Timed out waiting for a database state change.
    WaitTimedOut,
    /// An error from argument parsing.
    Cli(super::super::cli::CliError),
    /// An error from the OVSDB client.
    Client(client_error::Error),
    /// An I/O error.
    Io(std::io::Error),
    /// A JSON serialization/deserialization error.
    Json(serde_json::Error),
    /// A table was not found in the schema.
    MissingTable {
        /// The name of the missing table.
        table: String,
    },
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueryTransactionMustBeArray => {
                f.write_str("query transaction must be a JSON array")
            }
            Self::MonitorCondSinceResultShape => {
                f.write_str("monitor_cond_since result must be [found, last_id, table_updates]")
            }
            Self::InvalidWaitState => f.write_str("state must be added, connected, or removed"),
            Self::WaitTimedOut => f.write_str("timed out waiting for database state"),
            Self::Cli(err) => Display::fmt(err, f),
            Self::Client(err) => Display::fmt(err, f),
            Self::Io(err) => Display::fmt(err, f),
            Self::Json(err) => Display::fmt(err, f),
            Self::MissingTable { table } => write!(f, "table {table} not found"),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Cli(err) => Some(err),
            Self::Client(err) => Some(err),
            Self::Io(err) => Some(err),
            Self::Json(err) => Some(err),
            Self::QueryTransactionMustBeArray
            | Self::MonitorCondSinceResultShape
            | Self::InvalidWaitState
            | Self::WaitTimedOut
            | Self::MissingTable { .. } => None,
        }
    }
}

impl From<client_error::Error> for Error {
    fn from(err: client_error::Error) -> Self {
        Self::Client(err)
    }
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}
