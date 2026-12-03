//! The SQLite destination, served to a host that spawns it.

#![forbid(unsafe_code)]

use std::process::ExitCode;

fn main() -> ExitCode {
    nurt_connector::serve::<nurt_connector_reference::SqliteDestination>()
}
