//! The SQLite reference destination, served to a host that spawns it: the engine's integration
//! suite runs against it in a process of its own.

#![forbid(unsafe_code)]

use std::process::ExitCode;

fn main() -> ExitCode {
    nurt_connector::serve::<nurt_connector_reference::SqliteDestination>()
}
