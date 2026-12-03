//! The generator reference source, served to a host that spawns it: the engine's integration
//! suite reads from it in a process of its own.

#![forbid(unsafe_code)]

use std::process::ExitCode;

fn main() -> ExitCode {
    nurt_connector::serve::<nurt_connector_reference::GeneratorSource>()
}
