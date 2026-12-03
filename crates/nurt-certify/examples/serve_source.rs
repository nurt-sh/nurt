//! The reference generator, served as a connector binary that serves the source role alone.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::serve::Served;
use nurt_connector::source_factory;
use nurt_connector_reference::GeneratorSource;

fn main() -> ExitCode {
    Served::serve(|| Served::new().with_source(source_factory::<GeneratorSource>()))
}
