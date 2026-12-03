//! The files source and destination, served to a host that spawns them.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::serve::Served;
use nurt_connector::{destination_factory, source_factory};
use nurt_connector_reference::{FilesDestination, FilesSource};

fn main() -> ExitCode {
    Served::serve(|| {
        Served::new()
            .with_source(source_factory::<FilesSource>())
            .with_destination(destination_factory::<FilesDestination>())
    })
}
