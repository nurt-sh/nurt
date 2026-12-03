//! The reference memory source and SQLite destination, served as one connector binary, for the
//! tests that certify a spawned or listening connector: the SQLite store outlives each process,
//! and the destination reads back what it published.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::serve::Served;
use nurt_connector::{readable_destination_factory, source_factory};
use nurt_connector_reference::{MemorySource, SqliteDestination};

fn main() -> ExitCode {
    Served::serve(|| {
        Served::new()
            .with_source(source_factory::<MemorySource>())
            .with_destination(readable_destination_factory::<SqliteDestination>())
    })
}
