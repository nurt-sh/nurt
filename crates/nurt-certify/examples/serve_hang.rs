//! A connector whose destination never answers its configuration, as one dialing a store that
//! never answers does, for the tests of what bounds a certification.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::serve::Served;
use nurt_connector::{
    BoxFuture, ConnectContext, ConnectorSpec, Destination, DestinationFactory, destination_factory,
};
use nurt_connector_reference::MemoryDestination;

struct Hang(Box<dyn DestinationFactory>);

impl DestinationFactory for Hang {
    fn spec(&self) -> &ConnectorSpec {
        self.0.spec()
    }

    fn connect(
        &self,
        _config: serde_json::Value,
        _context: ConnectContext,
    ) -> BoxFuture<'_, nurt_connector::Result<Box<dyn Destination>>> {
        Box::pin(std::future::pending())
    }
}

fn main() -> ExitCode {
    Served::serve(|| {
        let hang = Hang(destination_factory::<MemoryDestination>());
        Served::new().with_destination(Box::new(hang))
    })
}
