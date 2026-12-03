//! The failing source, and a destination whose sessions never open, served as one connector
//! binary, for the tests of how each failure exits.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::serve::Served;
use nurt_connector::{
    BoxFuture, Capabilities, ConnectContext, ConnectorError, ConnectorId, ConnectorSpec,
    Destination, DestinationFactory, OpenContext, OpenedSession, destination_factory,
    source_factory,
};
use nurt_connector_reference::MemoryDestination;
use nurt_testkit::failing::FailingSource;

/// The memory destination under the failing connector's id, connecting and checking as it does,
/// and refusing every session, as a store that goes down after its check does.
struct Refused {
    spec: ConnectorSpec,
    inner: Box<dyn DestinationFactory>,
}

struct Refusing(Box<dyn Destination>);

impl Destination for Refusing {
    fn capabilities(&self) -> &Capabilities {
        self.0.capabilities()
    }

    fn check(&self) -> BoxFuture<'_, nurt_connector::Result<()>> {
        self.0.check()
    }

    fn open<'a>(
        &'a self,
        _context: &'a OpenContext,
    ) -> BoxFuture<'a, nurt_connector::Result<OpenedSession>> {
        Box::pin(async { Err(ConnectorError::internal("the store went down")) })
    }
}

impl DestinationFactory for Refused {
    fn spec(&self) -> &ConnectorSpec {
        &self.spec
    }

    fn connect(
        &self,
        config: serde_json::Value,
        context: ConnectContext,
    ) -> BoxFuture<'_, nurt_connector::Result<Box<dyn Destination>>> {
        Box::pin(async move {
            let connected = self.inner.connect(config, context).await?;
            Ok(Box::new(Refusing(connected)) as Box<dyn Destination>)
        })
    }
}

fn refused() -> Box<dyn DestinationFactory> {
    let inner = destination_factory::<MemoryDestination>();
    let id = ConnectorId::parse("sh.nurt.failing").expect("a valid id");
    let spec = ConnectorSpec {
        id,
        ..inner.spec().clone()
    };
    Box::new(Refused { spec, inner })
}

fn main() -> ExitCode {
    Served::serve(|| {
        Served::new()
            .with_source(source_factory::<FailingSource>())
            .with_destination(refused())
    })
}
