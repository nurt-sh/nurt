use std::error::Error as _;

use nurt_connector::{ConnectorError, ConnectorErrorKind};

use super::received;
use crate::secrets::Redactions;

#[derive(Debug, thiserror::Error)]
#[error("error connecting to postgres://app:hunter2@db.internal/prod: refused\r\u{1b}[2J")]
struct Driver;

#[test]
fn an_error_is_kept_without_the_secrets_its_connector_was_sent_in_any_of_its_texts() {
    let redactions = Redactions::new();
    redactions.add("hunter2");
    let raised = ConnectorError::new(ConnectorErrorKind::Transient, "connecting with hunter2")
        .with_code("pg.hunter2")
        .with_source(Driver);
    let kept = received(&raised, &redactions);
    assert_eq!(kept.kind(), ConnectorErrorKind::Transient);
    assert_eq!(kept.to_string(), "connecting with ***");
    // A code is withheld whole: scrubbed, it would name another.
    assert_eq!(kept.code(), Some(nurt_connector::wire::INVALID_CODE));
    let cause = kept
        .source()
        .expect("the cause is kept, as text")
        .to_string();
    assert_eq!(
        cause,
        r"error connecting to postgres://app:***@db.internal/prod: refused\r\u{1b}[2J"
    );
    // The driver's own error, which could say it again, is not.
    assert!(
        kept.source()
            .expect("a cause")
            .downcast_ref::<Driver>()
            .is_none()
    );
}

#[test]
fn a_code_is_kept_whole_or_withheld_whole_and_never_rewritten() {
    use nurt_connector::wire::{HOST_CODES, INVALID_CODE};
    use nurt_connector::{CURSOR_UNISSUED, RETENTION_LOST, SCHEMA_CONFLICT};
    let redactions = Redactions::new();
    // Values no secret, which occur in codes: a user, a schema, a flag, a separator.
    for value in ["connector", "schema", "on", "lost", "_", "pg"] {
        redactions.add(value);
    }
    let codes = [RETENTION_LOST, CURSOR_UNISSUED, SCHEMA_CONFLICT];
    for code in codes.into_iter().chain(HOST_CODES.iter().copied()) {
        let raised =
            ConnectorError::new(ConnectorErrorKind::Transient, "it failed").with_code(code);
        assert_eq!(received(&raised, &redactions).code(), Some(code));
    }
    // A code of the connector's own that holds one says nothing of it.
    for code in ["pg.refused", "auth_failed"] {
        let raised = ConnectorError::new(ConnectorErrorKind::Auth, "it failed").with_code(code);
        assert_eq!(received(&raised, &redactions).code(), Some(INVALID_CODE));
    }
    let raised = ConnectorError::new(ConnectorErrorKind::Auth, "it failed").with_code("denied");
    assert_eq!(received(&raised, &redactions).code(), Some("denied"));
}

/// A destination whose session says, as it closes, the secret it was sent.
struct Telling;

/// A session that says the secret it was sent as it closes.
struct TellingSession;

impl nurt_connector::Destination for Telling {
    fn capabilities(&self) -> &nurt_connector::Capabilities {
        unreachable!("no test asks")
    }

    fn check(&self) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn open<'a>(
        &'a self,
        _context: &'a nurt_connector::OpenContext,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<nurt_connector::OpenedSession>> {
        Box::pin(async {
            Ok(nurt_connector::OpenedSession {
                session: Box::new(TellingSession),
                epoch: nurt_connector::Epoch(1),
                landed: None,
                state: Vec::new(),
                owned: Vec::new(),
            })
        })
    }
}

impl nurt_connector::DestinationSession for TellingSession {
    fn apply_schema<'a>(
        &'a mut self,
        _change: &'a nurt_connector::TableChange,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<()>> {
        unreachable!("no test asks")
    }

    fn writer<'a>(
        &'a mut self,
        _table: &'a nurt_connector::TableRef,
    ) -> nurt_connector::BoxFuture<
        'a,
        nurt_connector::Result<Box<dyn nurt_connector::DestinationWriter>>,
    > {
        unreachable!("no test asks")
    }

    fn commit<'a>(
        &'a mut self,
        _meta: &'a nurt_connector::CommitMeta,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<nurt_connector::Receipt>> {
        unreachable!("no test asks")
    }

    fn close(self: Box<Self>) -> nurt_connector::BoxFuture<'static, nurt_connector::Result<()>> {
        let told = ConnectorError::new(ConnectorErrorKind::Transient, "closing with hunter2");
        Box::pin(async move { Err(told) })
    }
}

/// A connector, as source and as destination, that carries seven calls at once and is never
/// called.
struct Carrying;

impl nurt_connector::Source for Carrying {
    fn check(&self) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        unreachable!("no test asks")
    }

    fn discover(
        &self,
    ) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<nurt_connector::Catalog>> {
        unreachable!("no test asks")
    }

    fn plan<'a>(
        &'a self,
        _stream: &'a nurt_connector::StreamName,
        _state: &'a nurt_connector::StreamState,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<nurt_connector::PartitionPlan>> {
        unreachable!("no test asks")
    }

    fn read(
        &self,
        _request: nurt_connector::ReadRequest,
        _sink: nurt_connector::PartitionSink,
    ) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        unreachable!("no test asks")
    }

    fn committed<'a>(
        &'a self,
        _stream: &'a nurt_connector::StreamName,
        _cursors: &'a [(nurt_connector::PartitionId, nurt_connector::Cursor)],
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<Vec<nurt_connector::PartitionId>>>
    {
        unreachable!("no test asks")
    }

    fn max_calls(&self) -> Option<std::num::NonZeroUsize> {
        std::num::NonZeroUsize::new(7)
    }
}

impl nurt_connector::Destination for Carrying {
    fn capabilities(&self) -> &nurt_connector::Capabilities {
        unreachable!("no test asks")
    }

    fn check(&self) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        unreachable!("no test asks")
    }

    fn open<'a>(
        &'a self,
        _context: &'a nurt_connector::OpenContext,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<nurt_connector::OpenedSession>> {
        unreachable!("no test asks")
    }

    fn max_calls(&self) -> Option<std::num::NonZeroUsize> {
        std::num::NonZeroUsize::new(7)
    }
}

#[test]
fn a_guarded_connector_carries_the_calls_its_connector_carries() {
    use nurt_connector::{Destination, Source};
    let carried = std::num::NonZeroUsize::new(7);
    let source = super::Guarded {
        inner: Box::new(Carrying) as Box<dyn Source>,
        redactions: Redactions::new(),
    };
    assert_eq!(source.max_calls(), carried);
    let destination = super::Guarded {
        inner: Box::new(Carrying) as Box<dyn Destination>,
        redactions: Redactions::new(),
    };
    assert_eq!(destination.max_calls(), carried);
}

#[tokio::test]
async fn a_session_a_guarded_destination_opens_is_guarded_too() {
    use nurt_connector::Destination as _;
    let redactions = Redactions::new();
    redactions.add("hunter2");
    let guarded = super::Guarded {
        inner: Box::new(Telling) as Box<dyn nurt_connector::Destination>,
        redactions,
    };
    let context = nurt_connector::OpenContext {
        pipeline: nurt_connector::PipelineId::parse("guarded").expect("a valid id"),
    };
    let opened = guarded.open(&context).await.expect("it opens");
    assert_eq!(opened.epoch, nurt_connector::Epoch(1));
    let closed = opened.session.close().await.expect_err("it fails");
    assert_eq!(closed.to_string(), "closing with ***");
}

/// A destination whose check panics as its function does.
struct Panicking(fn());

impl nurt_connector::Destination for Panicking {
    fn capabilities(&self) -> &nurt_connector::Capabilities {
        unreachable!("no test asks")
    }

    fn check(&self) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        Box::pin(async move {
            (self.0)();
            Ok(())
        })
    }

    fn open<'a>(
        &'a self,
        _context: &'a nurt_connector::OpenContext,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<nurt_connector::OpenedSession>> {
        unreachable!("no test asks")
    }
}

/// What the check of a guarded destination that `panics`, sent `hunter2`, unwinds with.
async fn unwound_with(panics: fn()) -> Box<dyn std::any::Any + Send> {
    use nurt_connector::Destination as _;
    let redactions = Redactions::new();
    redactions.add("hunter2");
    let guarded = super::Guarded {
        inner: Box::new(Panicking(panics)) as Box<dyn nurt_connector::Destination>,
        redactions,
    };
    let joined = tokio::spawn(async move { guarded.check().await }).await;
    joined.expect_err("the check panics").into_panic()
}

fn formatted() {
    let secret = String::from("hunter2");
    panic!("checking with {secret}");
}

fn literal() {
    panic!("checking with hunter2");
}

fn coded() {
    std::panic::panic_any(7_u8);
}

#[tokio::test]
async fn a_panic_unwinds_on_without_the_secrets_its_connector_was_sent() {
    for panics in [formatted as fn(), literal] {
        let payload = unwound_with(panics).await;
        let said = payload.downcast_ref::<String>().map(String::as_str);
        assert_eq!(said, Some("checking with ***"));
    }
    let payload = unwound_with(coded).await;
    assert_eq!(
        payload.downcast_ref::<u8>(),
        Some(&7),
        "a payload of no text is kept"
    );
}

/// A source written by hand whose check panics before it makes the future it answers with.
struct PanicsEagerly;

impl nurt_connector::Source for PanicsEagerly {
    fn check(&self) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        formatted();
        Box::pin(async { Ok(()) })
    }

    fn discover(
        &self,
    ) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<nurt_connector::Catalog>> {
        unreachable!("no test asks")
    }

    fn plan<'a>(
        &'a self,
        _stream: &'a nurt_connector::StreamName,
        _state: &'a nurt_connector::StreamState,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<nurt_connector::PartitionPlan>> {
        unreachable!("no test asks")
    }

    fn read(
        &self,
        _request: nurt_connector::ReadRequest,
        _sink: nurt_connector::PartitionSink,
    ) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        unreachable!("no test asks")
    }

    fn committed<'a>(
        &'a self,
        _stream: &'a nurt_connector::StreamName,
        _cursors: &'a [(nurt_connector::PartitionId, nurt_connector::Cursor)],
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<Vec<nurt_connector::PartitionId>>>
    {
        unreachable!("no test asks")
    }
}

#[tokio::test]
async fn a_panic_before_a_call_s_future_unwinds_on_scrubbed_too() {
    use nurt_connector::Source as _;
    let redactions = Redactions::new();
    redactions.add("hunter2");
    let guarded = super::Guarded {
        inner: Box::new(PanicsEagerly) as Box<dyn nurt_connector::Source>,
        redactions,
    };
    let joined = tokio::spawn(async move { guarded.check().await }).await;
    let payload = joined.expect_err("the check panics").into_panic();
    let said = payload.downcast_ref::<String>().map(String::as_str);
    assert_eq!(said, Some("checking with ***"));
}
