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
        .with_hint("rotate hunter2\r\u{1b}[2J")
        .with_source(Driver);
    let kept = received(&raised, &redactions);
    assert_eq!(kept.kind(), ConnectorErrorKind::Transient);
    assert_eq!(kept.to_string(), "connecting with ***");
    assert_eq!(kept.hint(), Some(r"rotate ***\r\u{1b}[2J"));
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
    let source = super::Guarded::new(Box::new(Carrying) as Box<dyn Source>, Redactions::new());
    assert_eq!(source.max_calls(), carried);
    let destination = super::Guarded::new(
        Box::new(Carrying) as Box<dyn Destination>,
        Redactions::new(),
    );
    assert_eq!(destination.max_calls(), carried);
}

#[tokio::test]
async fn a_session_a_guarded_destination_opens_is_guarded_too() {
    use nurt_connector::Destination as _;
    let redactions = Redactions::new();
    redactions.add("hunter2");
    let guarded = super::Guarded::new(
        Box::new(Telling) as Box<dyn nurt_connector::Destination>,
        redactions,
    );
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
    let guarded = super::Guarded::new(
        Box::new(Panicking(panics)) as Box<dyn nurt_connector::Destination>,
        redactions,
    );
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
        assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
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
    let guarded = super::Guarded::new(
        Box::new(PanicsEagerly) as Box<dyn nurt_connector::Source>,
        redactions,
    );
    let joined = tokio::spawn(async move { guarded.check().await }).await;
    let payload = joined.expect_err("the check panics").into_panic();
    assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
}

/// Held by the test whose hook is installed: the panic hook is the process's, so the tests that
/// read it take turns at it.
static TURN: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

std::thread_local! {
    /// Whether this thread is in [`panicked`], whose panics the hook of this thread's test records.
    static RAISING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A panic as the hook installed before the guard's was shown it: its text, and where it was
/// raised.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
    text: Option<String>,
    file: String,
    line: u32,
    column: u32,
}

impl Seen {
    /// Where it was raised, as a panic's location is shown.
    fn at(&self) -> String {
        format!("{}:{}:{}", self.file, self.line, self.column)
    }
}

/// A process's panic hook.
type Hook = Box<dyn Fn(&std::panic::PanicHookInfo<'_>) + Send + Sync + 'static>;

/// The panics that reached the hook installed before the guard's, while a test has its turn;
/// dropped, it installs again the hook its test replaced, so tests run in one process do not
/// pile up hooks.
struct Hooked {
    seen: std::sync::Arc<parking_lot::Mutex<Vec<Seen>>>,
    /// The hook installed before, which the test's own calls on.
    before: Option<std::sync::Arc<Hook>>,
    _turn: parking_lot::MutexGuard<'static, ()>,
}

impl Drop for Hooked {
    fn drop(&mut self) {
        // The thread of a test that failed panics, and cannot change the hook.
        let Some(before) = self.before.take().filter(|_| !std::thread::panicking()) else {
            return;
        };
        // The test's own hook holds the other handle on the hook before.
        drop(std::panic::take_hook());
        let before = std::sync::Arc::try_unwrap(before)
            .unwrap_or_else(|before| Box::new(move |info| before(info)));
        std::panic::set_hook(before);
    }
}

impl Hooked {
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().clone()
    }

    /// The text of each panic it recorded, and the file it was raised in.
    fn placed(&self) -> Vec<(Option<String>, String)> {
        let seen = self.seen().into_iter();
        seen.map(|seen| (seen.text, seen.file)).collect()
    }
}

/// Records the panics `recorded` holds for, asked on the thread that panics, with what the
/// guard holds back held back from it, as the hook a guarded call's first poll wraps does; any
/// other, a failed assertion's or another test's, goes to the hook installed before.
fn hooked(recorded: impl Fn() -> bool + Send + Sync + 'static) -> Hooked {
    // The hook is wrapped once, on whichever thread polls a guarded call first: that is over
    // before this test takes the hook, so the two cannot each take it and one lose the other's.
    nurt_wire::quiet_panics(super::held_back);
    let turn = TURN.lock();
    let seen = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let recording = std::sync::Arc::clone(&seen);
    let before = std::sync::Arc::new(std::panic::take_hook());
    let calling = std::sync::Arc::clone(&before);
    std::panic::set_hook(Box::new(move |info| {
        if super::held_back(info) {
            return;
        }
        if recorded() {
            let at = info.location().expect("a panic says where it was raised");
            recording.lock().push(Seen {
                text: info.payload_as_str().map(str::to_owned),
                file: at.file().to_owned(),
                line: at.line(),
                column: at.column(),
            });
        } else {
            calling(info);
        }
    }));
    Hooked {
        seen,
        before: Some(before),
        _turn: turn,
    }
}

/// Records the panics the calling thread raises in [`panicked`].
fn hooked_mine() -> Hooked {
    let mine = std::thread::current().id();
    hooked(move || std::thread::current().id() == mine && RAISING.get())
}

fn sent(secrets: &[&str]) -> Redactions {
    let redactions = Redactions::new();
    for secret in secrets {
        redactions.add(secret);
    }
    redactions
}

/// Polls `call` on this thread until it ends, and answers what it panicked with.
fn panicked(call: impl Future) -> Box<dyn std::any::Any + Send> {
    let mut call = std::pin::pin!(call);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    raised_by(|| while call.as_mut().poll(&mut context).is_pending() {})
}

/// What `call`, run on this thread, panics with.
fn raised_by(call: impl FnOnce()) -> Box<dyn std::any::Any + Send> {
    RAISING.set(true);
    let raised = std::panic::catch_unwind(std::panic::AssertUnwindSafe(call));
    RAISING.set(false);
    raised.expect_err("the call panics")
}

/// A call that panics as `panics` does when it is first polled, as a connector's connect may.
fn raising(panics: fn()) -> impl Future<Output = ()> {
    std::future::poll_fn(move |_| {
        panics();
        std::task::Poll::Ready(())
    })
}

/// The check of a guarded destination that `panics`, sent `hunter2`.
fn checked(panics: fn()) -> impl Future<Output = nurt_connector::Result<()>> {
    use nurt_connector::Destination as _;
    let guarded = super::Guarded::new(
        Box::new(Panicking(panics)) as Box<dyn nurt_connector::Destination>,
        sent(&["hunter2"]),
    );
    async move { guarded.check().await }
}

fn text(payload: &(dyn std::any::Any + Send)) -> Option<&str> {
    super::said(payload)
}

/// What a panic the guard scrubbed and raised again says, before where it says the panic was
/// raised, which is in this file, where these tests' connectors raise theirs.
fn scrubbed(text: Option<&str>) -> Option<&str> {
    let (said, at) = text?.rsplit_once(" (panicked at ")?;
    assert!(at.starts_with(file!()), "{at}");
    Some(said)
}

/// The texts of the panics `hooked` recorded.
fn texts(hooked: &Hooked) -> Vec<Option<String>> {
    hooked.seen().into_iter().map(|seen| seen.text).collect()
}

fn plain() {
    panic!("checking alone");
}

fn sworn() {
    let (inner, outer) = (String::from("hunter2"), String::from("swordfish"));
    panic!("checking with {inner} and {outer}");
}

fn sworn_outside() {
    panic!("checking with swordfish");
}

#[test]
fn a_guarded_panic_saying_a_secret_reaches_the_hook_installed_before_only_scrubbed() {
    let hooked = hooked_mine();
    for panics in [formatted as fn(), literal] {
        // The registry polls a connector's connect so, and a guarded connector each call.
        let connected = panicked(super::unwound(raising(panics), &sent(&["hunter2"])));
        let called = panicked(checked(panics));
        for payload in [connected, called] {
            assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
        }
    }
    let seen = hooked.seen();
    let texts: Vec<Option<&str>> = seen
        .iter()
        .map(|seen| scrubbed(seen.text.as_deref()))
        .collect();
    assert_eq!(texts, [Some("checking with ***"); 4], "{seen:?}");
}

#[test]
fn a_guarded_panic_saying_no_secret_reaches_the_hook_installed_before_as_it_was_raised() {
    let hooked = hooked_mine();
    let connected = panicked(super::unwound(raising(plain), &sent(&["hunter2"])));
    let called = panicked(checked(plain));
    for payload in [connected, called] {
        assert_eq!(text(payload.as_ref()), Some("checking alone"));
    }
    let coded = panicked(checked(coded));
    assert_eq!(coded.downcast_ref::<u8>(), Some(&7));
    let raised = |text: Option<&str>| (text.map(str::to_owned), file!().to_owned());
    let alone = raised(Some("checking alone"));
    assert_eq!(hooked.placed(), [alone.clone(), alone, raised(None)]);
}

#[test]
fn a_panic_outside_a_guarded_poll_reaches_the_hook_installed_before_as_it_was_raised() {
    let hooked = hooked_mine();
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let hunter2 = sent(&["hunter2"]);
    let mut waiting = std::pin::pin!(super::unwound(std::future::pending::<()>(), &hunter2));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    drop(panicked(raising(formatted)));
    drop(panicked(super::unwound(
        raising(formatted),
        &sent(&["hunter2"]),
    )));
    drop(panicked(raising(formatted)));
    let seen = <[Option<String>; 3]>::try_from(texts(&hooked));
    let [before, guarded, after] = seen.expect("each panic reaches the hook once");
    let raw = Some("checking with hunter2".to_owned());
    assert_eq!((before, after), (raw.clone(), raw));
    assert_eq!(scrubbed(guarded.as_deref()), Some("checking with ***"));
}

#[test]
fn a_panic_on_another_thread_reaches_the_hook_as_it_was_raised_while_a_call_is_guarded() {
    const OTHER: &str = "another thread, panicking while a guarded call is polled";
    let hooked = hooked(|| std::thread::current().name() == Some(OTHER));
    let call = std::future::poll_fn(|_| {
        let other = std::thread::Builder::new().name(OTHER.to_owned());
        let other = other.spawn(formatted).expect("the thread starts");
        assert!(other.join().is_err());
        std::task::Poll::Ready(())
    });
    let hunter2 = sent(&["hunter2"]);
    let mut call = std::pin::pin!(super::unwound(call, &hunter2));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_ready());
    assert_eq!(texts(&hooked), [Some("checking with hunter2".to_owned())]);
}

#[test]
fn a_panic_of_nested_guarded_calls_reaches_the_hook_scrubbed_of_what_each_was_sent() {
    let hooked = hooked_mine();
    let (inner, outer) = (sent(&["hunter2"]), sent(&["swordfish"]));
    let nested = |panics| super::unwound(super::unwound(raising(panics), &inner), &outer);
    let both = panicked(nested(sworn));
    assert_eq!(
        scrubbed(text(both.as_ref())),
        Some("checking with *** and ***")
    );
    let outer = panicked(nested(sworn_outside));
    assert_eq!(scrubbed(text(outer.as_ref())), Some("checking with ***"));
    let seen = texts(&hooked);
    let said: Vec<Option<&str>> = seen.iter().map(|text| scrubbed(text.as_deref())).collect();
    assert_eq!(
        said,
        [Some("checking with *** and ***"), Some("checking with ***")]
    );
}

#[test]
fn a_withheld_panic_is_raised_again_at_the_guard_saying_where_it_was_raised() {
    let hooked = hooked_mine();
    // Raised outside a guarded poll, the panic reaches the hook where it was raised.
    drop(panicked(raising(formatted)));
    let payload = panicked(super::unwound(raising(formatted), &sent(&["hunter2"])));
    let seen = <[Seen; 2]>::try_from(hooked.seen());
    let [raised, again] = seen.expect("each panic reaches the hook once");
    let said = format!("checking with *** (panicked at {})", raised.at());
    assert_eq!(text(payload.as_ref()), Some(said.as_str()));
    assert_eq!(again.text, Some(said));
    let guard = std::path::Path::new(file!())
        .parent()
        .expect("the guard's directory");
    assert_eq!(
        std::path::Path::new(&again.file),
        guard.with_extension("rs")
    );
}

#[test]
fn where_a_panic_raised_again_says_it_was_raised_holds_no_secret() {
    let hooked = hooked_mine();
    // A short value may name a part of a path too, as a crate's name does.
    let sent = sent(&["hunter2", "nurt-host"]);
    let payload = panicked(super::unwound(raising(formatted), &sent));
    let at = file!().replacen("nurt-host", "***", 1);
    let said = text(payload.as_ref()).expect("a text");
    assert!(
        said.starts_with(&format!("checking with *** (panicked at {at}:")),
        "{said}"
    );
    assert_eq!(texts(&hooked), [Some(said.to_owned())]);
}

#[test]
fn another_text_where_a_withheld_one_lay_says_no_place_it_was_raised() {
    let hooked = hooked_mine();
    let call = async {
        let mut payload = std::panic::catch_unwind(formatted).expect_err("it panics");
        // Another text, of the same length and where the text the hook withheld lay.
        let said = payload.downcast_mut::<String>().expect("a formatted text");
        said.get_mut(..8)
            .expect("eight letters")
            .make_ascii_uppercase();
        std::panic::resume_unwind(payload);
    };
    let payload = panicked(super::unwound(call, &sent(&["hunter2"])));
    assert_eq!(text(payload.as_ref()), Some("CHECKING with ***"));
    assert_eq!(texts(&hooked), [Some("CHECKING with ***".to_owned())]);
}

/// Catches the panic `formatted` raises, saying the secret, then panics as `plain` does.
fn caught_then_plain() {
    assert!(std::panic::catch_unwind(formatted).is_err());
    plain();
}

#[test]
fn a_panic_after_one_its_connector_caught_reaches_the_hook_once_as_it_was_raised() {
    let hooked = hooked_mine();
    let payload = panicked(super::unwound(
        raising(caught_then_plain),
        &sent(&["hunter2"]),
    ));
    assert_eq!(text(payload.as_ref()), Some("checking alone"));
    let raised = (Some("checking alone".to_owned()), file!().to_owned());
    assert_eq!(hooked.placed(), [raised]);
}

/// Raises and catches, as it is dropped, a panic that says no secret.
struct CatchesPlainAsItDrops;

impl Drop for CatchesPlainAsItDrops {
    fn drop(&mut self) {
        drop(std::panic::catch_unwind(plain));
    }
}

/// Raises and catches, as it is dropped, a panic that says the secret.
struct CatchesSecretAsItDrops;

impl Drop for CatchesSecretAsItDrops {
    fn drop(&mut self) {
        drop(std::panic::catch_unwind(formatted));
    }
}

/// Waits once, as a call that waits on its peer does.
async fn yielded() {
    let mut waited = false;
    std::future::poll_fn(|_| {
        if waited {
            return std::task::Poll::Ready(());
        }
        waited = true;
        std::task::Poll::Pending
    })
    .await;
}

#[test]
fn a_secret_panic_whose_unwinding_raises_a_plain_one_reaches_the_hook_once_scrubbed() {
    let hooked = hooked_mine();
    let call = async {
        let _held = CatchesPlainAsItDrops;
        formatted();
    };
    let payload = panicked(super::unwound(call, &sent(&["hunter2"])));
    assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
    let seen = <[Option<String>; 2]>::try_from(texts(&hooked));
    let [plain, secret] = seen.expect("each panic reaches the hook once");
    assert_eq!(plain.as_deref(), Some("checking alone"));
    assert_eq!(scrubbed(secret.as_deref()), Some("checking with ***"));
}

#[test]
fn a_plain_panic_whose_unwinding_raises_a_secret_one_reaches_the_hook_once_as_it_was_raised() {
    let hooked = hooked_mine();
    let call = async {
        let _held = CatchesSecretAsItDrops;
        plain();
    };
    let payload = panicked(super::unwound(call, &sent(&["hunter2"])));
    assert_eq!(text(payload.as_ref()), Some("checking alone"));
    let raised = (Some("checking alone".to_owned()), file!().to_owned());
    assert_eq!(hooked.placed(), [raised]);
}

#[test]
fn a_secret_panic_its_connector_raises_again_after_a_wait_reaches_the_hook_once_scrubbed() {
    let hooked = hooked_mine();
    let call = async {
        let caught = std::panic::catch_unwind(formatted);
        yielded().await;
        if let Err(payload) = caught {
            std::panic::resume_unwind(payload);
        }
    };
    let payload = panicked(super::unwound(call, &sent(&["hunter2"])));
    assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
    let seen = texts(&hooked);
    let said: Vec<Option<&str>> = seen.iter().map(|text| scrubbed(text.as_deref())).collect();
    assert_eq!(said, [Some("checking with ***")]);
}

/// A connector of every kind that says the secret as the host asks its limit of calls or its
/// capabilities, or as it is dropped.
enum Says {
    AsAsked,
    AsItDrops,
}

impl Says {
    fn asked(&self) {
        if matches!(self, Self::AsAsked) {
            formatted();
        }
    }
}

impl Drop for Says {
    fn drop(&mut self) {
        if matches!(self, Self::AsItDrops) {
            formatted();
        }
    }
}

impl nurt_connector::Source for Says {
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
        self.asked();
        None
    }
}

impl nurt_connector::Destination for Says {
    fn capabilities(&self) -> &nurt_connector::Capabilities {
        self.asked();
        unreachable!("only a connector that says the secret as it is asked is asked")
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
        self.asked();
        None
    }
}

impl nurt_connector::DestinationSession for Says {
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
        unreachable!("no test asks")
    }
}

impl nurt_connector::DestinationWriter for Says {
    fn write(
        &mut self,
        _segment: nurt_connector::SegmentId,
        _batch: arrow_array::RecordBatch,
    ) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        unreachable!("no test asks")
    }

    fn flush(
        &mut self,
    ) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<nurt_connector::WriteStats>> {
        unreachable!("no test asks")
    }
}

/// `inner` guarded, sent `hunter2`.
fn guarded<T>(inner: T) -> super::Guarded<T> {
    super::Guarded::new(inner, sent(&["hunter2"]))
}

/// The texts the hook was shown, before where each says a panic the guard raised again was
/// raised.
fn scrubbed_texts(hooked: &Hooked) -> Vec<Option<String>> {
    let seen = texts(hooked);
    let said = seen.iter().map(|text| scrubbed(text.as_deref()));
    said.map(|said| said.map(str::to_owned)).collect()
}

#[test]
fn a_guarded_call_dropped_as_it_waits_unwinds_scrubbed_of_what_its_future_says_as_it_drops() {
    let hooked = hooked_mine();
    let hunter2 = sent(&["hunter2"]);
    let payload = raised_by(|| {
        let call = async {
            let _held = Says::AsItDrops;
            std::future::pending::<()>().await;
        };
        let mut call = Box::pin(super::unwound(call, &hunter2));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(call.as_mut().poll(&mut context).is_pending());
        // As the engine drops a call whose wait passed, or that a run's end cancelled.
        drop(call);
    });
    assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
    let said = Some("checking with ***".to_owned());
    assert_eq!(scrubbed_texts(&hooked), [said]);
}

#[test]
fn what_the_host_asks_a_guarded_connector_beside_its_calls_unwinds_scrubbed() {
    use nurt_connector::{Destination, DestinationSession, DestinationWriter, Source};
    let hooked = hooked_mine();
    let asks: [fn(); 8] = [
        || drop(guarded(Box::new(Says::AsItDrops) as Box<dyn Source>)),
        || drop(guarded(Box::new(Says::AsItDrops) as Box<dyn Destination>)),
        || {
            let session: Box<dyn DestinationSession> = Box::new(Says::AsItDrops);
            drop(guarded(session));
        },
        || {
            let writer: Box<dyn DestinationWriter> = Box::new(Says::AsItDrops);
            drop(guarded(writer));
        },
        // A session's close the engine drops before it first polls it.
        || {
            let session: Box<dyn DestinationSession> = Box::new(Says::AsItDrops);
            drop(Box::new(guarded(session)).close());
        },
        || {
            guarded(Box::new(Says::AsAsked) as Box<dyn Source>).max_calls();
        },
        || {
            guarded(Box::new(Says::AsAsked) as Box<dyn Destination>).max_calls();
        },
        || {
            guarded(Box::new(Says::AsAsked) as Box<dyn Destination>).capabilities();
        },
    ];
    for ask in asks {
        let payload = raised_by(ask);
        assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
    }
    let said = Some("checking with ***".to_owned());
    assert_eq!(scrubbed_texts(&hooked), vec![said; 8]);
}

/// A cause that panics as it is shown, saying the secret.
#[derive(Debug)]
struct Unshowable;

impl std::fmt::Display for Unshowable {
    fn fmt(&self, _formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatted();
        Ok(())
    }
}

impl std::error::Error for Unshowable {}

/// A destination whose check fails with a cause that panics as it is shown.
struct FailsUnshowably;

impl nurt_connector::Destination for FailsUnshowably {
    fn capabilities(&self) -> &nurt_connector::Capabilities {
        unreachable!("no test asks")
    }

    fn check(&self) -> nurt_connector::BoxFuture<'_, nurt_connector::Result<()>> {
        let refused = ConnectorError::new(ConnectorErrorKind::Auth, "refused");
        let refused = refused.with_source(Unshowable);
        Box::pin(async move { Err(refused) })
    }

    fn open<'a>(
        &'a self,
        _context: &'a nurt_connector::OpenContext,
    ) -> nurt_connector::BoxFuture<'a, nurt_connector::Result<nurt_connector::OpenedSession>> {
        unreachable!("no test asks")
    }
}

#[test]
fn an_error_whose_cause_panics_as_it_is_shown_unwinds_scrubbed() {
    use nurt_connector::Destination as _;
    let hooked = hooked_mine();
    let destination = guarded(Box::new(FailsUnshowably) as Box<dyn nurt_connector::Destination>);
    let payload = panicked(async move { destination.check().await });
    assert_eq!(scrubbed(text(payload.as_ref())), Some("checking with ***"));
    let said = Some("checking with ***".to_owned());
    assert_eq!(scrubbed_texts(&hooked), [said]);
}

/// Decodes a schema, as a host does a spawned connector's: the decoder's first use, unless one
/// came before.
fn decoded() {
    let schema = nurt_wire::Encoder::default().schema(&arrow_schema::Schema::empty());
    let schema = schema.expect("an empty schema encodes");
    let decoded = nurt_wire::Decoder::new(nurt_wire::Limits::default()).schema(&schema);
    decoded.expect("an empty schema decodes");
}

/// What the stand-in `test` wrote to standard error, once it ended well.
fn stood_in(test: &str) -> String {
    let mut command = nurt_testkit::process::stand_in(&format!("guard::tests::{test}"));
    command
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    let child = nurt_testkit::process::guarded(&mut command).expect("the stand-in runs");
    let output = child.wait_with_output().expect("it ends");
    let said = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(output.status.success(), "{test}: {said}");
    said
}

/// A process whose guarded call panics saying the secret it was sent, under the process's own
/// panic hook, which nothing but the guard's first poll wraps.
#[test]
#[ignore = "run by the test below, as a process whose panic hook is the default one"]
fn stand_in_whose_guarded_call_panics_saying_a_secret() {
    drop(panicked(super::unwound(
        raising(formatted),
        &sent(&["hunter2"]),
    )));
}

/// A process that decodes a schema, which wraps the process's own panic hook, then polls a
/// guarded call that panics saying the secret it was sent.
#[test]
#[ignore = "run by the test below, as a process whose panic hook is the default one"]
fn stand_in_that_decodes_then_panics_in_a_guarded_call_saying_a_secret() {
    decoded();
    drop(panicked(super::unwound(
        raising(formatted),
        &sent(&["hunter2"]),
    )));
}

/// Polls a guarded call that answers at once as it is dropped, as an embedder's destructor may.
struct PollsAsItDrops;

impl Drop for PollsAsItDrops {
    fn drop(&mut self) {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let hunter2 = sent(&["hunter2"]);
        let mut ready = std::pin::pin!(super::unwound(std::future::ready(()), &hunter2));
        assert!(ready.as_mut().poll(&mut context).is_ready());
    }
}

/// A process whose first guarded call is polled as its thread panics, when the process's panic
/// hook cannot be changed, then polls one that panics saying the secret it was sent.
#[test]
#[ignore = "run by the test below, as a process whose panic hook is the default one"]
fn stand_in_whose_first_guarded_poll_comes_as_its_thread_panics() {
    let unwound = std::panic::catch_unwind(|| {
        let _polls = PollsAsItDrops;
        panic!("unwinding");
    });
    assert!(unwound.is_err());
    drop(panicked(super::unwound(
        raising(formatted),
        &sent(&["hunter2"]),
    )));
}

#[test]
fn a_guarded_call_s_first_poll_wraps_the_process_s_panic_hook() {
    for test in [
        "stand_in_whose_guarded_call_panics_saying_a_secret",
        "stand_in_that_decodes_then_panics_in_a_guarded_call_saying_a_secret",
        "stand_in_whose_first_guarded_poll_comes_as_its_thread_panics",
    ] {
        let said = stood_in(test);
        assert!(said.contains("checking with ***"), "{test}: {said}");
        assert!(!said.contains("hunter2"), "{test}: {said}");
    }
}

/// A process that polls a guarded call, installs a hook of its own as an embedder may, then
/// decodes a schema: the process's hook was wrapped once already, and is not wrapped again.
#[test]
#[ignore = "run by the test below, as a process whose panic hook nothing wrapped yet"]
fn stand_in_that_decodes_after_a_hook_installed_after_a_guarded_call() {
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let hunter2 = sent(&["hunter2"]);
    let mut ready = std::pin::pin!(super::unwound(std::future::ready(()), &hunter2));
    assert!(ready.as_mut().poll(&mut context).is_ready());
    let said = String::from("the embedder's hook");
    let installed: Box<dyn Fn(&std::panic::PanicHookInfo<'_>) + Send + Sync> =
        Box::new(move |_| eprintln!("{said}"));
    let address = std::ptr::from_ref(&*installed);
    std::panic::set_hook(installed);
    decoded();
    let hook = std::panic::take_hook();
    let kept = std::ptr::addr_eq(std::ptr::from_ref(&*hook), address);
    assert!(kept, "the decoder wrapped the process's panic hook again");
}

#[test]
fn the_process_s_panic_hook_is_wrapped_once_for_the_guard_and_the_decoder() {
    stood_in("stand_in_that_decodes_after_a_hook_installed_after_a_guarded_call");
}
