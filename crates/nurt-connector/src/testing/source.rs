//! Source clauses.

mod acks;
mod barrier;
mod json;
mod partition;
pub(super) mod recording;
pub(super) mod resume;
mod stop;

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use nurt_wire::Limits;

use super::limits::CLAUSE_TIMEOUT;
use super::{
    Clause, ClauseResult, Observed, Outcome, Reason, Report, SourceOptions, Violation,
    bounded_call, outcome, timed, timed_by,
};
use crate::catalog::Catalog;
use crate::codes;
use crate::cursor::Cursor;
use crate::id::StreamName;
use crate::sink::partition_channel;
use crate::source::{
    AcknowledgedReader, Partition, PartitionPlan, ReadRequest, Source, SourceConnector,
    SourceFactory, acknowledging_source_factory,
};
use crate::spec::ConnectContext;
use crate::state::{PartitionState, StreamState};
use recording::{Budget, Held, MORE_IN_PROCESS, MORE_OVER_THE_WIRE};

/// The clauses [`certify_source`] checks, in order.
pub const SOURCE_CLAUSES: &[Clause] = &[
    Clause {
        id: "S-CHECK",
        statement: "check succeeds exactly when a read does, and both do for a valid \
                    configuration",
        unless: "",
    },
    Clause {
        id: "S-DISCOVER",
        statement: "discover lists at least one stream and is stable across calls",
        unless: "",
    },
    Clause {
        id: "S-PLAN",
        statement: "every stream plans at least one partition, with distinct ids",
        unless: "",
    },
    Clause {
        id: "S-RESUME",
        statement: "a read resumed from a checkpoint yields exactly the data after it",
        unless: "",
    },
    Clause {
        id: "S-PARTITION",
        statement: "a stream's planned partitions cover it exactly once, and those planned again \
                    from where they stood cover what is left exactly once",
        unless: "every stream plans an unbounded partition, as one that declares no partitions \
                 does",
    },
    Clause {
        id: "S-STOP",
        statement: "a read asked to stop ends promptly and cleanly, a following read of a \
                    partition that never ends too, while it waits for data",
        unless: "",
    },
    Clause {
        id: "S-BARRIER",
        statement: "an on-demand stream answers a barrier pending as its read starts, and one \
                    raised during it, with a checkpoint before its last push",
        unless: "no stream checkpoints on demand",
    },
    Clause {
        id: "S-ACK",
        statement: "a stream's position outside the engine moves only when the engine \
                    tells it a cursor is committed, and then to that cursor, and a read from \
                    a later cursor it issued starts there",
        unless: "the source does not tell where it stands, or reads no stream as changes or incrementally",
    },
];

/// Certifies source connector `C` with `config`, as the default [`SourceOptions`] choose; where
/// it tells where it stands ([`SourceConnector::ACKNOWLEDGES`]), `S-ACK` checks that too.
pub async fn certify_source<C: SourceConnector>(config: serde_json::Value) -> Report {
    certify_source_with::<C>(config, SourceOptions::default()).await
}

/// Certifies source connector `C` with `config` as [`certify_source`] does, as `options` choose.
///
/// ```no_run
/// # async fn example() {
/// use nurt_connector::testing::{HELD_BYTES, SourceOptions, certify_source_with};
/// # struct Tables;
/// # impl nurt_connector::SourceConnector for Tables {
/// #     const ID: &'static str = "io.example.tables";
/// #     const VERSION: &'static str = "0.1.0";
/// #     type Config = serde_json::Value;
/// #     async fn connect(_: serde_json::Value, _: &nurt_connector::ConnectContext) -> nurt_connector::Result<Self> { Ok(Self) }
/// #     async fn check(&self) -> nurt_connector::Result<()> { Ok(()) }
/// #     fn streams(&self) -> nurt_connector::Streams<Self> { nurt_connector::Streams::new() }
/// # }
/// // Ranges of up to 128 MiB of rows: each clause holds 256 MiB.
/// let config = serde_json::json!({ "range_bytes": 256 << 20 });
/// let options = SourceOptions::default().with_clause_memory(4 * HELD_BYTES);
/// certify_source_with::<Tables>(config, options).await.assert_passed();
/// # }
/// ```
pub async fn certify_source_with<C: SourceConnector>(
    config: serde_json::Value,
    options: SourceOptions,
) -> Report {
    let factory = acknowledging_source_factory::<C>();
    certify_source_factory(factory.as_ref(), config, options).await
}

/// Certifies the source `factory` creates from `config`, as `options` choose.
pub async fn certify_source_factory(
    factory: &dyn SourceFactory,
    config: serde_json::Value,
    options: SourceOptions,
) -> Report {
    certify_source_factory_observed(factory, config, options, &Observed::new()).await
}

/// Certifies the source `factory` creates from `config`, as `options` choose, telling `observed`
/// each clause's result as its check ends: what was found is then known of a certification that
/// is cut.
pub async fn certify_source_factory_observed(
    factory: &dyn SourceFactory,
    config: serde_json::Value,
    options: SourceOptions,
    observed: &Observed,
) -> Report {
    let certifying = Certifying {
        options,
        more: MORE_IN_PROCESS,
    };
    certified(factory, config, observed, certifying, None).await
}

/// How a source certified over the wire is read.
pub struct Wired<'a> {
    /// The limits its connections agreed, the lesser of the host's and the connector's own: a
    /// served connector cuts its reads' batches to them.
    pub limits: Limits,
    /// What makes the sources `S-BARRIER` reads, whose reads it judges a barrier's answer on.
    pub barriers: &'a dyn SourceFactory,
}

impl fmt::Debug for Wired<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Wired")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

/// Certifies the source `factory` creates from `config` over the wire, as `wired` says and
/// `options` choose, telling `observed` each clause's result as its check ends.
pub async fn certify_source_factory_wired(
    factory: &dyn SourceFactory,
    wired: &Wired<'_>,
    config: serde_json::Value,
    options: SourceOptions,
    observed: &Observed,
) -> Report {
    let certifying = Certifying {
        options,
        more: MORE_OVER_THE_WIRE,
    };
    certified(factory, config, observed, certifying, Some(wired)).await
}

/// What a certification chose, and how its certifier lets a clause hold more.
#[derive(Clone, Copy)]
struct Certifying {
    options: SourceOptions,
    more: &'static str,
}

impl Certifying {
    /// A clause's budget, of what this chose.
    fn budget(self) -> Budget {
        Budget::holding(self.options, self.more)
    }
}

/// Certifies the source `factory` creates from `config` as `certifying` says, telling `observed`
/// each clause's result as its check ends; over the wire where `wired` says how.
async fn certified(
    factory: &dyn SourceFactory,
    config: serde_json::Value,
    observed: &Observed,
    certifying: Certifying,
    wired: Option<&Wired<'_>>,
) -> Report {
    let connector = factory.spec().id.to_string();
    observed.named(&connector);
    let barriers = wired.map(|wired| (wired, config.clone()));
    let results = match connected(factory, config).await {
        Ok((source, told)) => {
            let checked = check_all(
                source.as_ref(),
                told,
                observed,
                certifying,
                barriers.as_ref(),
            );
            checked.await
        }
        Err(violation) => {
            let outcome = violation.of("connect failed").outcome();
            let failed = |clause: &Clause| ClauseResult {
                clause: *clause,
                outcome: outcome.clone(),
                note: None,
            };
            let failed: Vec<ClauseResult> = SOURCE_CLAUSES.iter().map(failed).collect();
            failed
                .iter()
                .cloned()
                .for_each(|failed| observed.tell(failed));
            failed
        }
    };
    Report { connector, results }
}

/// What tells where a source stands, or why asking failed; none where the source does not tell.
type Told = Option<Result<Arc<dyn AcknowledgedReader>, Violation>>;

/// The source `factory` connects with `config`, and what tells where it stands, where it can.
///
/// A source that turns out not to tell is certified as one that says nothing; one whose reader
/// fails to connect is certified in every clause but `S-ACK`, which fails.
async fn connected(
    factory: &dyn SourceFactory,
    config: serde_json::Value,
) -> Result<(Arc<dyn Source>, Told), Violation> {
    let context = ConnectContext::new();
    let mut told = None;
    if factory.acknowledges() {
        let asked = async {
            match factory
                .connect_acknowledging(config.clone(), context.clone())
                .await
            {
                Err(error) if error.code() == Some(codes::ACKNOWLEDGED) => Ok(None),
                connected => connected.map(Some),
            }
        };
        match bounded_call("connect", asked).await {
            Ok(Some((source, reader))) => return Ok((source, Some(Ok(reader)))),
            Ok(None) => {}
            Err(violation) => {
                told = Some(Err(
                    violation.of("connecting what tells where the source stands")
                ));
            }
        }
    }
    let source = bounded_call("connect", factory.connect(config, context)).await?;
    Ok((Arc::from(source), told))
}

/// `S-BARRIER` over the wire: a source of its own from `wired`'s factory, connected with
/// `config`, the pieces of whose batches are bounded by the limits its connection agreed.
async fn barriers_wired(
    wired: &Wired<'_>,
    config: &serde_json::Value,
    catalog: &Catalog,
    budget: &Budget,
) -> Outcome {
    let connecting = wired
        .barriers
        .connect(config.clone(), ConnectContext::new());
    match bounded_call("connect", connecting).await {
        Ok(source) => {
            let limits = Some(&wired.limits);
            barrier::barriers_are_answered(source.as_ref(), catalog, budget, limits).await
        }
        Err(violation) => violation.of("connect failed").outcome(),
    }
}

/// Where the source stands before any clause reads it, which `S-ACK`, last, checks: asked within
/// a clause's bound, however many partitions the source plans, and charged to `budget`.
async fn stood<'a>(
    source: &dyn Source,
    told: Told,
    catalog: Option<&Catalog>,
    budget: &'a Budget,
) -> Option<Result<acks::Told<'a>, Violation>> {
    match (told, catalog) {
        (Some(Ok(reader)), Some(catalog)) => {
            let standing = acks::standing(source, reader.as_ref(), catalog, budget);
            let standing = tokio::time::timeout(CLAUSE_TIMEOUT, standing).await;
            let standing = standing.unwrap_or_else(|_| {
                Err(Violation::from(format_args!(
                    "asking where the stream's partitions stand took longer than \
                     {CLAUSE_TIMEOUT:?}"
                )))
            });
            Some(standing.map(|(standing, held)| (reader, standing, held)))
        }
        (Some(Err(violation)), _) => Some(Err(violation)),
        _ => None,
    }
}

async fn check_all(
    source: &dyn Source,
    told: Told,
    observed: &Observed,
    certifying: Certifying,
    wired: Option<&(&Wired<'_>, serde_json::Value)>,
) -> Vec<ClauseResult> {
    let catalog = bounded_call("discover", source.discover()).await;
    // What `S-ACK` holds of where the source stood, from before the first clause to its own.
    let standing = certifying.budget();
    let mut told = stood(source, told, catalog.as_ref().ok(), &standing).await;
    let mut results = Vec::new();
    for clause in SOURCE_CLAUSES {
        // What a clause holds of the source's reads at once.
        let budget = certifying.budget();
        let mut note = None;
        let outcome = match (&catalog, clause.id) {
            (_, "S-CHECK") => {
                outcome(timed(check_agrees_with_read(source, catalog.as_ref())).await)
            }
            (_, "S-DISCOVER") => {
                outcome(timed(discover_is_stable(source, catalog.as_ref().ok())).await)
            }
            (Err(Violation { reason, .. }), _) => {
                Outcome::Failed(Reason::new(format_args!("discover failed: {reason}")))
            }
            (Ok(catalog), "S-PLAN") => outcome(timed(plans_are_valid(source, catalog)).await),
            (Ok(catalog), "S-RESUME") => {
                // Boxed, as each clause that reads is: its reads' state would otherwise weigh on
                // every certification's future.
                let resumed = Box::pin(resume::resumes_are_exact(source, catalog, &budget));
                outcome(timed_by(budget.clause_time(), resumed).await)
            }
            (Ok(catalog), "S-PARTITION") => {
                let covered = partition::partitions_cover_exactly_once(source, catalog, &budget);
                within(budget.clause_time(), Box::pin(covered)).await
            }
            (Ok(catalog), "S-STOP") => {
                let stopped;
                (stopped, note) = stop::stopped(source, catalog, &budget).await;
                stopped
            }
            (Ok(catalog), "S-ACK") => {
                let told = told.take();
                let acked = acks::acknowledged_only_when_committed(source, told, catalog, &budget);
                within(budget.clause_time(), Box::pin(acked)).await
            }
            (Ok(catalog), _) => match wired {
                None => {
                    let answered = barrier::barriers_are_answered(source, catalog, &budget, None);
                    within(budget.clause_time(), Box::pin(answered)).await
                }
                Some((wired, config)) => {
                    let answered = barriers_wired(wired, config, catalog, &budget);
                    within(budget.clause_time(), Box::pin(answered)).await
                }
            },
        };
        let result = ClauseResult {
            clause: *clause,
            outcome,
            note,
        };
        observed.tell(result.clone());
        results.push(result);
    }
    results
}

/// `clause`'s outcome, or a failure once it takes longer than `bound`.
async fn within(bound: std::time::Duration, clause: impl Future<Output = Outcome>) -> Outcome {
    tokio::time::timeout(bound, clause)
        .await
        .unwrap_or_else(|_| {
            let reason = format_args!("the clause took longer than {bound:?}");
            Outcome::Failed(Reason::new(reason))
        })
}

async fn discover_is_stable(source: &dyn Source, first: Option<&Catalog>) -> Result<(), Violation> {
    let first = first.ok_or("discover failed")?;
    if first.is_empty() {
        return Err("the catalog is empty".into());
    }
    let second = bounded_call("discover", source.discover()).await?;
    if &second != first {
        return Err("two discovers returned different catalogs".into());
    }
    Ok(())
}

/// The partitions `stream`'s first plan names, each from where the engine starts it.
async fn plan(
    source: &dyn Source,
    stream: &StreamName,
) -> Result<Vec<(Partition, Option<Cursor>)>, Violation> {
    let fresh = StreamState::default();
    bounded_call("plan", source.plan(stream, &fresh))
        .await
        .map(|planned| placed(&planned, &fresh))
        .map_err(|violation| violation.of(format_args!("plan {stream}")))
}

/// Charges the starts of `placed`, partitions placed from `state` that a clause reads from them,
/// to `budget`, as what is returned holds them: a plan's start is held as long as its partitions
/// are read.
///
/// A start that is a handle on a cursor `state` records, as a partition read on from where it
/// stood starts, is held already, charged where the clause keeps the state: each allocation is
/// charged once.
fn starts<'a>(
    placed: &[(Partition, Option<Cursor>)],
    state: &StreamState,
    budget: &'a Budget,
) -> Result<Held<'a>, Violation> {
    let recorded: BTreeSet<_> = state
        .partitions
        .values()
        .filter_map(|recorded| match recorded {
            PartitionState::Cursor(cursor) => Some(allocation(cursor)),
            PartitionState::Done => None,
        })
        .collect();
    let mut held = Held::new(budget);
    for start in placed.iter().filter_map(|(_, start)| start.as_ref()) {
        if !recorded.contains(&allocation(start)) {
            held.keep(start)?;
        }
    }
    Ok(held)
}

/// Where `cursor`'s bytes are allocated, and how many: the same for each handle on them.
fn allocation(cursor: &Cursor) -> (usize, usize) {
    let bytes = cursor.bytes();
    (bytes.as_ptr().addr(), bytes.len())
}

/// The partitions of `plan`, each from where the engine would read it from `state`, which records
/// no partition done: a plan beginning a new phase, its stream's first among them, places them at
/// its starts, and any other resumes each from its recorded cursor, or else its beginning.
fn placed(plan: &PartitionPlan, state: &StreamState) -> Vec<(Partition, Option<Cursor>)> {
    let begins = plan.phase.is_some_and(|phase| Some(phase) != state.phase);
    plan.partitions
        .iter()
        .map(|partition| {
            let cursor = match state.partitions.get(partition.id()) {
                _ if begins => plan.starts.get(partition.id()).cloned(),
                Some(PartitionState::Cursor(cursor)) => Some(cursor.clone()),
                Some(PartitionState::Done) | None => None,
            };
            (partition.clone(), cursor)
        })
        .collect()
}

async fn plans_are_valid(source: &dyn Source, catalog: &Catalog) -> Result<(), Violation> {
    for stream in catalog.iter() {
        let partitions: Vec<Partition> = plan(source, stream.name())
            .await?
            .into_iter()
            .map(|(partition, _)| partition)
            .collect();
        if partitions.is_empty() {
            return Err(format!("stream {} planned no partitions", stream.name()).into());
        }
        let distinct: BTreeSet<_> = partitions.iter().map(Partition::id).collect();
        if distinct.len() != partitions.len() {
            return Err(format!("stream {} planned repeated partition ids", stream.name()).into());
        }
    }
    Ok(())
}

/// Checks the source, and starts a read of its first stream's first partition; they must agree.
async fn check_agrees_with_read(
    source: &dyn Source,
    catalog: Result<&Catalog, &Violation>,
) -> Result<(), Violation> {
    let checked = bounded_call("check", source.check()).await;
    let read = match catalog {
        Ok(catalog) => read_starts(source, catalog).await,
        Err(Violation { reason, .. }) => Err(format!("discover failed: {reason}").into()),
    };
    match (checked, read) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(Violation { reason, .. }), Ok(())) => {
            Err(format!("check failed ({reason}), yet a read succeeded").into())
        }
        (Ok(()), Err(Violation { reason, .. })) => {
            Err(format!("check succeeded, yet a read failed: {reason}").into())
        }
        (Err(violation), Err(_)) => Err(violation.of("check failed")),
    }
}

/// Starts a read of the first partition of `catalog`'s first stream, and stops it once it has
/// sent its first event, or had a moment to: a read of a quiet stream may have nothing to send.
///
/// A read that fails does so as it starts, or as it stops; one still quiet a moment after it was
/// asked to stop started without error, and is dropped.
async fn read_starts(source: &dyn Source, catalog: &Catalog) -> Result<(), Violation> {
    let Some(stream) = catalog.iter().next() else {
        return Ok(());
    };
    let Some((partition, start)) = plan(source, stream.name()).await?.into_iter().next() else {
        return Ok(());
    };
    let (sink, mut feed) = partition_channel(NonZeroUsize::new(64).expect("64 is non-zero"));
    let request = ReadRequest::new(stream.name().clone(), partition.clone(), start);
    let started = async {
        drop(tokio::time::timeout(START_WINDOW, feed.recv()).await);
        feed.stop();
        while feed.recv().await.is_some() {}
    };
    let what = format!("reading {} partition {}", stream.name(), partition.id());
    let reading = async { tokio::join!(source.read(request, sink), started) };
    match tokio::time::timeout(START_WINDOW + STOP_WINDOW, reading).await {
        Ok((read, ())) => read.map_err(|error| Violation::from(format!("{what}: {error}"))),
        Err(_) => Ok(()),
    }
}

/// How long a read has to send its first event before it is asked to stop.
const START_WINDOW: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a read asked to stop has to end, or fail, before it counts as started.
const STOP_WINDOW: std::time::Duration = std::time::Duration::from_secs(5);
