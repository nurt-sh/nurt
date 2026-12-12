//! Plans an operator gets wrong, which the engine refuses as it builds them, before anything runs:
//! one selecting no stream or a stream twice, one selecting beside a stream in a namespace another
//! shown as it is, which a run's report, its status and a reset by name could not tell apart
//! (ADR 0056), and streams whose modes, keys, settings, hints or exclusions contradict one another.

use nurt_connector::{ColumnPath, LogicalType, OP_COLUMN, PipelineId, ReadMode, StreamName};
use nurt_engine::{
    Code, DeleteMode, ErrorKind, Nested, PipelinePlan, SchemaPolicy, SchemaSettings, StreamPlan,
    WriteMode, codes,
};

use super::{PIPELINES, plan};
use crate::seed::Seed;
use crate::workload::{Relaxed, Workload};

/// A plan an operator gets wrong: its streams, the refusal the engine must answer it with, and
/// the stream that refusal names, which is the stream selected last, where it names one.
type Misplanned = (Vec<StreamPlan>, Code, Option<StreamName>);

/// Checks that the engine refuses each plan an operator gets wrong of the first pipeline's
/// streams as `phase` reads them, as the refusal the model names: a plan of no stream; its plan
/// with its first stream selected again; where one of its streams is in a namespace, its plan with
/// a stream in none beside, named as that one is shown; and its first stream alone, planned with
/// each contradiction [`contradictions`] lists.
///
/// # Panics
///
/// Panics, naming the seed, where the engine builds such a plan or refuses it otherwise.
pub(super) fn check_misplanned(workload: &Workload, relaxed: &[Relaxed], phase: usize, seed: Seed) {
    let planned = plan(workload, relaxed, 0, phase);
    let streams = planned.streams();
    let Some(first) = streams.first() else {
        return;
    };
    let with = |selected: StreamPlan| -> Vec<StreamPlan> {
        streams.iter().cloned().chain([selected]).collect()
    };
    let mut misplanned: Vec<Misplanned> = vec![
        (Vec::new(), codes::PLAN_EMPTY, None),
        (
            with(first.clone()),
            codes::PLAN_DUPLICATE_STREAM,
            Some(first.name().clone()),
        ),
    ];
    let mut names = streams.iter().map(StreamPlan::name);
    if let Some(named) = names.find(|name| name.namespace().is_some()) {
        let alike = StreamName::new(named.to_string()).expect("a shown name is a valid name");
        let selected = StreamPlan::new(alike.clone());
        misplanned.push((with(selected), codes::PLAN_STREAMS_SHOWN_ALIKE, Some(alike)));
    }
    for (stream, code) in contradictions(first.name()) {
        misplanned.push((vec![stream], code, Some(first.name().clone())));
    }
    let id = PipelineId::parse(PIPELINES[0]).expect("valid pipeline id");
    for (streams, code, stream) in misplanned {
        let built = PipelinePlan::new(id.clone(), streams);
        let refused = built.as_ref().err().is_some_and(|error| {
            (error.kind(), error.code(), error.stream())
                == (ErrorKind::Config, Some(code), stream.as_ref())
        });
        assert!(
            refused,
            "seed {seed}: phase {phase}: a plan the engine must refuse as {code}, of stream \
             {stream:?}, was {built:?}"
        );
    }
}

/// Plans of the stream `name` that contradict themselves, each with the refusal it meets: a key
/// on a stream that matches no rows by key; a delete mode on one that reads no changes; a replace
/// read incrementally; a hint of a nested column; a column set to normalize; a hint of null; a
/// merge key of no column; and the exclusion of a change column, of a key's column, of a column
/// the plan sets and of one it hints.
fn contradictions(name: &StreamName) -> Vec<(StreamPlan, Code)> {
    let stream = || StreamPlan::new(name.clone());
    let merged = || stream().write(WriteMode::Merge);
    let nested = ColumnPath::new(["value", "inner"]).expect("a path of two segments");
    let normalized = SchemaSettings::new().nested(Nested::Normalize { max_depth: 1 });
    let evolving = SchemaSettings::new().policy(SchemaPolicy::Evolve);
    vec![
        (stream().key(["id"]), codes::PLAN_KEY_UNUSED),
        (
            stream().deletes(DeleteMode::Soft),
            codes::PLAN_DELETES_UNUSED,
        ),
        (
            stream()
                .read(ReadMode::Incremental)
                .write(WriteMode::Replace),
            codes::PLAN_MODE_INVALID,
        ),
        (
            stream().hint(nested, LogicalType::Int64),
            codes::PLAN_COLUMN_NESTED,
        ),
        (
            stream().column("value", normalized),
            codes::PLAN_NESTED_NORMALIZE_COLUMN,
        ),
        (
            stream().hint("value", LogicalType::Null),
            codes::PLAN_HINT_INVALID,
        ),
        (merged().key(Vec::<&str>::new()), codes::PLAN_KEY_EMPTY),
        (stream().exclude([OP_COLUMN]), codes::PLAN_EXCLUDE_INVALID),
        (
            merged().key(["id"]).exclude(["id"]),
            codes::PLAN_EXCLUDE_INVALID,
        ),
        (
            stream().column("value", evolving).exclude(["value"]),
            codes::PLAN_EXCLUDE_INVALID,
        ),
        (
            stream()
                .hint("value", LogicalType::Int64)
                .exclude(["value"]),
            codes::PLAN_EXCLUDE_INVALID,
        ),
    ]
}
