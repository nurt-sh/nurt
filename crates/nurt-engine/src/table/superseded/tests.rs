use nurt_connector::{PipelineState, StreamName, StreamState, TablePath, TableState};
use proptest::prelude::*;

use super::{check, sole, tables};
use crate::error::codes;

fn namespaced() -> StreamName {
    StreamName::with_namespace("shop", "items").expect("a valid stream")
}

fn plain() -> StreamName {
    StreamName::new("shop.items").expect("a valid stream")
}

/// The paths of tables under the shown name of `shop.items`, one segment, and a child.
fn shown_paths() -> [TablePath; 2] {
    [
        TablePath::new(["shop.items"]).expect("a valid path"),
        TablePath::new(["shop.items", "tags"]).expect("a valid path"),
    ]
}

/// State recording tables at `paths`, the reads of `reading` and resets of `reset`.
fn state(paths: &[TablePath], reading: &[StreamName], reset: &[StreamName]) -> PipelineState {
    let mut state = PipelineState {
        tables: paths
            .iter()
            .map(|path| (path.clone(), TableState::default()))
            .collect(),
        ..PipelineState::default()
    };
    for stream in reading {
        let read = StreamState {
            phase: Some(1),
            ..StreamState::default()
        };
        state.streams.insert(stream.clone(), read);
    }
    state.resets.extend(reset.iter().cloned());
    state
}

#[test]
fn a_namespaced_stream_read_into_tables_under_its_shown_name_is_refused_until_reset() {
    let state = state(&shown_paths(), &[namespaced()], &[]);
    let refused = check(&state, &namespaced()).expect_err("its tables are under its shown name");
    assert_eq!(refused.code(), Some(codes::TABLE_PATH_SUPERSEDED));
    assert_eq!(refused.stream(), Some(&namespaced()));
    assert_eq!(tables(&state, &namespaced()), shown_paths());
    check(&state, &StreamName::new("orders").unwrap()).expect("another stream's tables");
}

#[test]
fn a_namespaced_stream_recorded_beside_tables_under_its_shown_name_is_refused_however_it_stands() {
    let own = TablePath::of(&namespaced());
    let paths = [shown_paths().as_slice(), std::slice::from_ref(&own)].concat();
    // With a table of its own beside them, its reset takes both.
    let beside_its_own = state(&paths, &[namespaced()], &[]);
    let refused = check(&beside_its_own, &namespaced()).expect_err("they are its own");
    assert_eq!(refused.code(), Some(codes::TABLE_PATH_SUPERSEDED));
    assert_eq!(tables(&beside_its_own, &namespaced()), shown_paths());
    // Reset of its positions alone, it records no reads.
    let positions_reset = state(&shown_paths(), &[], &[namespaced()]);
    let refused = check(&positions_reset, &namespaced()).expect_err("they are its own");
    assert_eq!(refused.code(), Some(codes::TABLE_PATH_SUPERSEDED));
    assert_eq!(tables(&positions_reset, &namespaced()), shown_paths());
}

#[test]
fn a_namespaced_stream_loads_beside_tables_another_stream_holds_or_as_a_new_stream() {
    // Reset, it reads from its beginning: the tables under its shown name are another's.
    let reset = state(&shown_paths(), &[plain()], &[namespaced()]);
    check(&reset, &namespaced()).expect("it records no reads");
    // Recorded nowhere, it is a new stream.
    let new = state(&shown_paths(), &[plain()], &[]);
    check(&new, &namespaced()).expect("a new stream");
    let unrecorded = state(&shown_paths(), &[], &[]);
    check(&unrecorded, &namespaced()).expect("a new stream");
}

#[test]
fn tables_under_a_shown_name_are_the_stream_of_no_namespace_of_that_name_where_state_records_it() {
    let shared = state(&shown_paths(), &[namespaced(), plain()], &[]);
    assert!(
        tables(&shared, &namespaced()).is_empty(),
        "the plain stream's"
    );
    check(&shared, &plain()).expect("its own tables");
    let refused = check(&shared, &namespaced()).expect_err("its reads stand on them");
    assert_eq!(refused.code(), Some(codes::TABLE_PATH_SUPERSEDED));
}

#[test]
fn a_stream_of_no_namespace_never_takes_tables_an_earlier_build_recorded_for_another() {
    for (reading, reset) in [(vec![namespaced()], vec![]), (vec![], vec![namespaced()])] {
        let state = state(&shown_paths(), &reading, &reset);
        let refused = check(&state, &plain()).expect_err("they are the namespaced stream's");
        assert_eq!(refused.code(), Some(codes::TABLE_PATH_SUPERSEDED));
        assert_eq!(refused.stream(), Some(&plain()));
    }
}

#[test]
fn a_namespaced_stream_shown_otherwise_holds_no_table_under_another_s_shown_name() {
    // A namespaced stream with reads and no table of its own, shown as `shop.orders`.
    let orders = StreamName::with_namespace("shop", "orders").expect("a valid stream");
    let state = state(&shown_paths(), std::slice::from_ref(&orders), &[]);
    check(&state, &plain()).expect("no stream shown as it may hold them");
    let mut recorded = state.clone();
    recorded.resets.insert(plain());
    sole(&recorded, &plain(), &[plain()]).expect("no reads but its own stand on them");
    check(&state, &orders).expect("none are under its shown name");
}

#[test]
fn a_reset_of_the_plain_stream_s_tables_leaves_none_a_namespaced_stream_s_reads_stand_on() {
    let shared = state(&shown_paths(), &[namespaced(), plain()], &[]);
    let refused =
        sole(&shared, &plain(), &[plain()]).expect_err("the namespaced stream reads them");
    assert_eq!(refused.code(), Some(codes::STREAM_AMBIGUOUS));
    assert_eq!(refused.stream(), Some(&plain()));
    sole(&shared, &plain(), &[plain(), namespaced()]).expect("reset together");
    // Reset before, the namespaced stream loads from its beginning, whatever the reset drops.
    let reset = state(&shown_paths(), &[plain()], &[namespaced()]);
    sole(&reset, &plain(), &[plain()]).expect("no reads stand on them");
}

#[test]
fn a_reset_of_tables_two_streams_shown_alike_may_hold_takes_both_or_neither() {
    let left = StreamName::with_namespace("public", "a.b").expect("a valid stream");
    let right = StreamName::with_namespace("public.a", "b").expect("a valid stream");
    let shown = [TablePath::new(["public.a.b"]).expect("a valid path")];
    let alone = state(&shown, std::slice::from_ref(&left), &[]);
    sole(&alone, &left, std::slice::from_ref(&left)).expect("no other stream is shown as it");
    let both = state(&shown, &[left.clone(), right.clone()], &[]);
    let refused = sole(&both, &left, std::slice::from_ref(&left)).expect_err("either's");
    assert_eq!(refused.code(), Some(codes::STREAM_AMBIGUOUS));
    assert_eq!(refused.stream(), Some(&left));
    sole(&both, &left, &[left.clone(), right.clone()]).expect("reset together");
    let right_reset = state(
        &shown,
        std::slice::from_ref(&left),
        std::slice::from_ref(&right),
    );
    sole(&right_reset, &left, std::slice::from_ref(&left)).expect("no reads of the other");
}

/// A namespace or a name: short, with dots and prefixes of each other, so paths sort close.
fn part() -> impl Strategy<Value = String> {
    proptest::sample::select(vec!["a", "a.b", "ab", "b", "a\\.b", "a.", ".b"])
        .prop_map(str::to_owned)
}

proptest! {
    /// A range over the recorded paths finds exactly the tables a scan finds: a stream's own, and
    /// those under a shown name outside any namespace.
    #[test]
    fn a_range_finds_the_tables_a_scan_finds(
        paths in proptest::collection::vec(
            (proptest::option::of(part()), proptest::collection::vec(part(), 1..4)),
            0..24,
        ),
        namespace in proptest::option::of(part()),
        name in part(),
        other in (proptest::option::of(part()), part()),
    ) {
        let paths: Vec<TablePath> = paths
            .into_iter()
            .map(|(namespace, segments)| match namespace {
                Some(namespace) => TablePath::with_namespace(namespace, segments),
                None => TablePath::new(segments),
            }.expect("a valid path"))
            .collect();
        let state = state(&paths, &[], &[]);
        let stream = match &namespace {
            Some(namespace) => StreamName::with_namespace(namespace, &name),
            None => StreamName::new(&name),
        }.expect("a valid stream");
        let ranged: Vec<&TablePath> = super::own(&state, &stream).collect();
        let scanned: Vec<&TablePath> = state
            .tables
            .keys()
            .filter(|path| path.stream().as_ref() == Some(&stream))
            .collect();
        prop_assert_eq!(ranged, scanned);
        let shown = stream.to_string();
        let ranged: Vec<&TablePath> = super::under(&state, &shown).collect();
        let scanned: Vec<&TablePath> = state
            .tables
            .keys()
            .filter(|path| path.namespace().is_none() && path.segments().next() == Some(shown.as_str()))
            .collect();
        prop_assert_eq!(ranged, scanned);
        let other = match other {
            (Some(namespace), name) => StreamName::with_namespace(namespace, name),
            (None, name) => StreamName::new(name),
        }.expect("a valid stream");
        prop_assert_eq!(super::shows_as(&other, &shown), other.to_string() == shown);
    }
}
