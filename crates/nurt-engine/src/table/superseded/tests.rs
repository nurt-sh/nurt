use nurt_connector::{PipelineState, StreamName, StreamState, TablePath, TableState};

use super::{check, sole, tables};
use crate::error::codes;

fn namespaced() -> StreamName {
    StreamName::with_namespace("shop", "items").expect("a valid stream")
}

fn plain() -> StreamName {
    StreamName::new("shop.items").expect("a valid stream")
}

/// The paths an earlier build recorded for `shop.items`, under its shown name.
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
fn a_namespaced_stream_with_a_table_of_its_own_or_no_reads_loads() {
    let own = TablePath::of(&namespaced());
    let paths = [shown_paths().as_slice(), &[own]].concat();
    let state_of_its_own = state(&paths, &[namespaced()], &[]);
    check(&state_of_its_own, &namespaced()).expect("its own table is recorded");
    assert!(tables(&state_of_its_own, &namespaced()).is_empty());
    // Reset, it reads from its beginning: the tables under its shown name are another's.
    let reset = state(&shown_paths(), &[plain()], &[namespaced()]);
    check(&reset, &namespaced()).expect("it records no reads");
    // Recorded nowhere, it is a new stream.
    let new = state(&shown_paths(), &[plain()], &[]);
    check(&new, &namespaced()).expect("a new stream");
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
