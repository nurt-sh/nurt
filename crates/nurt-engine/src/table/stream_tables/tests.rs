use nurt_connector::{PipelineState, StreamName, TablePath, TableState};
use proptest::prelude::*;

/// State recording tables at `paths`.
fn state(paths: &[TablePath]) -> PipelineState {
    PipelineState {
        tables: paths
            .iter()
            .map(|path| (path.clone(), TableState::default()))
            .collect(),
        ..PipelineState::default()
    }
}

/// A namespace or a name: short, with dots and prefixes of each other, so paths sort close.
fn part() -> impl Strategy<Value = String> {
    proptest::sample::select(vec!["a", "a.b", "ab", "b", "a\\.b", "a.", ".b"])
        .prop_map(str::to_owned)
}

proptest! {
    /// A range over the recorded paths finds exactly the tables a scan finds of a stream's own.
    #[test]
    fn a_range_finds_the_tables_a_scan_finds(
        paths in proptest::collection::vec(
            (proptest::option::of(part()), proptest::collection::vec(part(), 1..4)),
            0..24,
        ),
        namespace in proptest::option::of(part()),
        name in part(),
    ) {
        let paths: Vec<TablePath> = paths
            .into_iter()
            .map(|(namespace, segments)| match namespace {
                Some(namespace) => TablePath::with_namespace(namespace, segments),
                None => TablePath::new(segments),
            }.expect("a valid path"))
            .collect();
        let state = state(&paths);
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
    }
}
