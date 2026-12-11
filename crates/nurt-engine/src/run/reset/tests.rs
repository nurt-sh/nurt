use nurt_connector::{PipelineState, StreamName, StreamState, TablePath, TableState};

use super::{family, recorded};
use crate::error::codes;

fn namespaced() -> StreamName {
    StreamName::with_namespace("public", "orders").expect("a valid stream")
}

fn displayed_alike() -> StreamName {
    StreamName::new("public.orders").expect("a valid stream")
}

#[test]
fn a_stream_is_reset_by_its_own_name_never_by_one_displayed_as_it_is() {
    let mut state = PipelineState::default();
    state.streams.insert(namespaced(), StreamState::default());
    recorded(&state, &namespaced()).expect("recorded under its own name");
    // Displayed alike, recorded nowhere: its tables are another's.
    let refused = recorded(&state, &displayed_alike()).expect_err("not recorded");
    assert_eq!(refused.code(), Some(codes::STREAM_NOT_FOUND));
    // A reset marker records a stream too.
    let mut reset = PipelineState::default();
    reset.resets.insert(namespaced());
    recorded(&reset, &namespaced()).expect("recorded by its reset");
}

#[test]
fn streams_displayed_alike_are_each_reset_as_recorded() {
    let mut state = PipelineState::default();
    state.streams.insert(namespaced(), StreamState::default());
    state.resets.insert(displayed_alike());
    for stream in [namespaced(), displayed_alike()] {
        recorded(&state, &stream).expect("their tables are apart");
    }
}

/// The path of a table of the stream `name` in `namespace`, where there is one.
fn path(namespace: Option<&str>, segments: &[&str]) -> TablePath {
    match namespace {
        Some(namespace) => TablePath::with_namespace(namespace, segments),
        None => TablePath::new(segments),
    }
    .expect("a valid path")
}

#[test]
fn a_stream_s_tables_are_its_own_and_its_child_tables_in_its_namespace() {
    let paths = [
        path(None, &["public.orders"]),
        path(None, &["public.orders", "tags"]),
        path(Some("public"), &["orders"]),
        path(Some("public"), &["orders", "tags"]),
        path(None, &["orders"]),
        path(None, &["orders", "tags"]),
        path(None, &["shop"]),
        path(None, &["shop", "items"]),
        path(Some("shop"), &["items"]),
    ];
    let state = PipelineState {
        tables: paths
            .iter()
            .map(|path| (path.clone(), TableState::default()))
            .collect(),
        ..PipelineState::default()
    };
    let stream = |namespace: Option<&str>, name: &str| match namespace {
        Some(namespace) => StreamName::with_namespace(namespace, name),
        None => StreamName::new(name),
    };
    let families = [
        (stream(Some("public"), "orders"), &paths[2..4]),
        (stream(None, "public.orders"), &paths[0..2]),
        (stream(None, "orders"), &paths[4..6]),
        (stream(None, "shop"), &paths[6..8]),
        (stream(Some("shop"), "items"), &paths[8..9]),
    ];
    for (stream, tables) in families {
        let stream = stream.expect("a valid stream");
        let mut family = family(&state, &stream);
        family.sort();
        let mut expected = tables.to_vec();
        expected.sort();
        assert_eq!(family, expected, "{stream}");
    }
}
