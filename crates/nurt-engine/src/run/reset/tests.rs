use nurt_connector::{
    Capabilities, NameMap, PipelineState, StateChange, StateEntry, StateKey, StateRecord,
    StreamName, StreamState, TablePath, TableState,
};

use super::{Cleared, ResetScope, family, recorded};
use crate::error::{Error, codes};
use crate::naming::Naming;

fn namespaced() -> StreamName {
    StreamName::with_namespace("public", "orders").expect("a valid stream")
}

fn shown_alike() -> StreamName {
    StreamName::new("public.orders").expect("a valid stream")
}

#[test]
fn a_stream_is_reset_by_its_own_name_never_by_one_shown_as_it_is() {
    let mut state = PipelineState::default();
    state.streams.insert(namespaced(), StreamState::default());
    recorded(&state, &namespaced()).expect("recorded under its own name");
    // Shown alike, recorded nowhere: its tables are another's.
    let refused = recorded(&state, &shown_alike()).expect_err("not recorded");
    assert_eq!(refused.code(), Some(codes::STREAM_NOT_FOUND));
    // A reset marker records a stream too.
    let mut reset = PipelineState::default();
    reset.resets.insert(namespaced());
    recorded(&reset, &namespaced()).expect("recorded by its reset");
}

#[test]
fn streams_shown_alike_are_each_reset_as_recorded() {
    let mut state = PipelineState::default();
    state.streams.insert(namespaced(), StreamState::default());
    state.resets.insert(shown_alike());
    for stream in [namespaced(), shown_alike()] {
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

#[test]
fn a_namespaced_stream_s_tables_are_never_those_of_the_stream_shown_as_it() {
    let shop_items = StreamName::with_namespace("shop", "items").expect("a valid stream");
    let dotted = StreamName::new("shop.items").expect("a valid stream");
    // The dotted stream's tables, which a run created before any position was committed, so
    // state records the stream nowhere.
    let shown = [
        path(None, &["shop.items"]),
        path(None, &["shop.items", "tags"]),
    ];
    let mut state = PipelineState {
        tables: shown
            .iter()
            .map(|path| (path.clone(), TableState::default()))
            .collect(),
        ..PipelineState::default()
    };
    state
        .streams
        .insert(shop_items.clone(), StreamState::default());
    assert!(
        family(&state, &shop_items).is_empty(),
        "the dotted stream's"
    );
    assert_eq!(family(&state, &dotted), shown);
}

/// The state records of a pipeline whose `streams` each read a phase, beside a table at `table`
/// named `physical`.
fn records(streams: &[&StreamName], table: &TablePath, physical: &str) -> Vec<StateRecord> {
    let names = StateEntry::Names {
        table: table.clone(),
        physical: physical.into(),
        names: NameMap::default(),
    };
    let reads = streams.iter().map(|stream| StateEntry::Phase {
        stream: (*stream).clone(),
        phase: 1,
    });
    std::iter::once(names)
        .chain(reads)
        .map(|entry| entry.to_record())
        .collect()
}

/// What resetting `streams` of `records` as `scope` clears, in a destination of minimal
/// capabilities.
fn cleared(
    records: &[StateRecord],
    streams: &[StreamName],
    scope: ResetScope,
) -> Result<Cleared, Error> {
    let naming = Naming::new(Capabilities::minimal().identifiers);
    super::cleared(records, &naming, streams, scope)
}

#[test]
fn a_reset_of_a_stream_s_tables_drops_them_whatever_a_stream_shown_as_it_reads() {
    let dotted = StreamName::new("shop.items").expect("a valid stream");
    let namespaced = StreamName::with_namespace("shop", "items").expect("a valid stream");
    let table = path(None, &["shop.items"]);
    let records = records(&[&dotted, &namespaced], &table, "shop_items");
    let reset = cleared(&records, std::slice::from_ref(&dotted), ResetScope::Tables)
        .expect("the tables are the dotted stream's alone");
    assert_eq!(reset.drop_tables, [(Some(table), "shop_items".into())]);
    let reset = cleared(
        &records,
        std::slice::from_ref(&namespaced),
        ResetScope::Tables,
    )
    .expect("the namespaced stream has no table");
    assert!(reset.drop_tables.is_empty());
}

#[test]
fn a_stream_named_twice_in_a_reset_drops_each_of_its_tables_once() {
    let orders = StreamName::new("orders").expect("a valid stream");
    let table = path(None, &["orders"]);
    let records = records(&[&orders], &table, "orders");
    let reset = cleared(&records, &[orders.clone(), orders], ResetScope::Tables)
        .expect("the stream is reset");
    assert_eq!(reset.drop_tables, [(Some(table.clone()), "orders".into())]);
    let names = StateKey::Names(table).encode();
    let deleting =
        |change: &&StateChange| matches!(change, StateChange::Delete(key) if *key == names);
    assert_eq!(reset.state_delta.iter().filter(deleting).count(), 1);
}
