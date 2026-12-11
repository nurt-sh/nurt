use nurt_connector::{PipelineState, StreamName, StreamState, TablePath, TableState};

use super::{ResetScope, family, recorded};
use crate::error::codes;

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
fn a_namespaced_stream_s_tables_include_those_recorded_under_its_shown_name_where_none_else_holds_them()
 {
    let shop_items = StreamName::with_namespace("shop", "items").expect("a valid stream");
    let dotted = StreamName::new("shop.items").expect("a valid stream");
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
    assert_eq!(family(&state, &shop_items), shown);
    state.resets.insert(dotted.clone());
    assert!(
        family(&state, &shop_items).is_empty(),
        "the dotted stream's"
    );
    assert_eq!(family(&state, &dotted), shown);
}

#[test]
fn a_reset_of_two_streams_shown_alike_drops_each_table_they_share_once() {
    let left = StreamName::with_namespace("public", "a.b").expect("a valid stream");
    let right = StreamName::with_namespace("public.a", "b").expect("a valid stream");
    let shared = path(None, &["public.a.b"]);
    let mut records = vec![
        nurt_connector::StateEntry::Names {
            table: shared.clone(),
            physical: "public_a_b".into(),
            names: nurt_connector::NameMap::default(),
        }
        .to_record(),
    ];
    for stream in [&left, &right] {
        let read = nurt_connector::StateEntry::Phase {
            stream: stream.clone(),
            phase: 1,
        };
        records.push(read.to_record());
    }
    let naming = crate::naming::Naming::new(nurt_connector::Capabilities::minimal().identifiers);
    let cleared = super::cleared(&records, &naming, &[left, right], ResetScope::Tables)
        .expect("both are reset");
    assert_eq!(
        cleared.drop_tables,
        [(Some(shared.clone()), "public_a_b".into())]
    );
    let names = nurt_connector::StateKey::Names(shared).encode();
    let deleting = |change: &&nurt_connector::StateChange| matches!(change, nurt_connector::StateChange::Delete(key) if *key == names);
    assert_eq!(cleared.state_delta.iter().filter(deleting).count(), 1);
}

#[test]
fn a_reset_of_tables_another_stream_s_reads_stand_on_is_refused_and_one_of_positions_is_not() {
    let dotted = StreamName::new("shop.items").expect("a valid stream");
    let namespaced = StreamName::with_namespace("shop", "items").expect("a valid stream");
    let mut records = vec![
        nurt_connector::StateEntry::Names {
            table: path(None, &["shop.items"]),
            physical: "shop_items".into(),
            names: nurt_connector::NameMap::default(),
        }
        .to_record(),
    ];
    for stream in [&dotted, &namespaced] {
        let read = nurt_connector::StateEntry::Phase {
            stream: stream.clone(),
            phase: 1,
        };
        records.push(read.to_record());
    }
    let naming = crate::naming::Naming::new(nurt_connector::Capabilities::minimal().identifiers);
    let reset = |scope| super::cleared(&records, &naming, std::slice::from_ref(&dotted), scope);
    let refused = reset(ResetScope::Tables)
        .err()
        .expect("the namespaced stream's reads stand on the tables it would drop");
    assert_eq!(refused.code(), Some(codes::STREAM_AMBIGUOUS));
    let positions = reset(ResetScope::Positions).expect("a reset of positions drops no table");
    assert!(positions.drop_tables.is_empty());
}
