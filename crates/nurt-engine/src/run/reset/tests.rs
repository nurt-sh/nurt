use nurt_connector::{
    Capabilities, NameMap, PipelineState, StateChange, StateEntry, StateKey, StateRecord,
    StreamName, StreamState, TablePath, TableState,
};
use proptest::prelude::*;

use super::{Cleared, ResetScope, StreamSelector, family};
use crate::error::{Code, Error, codes};
use crate::naming::Naming;

fn namespaced() -> StreamName {
    StreamName::with_namespace("public", "orders").expect("a valid stream")
}

fn shown_alike() -> StreamName {
    StreamName::new("public.orders").expect("a valid stream")
}

/// The stream `selector` names of those `state` records, or the code refusing it.
fn recorded(
    state: &PipelineState,
    selector: impl Into<StreamSelector>,
) -> Result<StreamName, Code> {
    selector
        .into()
        .recorded(state)
        .map_err(|refused| refused.code().expect("a reset's refusal has a code"))
}

#[test]
fn a_stream_is_reset_by_its_own_name_never_by_one_shown_as_it_is() {
    let mut state = PipelineState::default();
    state.streams.insert(namespaced(), StreamState::default());
    assert_eq!(recorded(&state, namespaced()), Ok(namespaced()));
    // Shown alike, recorded nowhere: its tables are another's.
    assert_eq!(
        recorded(&state, shown_alike()),
        Err(codes::STREAM_NOT_FOUND)
    );
    // A reset marker records a stream too.
    let mut reset = PipelineState::default();
    reset.resets.insert(namespaced());
    assert_eq!(recorded(&reset, namespaced()), Ok(namespaced()));
}

#[test]
fn a_mark_of_a_stream_s_source_records_no_stream() {
    let mut state = PipelineState::default();
    state.unreplayable.insert(namespaced());
    assert_eq!(recorded(&state, namespaced()), Err(codes::STREAM_NOT_FOUND));
    assert_eq!(
        recorded(&state, "public.orders"),
        Err(codes::STREAM_NOT_FOUND)
    );
}

#[test]
fn streams_shown_alike_are_each_reset_by_identity_and_neither_by_the_name_they_show() {
    let mut state = PipelineState::default();
    state.streams.insert(namespaced(), StreamState::default());
    state.resets.insert(shown_alike());
    for stream in [namespaced(), shown_alike()] {
        assert_eq!(recorded(&state, stream.clone()), Ok(stream));
    }
    assert_eq!(
        recorded(&state, "public.orders"),
        Err(codes::STREAM_AMBIGUOUS)
    );
}

#[test]
fn an_ambiguous_shown_name_is_refused_naming_each_recorded_stream_by_its_identity() {
    let within =
        |namespace, name| StreamName::with_namespace(namespace, name).expect("a valid stream");
    let mut state = PipelineState::default();
    state
        .streams
        .insert(within("a.b", "c"), StreamState::default());
    state.resets.insert(within("a", "b.c"));
    let bare = StreamName::new("a.b.c").expect("a valid stream");
    state.streams.insert(bare, StreamState::default());
    let refused = StreamSelector::from("a.b.c")
        .recorded(&state)
        .expect_err("three streams show as it");
    assert_eq!(refused.code(), Some(codes::STREAM_AMBIGUOUS));
    // Its user is told each identity, by which a reset names a stream apart from another.
    let said = refused.to_string();
    for identity in [
        "`c` in namespace `a.b`",
        "`b.c` in namespace `a`",
        "`a.b.c` in no namespace",
    ] {
        assert!(said.contains(identity), "{said}");
    }
}

#[test]
fn a_shown_name_is_the_one_recorded_stream_that_shows_as_it() {
    let recorded_streams = [
        StreamName::with_namespace("a.b", "c"),
        StreamName::with_namespace("shop", "items"),
        StreamName::new("orders"),
        StreamName::new("x.y"),
    ];
    let mut state = PipelineState::default();
    for stream in recorded_streams {
        let stream = stream.expect("a valid stream");
        state.streams.insert(stream, StreamState::default());
    }
    let named = |namespace: Option<&str>, name: &str| {
        Ok(match namespace {
            Some(namespace) => StreamName::with_namespace(namespace, name),
            None => StreamName::new(name),
        }
        .expect("a valid stream"))
    };
    let cases = [
        ("a.b.c", named(Some("a.b"), "c")),
        ("shop.items", named(Some("shop"), "items")),
        ("orders", named(None, "orders")),
        ("x.y", named(None, "x.y")),
        ("items", Err(codes::STREAM_NOT_FOUND)),
        ("shop", Err(codes::STREAM_NOT_FOUND)),
        ("a.b", Err(codes::STREAM_NOT_FOUND)),
        ("", Err(codes::STREAM_NOT_FOUND)),
    ];
    for (shown, expected) in cases {
        assert_eq!(recorded(&state, shown), expected, "{shown:?}");
    }
}

#[test]
fn a_refused_shown_name_is_named_as_it_was_given() {
    let state = PipelineState::default();
    let refused = StreamSelector::from("public.orders")
        .recorded(&state)
        .expect_err("nothing recorded");
    assert_eq!(
        refused.stream().map(ToString::to_string).as_deref(),
        Some("public.orders")
    );
    let refused = StreamSelector::from(namespaced())
        .recorded(&state)
        .expect_err("nothing recorded");
    assert_eq!(refused.stream(), Some(&namespaced()));
}

/// A namespace or a name: short, with dots, so different streams can show alike.
fn parts() -> impl Strategy<Value = String> {
    prop_oneof![Just("a"), Just("b"), Just("a.b"), Just("b.a")].prop_map(str::to_owned)
}

fn streams() -> impl Strategy<Value = StreamName> {
    (proptest::option::of(parts()), parts()).prop_map(|(namespace, name)| {
        match namespace {
            Some(namespace) => StreamName::with_namespace(namespace, name),
            None => StreamName::new(name),
        }
        .expect("a valid stream")
    })
}

proptest! {
    /// A shown name names the stream state records whose display it is, where exactly one is.
    #[test]
    fn a_shown_name_resolves_as_the_recorded_streams_displays_say(
        recorded_streams in proptest::collection::btree_set(streams(), 0..5),
        reset_streams in proptest::collection::btree_set(streams(), 0..3),
        shown in streams(),
    ) {
        let mut state = PipelineState::default();
        for stream in &recorded_streams {
            state.streams.insert(stream.clone(), StreamState::default());
        }
        state.resets.extend(reset_streams.iter().cloned());
        let shown = shown.to_string();
        let showing: std::collections::BTreeSet<&StreamName> = recorded_streams
            .iter()
            .chain(&reset_streams)
            .filter(|stream| stream.to_string() == shown)
            .collect();
        let expected = match showing.len() {
            0 => Err(codes::STREAM_NOT_FOUND),
            1 => Ok(showing.into_iter().next().cloned().expect("one stream")),
            _ => Err(codes::STREAM_AMBIGUOUS),
        };
        prop_assert_eq!(recorded(&state, shown.as_str()), expected);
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
    let selected: Vec<StreamSelector> = streams.iter().cloned().map(StreamSelector::from).collect();
    super::cleared(records, &naming, &selected, scope).map(|(_, cleared)| cleared)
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

#[test]
fn every_stream_named_is_found_and_checked_in_the_order_named_before_anything_changes() {
    let orders = StreamName::new("orders").expect("a valid stream");
    let events = StreamName::new("events").expect("a valid stream");
    let missing = StreamName::new("missing").expect("a valid stream");
    let table = path(None, &["orders"]);
    let mut records = records(&[&orders, &events], &table, "orders");
    let mark = StateEntry::Unreplayable {
        stream: events.clone(),
    };
    records.push(mark.to_record());
    let code = |streams: &[StreamName]| {
        cleared(&records, streams, ResetScope::Positions)
            .map(|_| ())
            .map_err(|refused| refused.code())
    };
    assert_eq!(code(std::slice::from_ref(&orders)), Ok(()));
    let unreplayable = Err(Some(codes::RESET_UNREPLAYABLE));
    let not_found = Err(Some(codes::STREAM_NOT_FOUND));
    assert_eq!(code(&[orders.clone(), events.clone()]), unreplayable);
    assert_eq!(code(&[events.clone(), missing.clone()]), unreplayable);
    assert_eq!(code(&[missing, events]), not_found);
}

#[test]
fn a_reset_reports_each_stream_by_its_identity_in_the_order_named() {
    let namespaced = namespaced();
    let orders = StreamName::new("orders").expect("a valid stream");
    let table = path(None, &["orders"]);
    let records = records(&[&namespaced, &orders], &table, "orders");
    let naming = Naming::new(Capabilities::minimal().identifiers);
    let selected = [
        StreamSelector::from("orders"),
        StreamSelector::from("public.orders"),
    ];
    let (streams, _) = super::cleared(&records, &naming, &selected, ResetScope::Positions)
        .expect("both are recorded");
    assert_eq!(streams, [orders, namespaced]);
}
