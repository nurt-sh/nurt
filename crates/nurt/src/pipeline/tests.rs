use std::path::PathBuf;

use super::Placement;

#[test]
fn a_placement_says_where_its_connector_runs_and_an_endpoint_only_by_its_host_and_port() {
    assert_eq!(
        Placement::of(nurt_host::Placement::InProcess),
        Placement::InProcess
    );
    let path = PathBuf::from("/opt/nurt/bin/nurt-connector-sqlite");
    let spawned = nurt_host::Placement::Process { path: path.clone() };
    assert_eq!(Placement::of(spawned), Placement::Process { path });
    let listening = nurt_host::Placement::Remote {
        endpoint: "grpcs://db.example:7443".to_owned(),
    };
    let shown = Placement::Remote {
        endpoint: "db.example:7443".to_owned(),
    };
    assert_eq!(Placement::of(listening), shown);
    let unusable = nurt_host::Placement::Remote {
        endpoint: "grpcs://user:CANARY@db.example:7443".to_owned(),
    };
    let Placement::Remote { endpoint } = Placement::of(unusable) else {
        panic!("a remote placement");
    };
    assert!(!endpoint.contains("CANARY"), "{endpoint}");
}

#[test]
fn a_builder_sets_each_part_of_its_document() {
    use std::time::Duration;

    use crate::{
        Commit, Connector, Defaults, Document, Pipeline, ReadMode, Resources, Retry, Side, Stream,
        Until,
    };

    let side = || Side::new(Connector::new("a.b"));
    let builder = Pipeline::builder("p", side(), side())
        .stream(Stream::new("s"))
        .defaults(Defaults::new().read(ReadMode::Cdc))
        .commit(Commit::new().rows(5))
        .resources(Resources::new().writers(2))
        .retry(Retry::new().initial(Duration::from_secs(1)))
        .until(Until::Forever);
    let mut document = Document::new("p", side(), side());
    document.streams = vec![Stream::new("s")];
    document.defaults = Defaults::new().read(ReadMode::Cdc);
    document.commit = Some(Commit::new().rows(5));
    document.resources = Resources::new().writers(2);
    document.retry = Some(Retry::new().initial(Duration::from_secs(1)));
    document.until = Until::Forever;
    assert_eq!(builder.document(), &document);
    assert_eq!(
        Pipeline::from_document(document.clone()).document(),
        &document
    );
}

#[tokio::test(start_paused = true)]
async fn a_reset_refuses_text_no_stream_shows_as_before_it_places_anything() {
    use crate::{Code, Connector, Host, ResetScope, Side};

    // No host places a connector of this id: the refusal comes first.
    let side = || Side::new(Connector::new("io.test.unplaced"));
    let builder = super::Pipeline::builder("unnamed", side(), side());
    let host = Host::new();
    let long = "n".repeat(300);
    for unnamed in ["", "bad\u{7}", long.as_str()] {
        let refused = builder
            .reset(&host, [unnamed], ResetScope::Tables)
            .await
            .expect_err("no stream shows as it");
        assert_eq!(
            refused.code().map(Code::as_str),
            Some("stream_invalid"),
            "{unnamed:?}"
        );
    }
    let refused = builder
        .reset(&host, ["users"], ResetScope::Tables)
        .await
        .expect_err("the destination is placed");
    assert_ne!(refused.code().map(Code::as_str), Some("stream_invalid"));
}

#[tokio::test(start_paused = true)]
async fn a_reset_names_a_stream_it_finds_nothing_of_as_it_was_named() {
    use nurt_connector_reference::MemoryDestination;

    use crate::{Code, Connector, Host, ResetScope, Side, StreamName, StreamSelector};

    let destination = Side::new(Connector::new("sh.nurt.memory"))
        .config(serde_json::json!({ "store": "identity" }));
    let source = Side::new(Connector::new("io.test.unplaced"));
    let builder = super::Pipeline::builder("identity", source, destination);
    let host = Host::new().destination::<MemoryDestination>();
    let identity = StreamName::with_namespace("sales", "orders").expect("a stream's name");
    let named: [StreamSelector; 3] = [identity.into(), "sales.orders".into(), "a.b.c".into()];
    for selector in named {
        let shown = selector.to_string();
        let refused = builder
            .reset(&host, [selector], ResetScope::Positions)
            .await
            .expect_err("never committed");
        assert_eq!(refused.code().map(Code::as_str), Some("stream_not_found"));
        assert_eq!(refused.stream(), Some(shown.as_str()));
    }
}
