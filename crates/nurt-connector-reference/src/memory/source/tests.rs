use std::num::NonZeroUsize;

use nurt_connector::codes::STREAM_NAME_INVALID;
use nurt_connector::{
    ConnectContext, ConnectorErrorKind, Cursor, Partition, PartitionId, Push, ReadRequest,
    SourceEvent, StreamName, StreamSpec, partition_channel, source_factory,
};
use serde_json::{Deserializer, Value, json};

use super::{MemorySource, Offset};

#[tokio::test]
async fn a_stream_named_as_no_stream_is_refused_as_every_source_refuses_one() {
    let config = json!({ "streams": { "left\u{202e}right": [{ "id": 0 }] } });
    let refused = source_factory::<MemorySource>()
        .connect(config, ConnectContext::new())
        .await
        .err()
        .expect("a name no stream takes");
    assert_eq!(
        (refused.kind(), refused.code()),
        (ConnectorErrorKind::Config, Some(STREAM_NAME_INVALID))
    );
    assert!(
        refused
            .to_string()
            .starts_with(r#"stream "left\u{202e}right": "#),
        "{refused}"
    );
}

#[tokio::test]
async fn a_page_as_large_as_a_number_holds_reads_the_rest_from_any_row() {
    let config = json!({
        "streams": { "rows": [{ "id": 0 }, { "id": 1 }, { "id": 2 }] },
        "page_size": usize::MAX,
    });
    let source = source_factory::<MemorySource>()
        .connect(config, ConnectContext::new())
        .await
        .unwrap();
    let (sink, mut feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    let request = ReadRequest::new(
        StreamName::new("rows").unwrap(),
        Partition::new(PartitionId::parse("all").unwrap()),
        Some(Cursor::encode(1, &Offset { next: 1 }).unwrap()),
    );
    let collect = async {
        let mut ids = Vec::new();
        while let Some(event) = feed.recv().await {
            if let SourceEvent::Push(Push::Json(bytes)) = event {
                for row in Deserializer::from_slice(&bytes).into_iter::<Value>() {
                    ids.push(row.unwrap()["id"].as_u64().unwrap());
                }
            }
        }
        ids
    };
    let (ended, ids) = tokio::join!(source.read(request, sink), collect);
    ended.expect("the read ends");
    assert_eq!(ids, [1, 2]);
}

/// The offsets the checkpoints of a read of three rows, a page each, from the start carry,
/// following where `follow` says.
async fn checkpointed(follow: bool) -> Vec<usize> {
    let config =
        json!({ "streams": { "rows": [{ "id": 0 }, { "id": 1 }, { "id": 2 }] }, "page_size": 1 });
    let source = source_factory::<MemorySource>()
        .connect(config, ConnectContext::new())
        .await
        .unwrap();
    let (sink, mut feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    let request = ReadRequest::new(StreamName::new("rows").unwrap(), Partition::single(), None)
        .following(follow);
    let collect = async {
        let mut offsets = Vec::new();
        while let Some(event) = feed.recv().await {
            if let SourceEvent::Checkpoint { cursor, .. } = event {
                offsets.push(cursor.decode::<Offset>(1).unwrap().next);
            }
        }
        offsets
    };
    let (read, offsets) = tokio::join!(source.read(request, sink), collect);
    read.unwrap();
    offsets
}

#[tokio::test]
async fn a_read_that_does_not_follow_ends_its_partition_done_and_a_following_one_at_a_cursor() {
    // Done: rows follow the last checkpoint.
    assert_eq!(checkpointed(false).await, [1, 2]);
    assert_eq!(checkpointed(true).await, [1, 2, 3]);
}

/// The ids of every row a read of `stream` from its beginning pushes, in order.
async fn read_ids(source: &dyn nurt_connector::Source, stream: StreamName) -> Vec<u64> {
    let (sink, mut feed) = partition_channel(NonZeroUsize::new(16).unwrap());
    let request = ReadRequest::new(stream, Partition::single(), None);
    let collect = async {
        let mut ids = Vec::new();
        while let Some(event) = feed.recv().await {
            if let SourceEvent::Push(Push::Json(bytes)) = event {
                for row in Deserializer::from_slice(&bytes).into_iter::<Value>() {
                    ids.push(row.unwrap()["id"].as_u64().unwrap());
                }
            }
        }
        ids
    };
    let (ended, ids) = tokio::join!(source.read(request, sink), collect);
    ended.expect("the read ends");
    ids
}

#[tokio::test]
async fn a_stream_in_a_namespace_is_offered_and_read_by_its_namespace_and_name() {
    let config = json!({
        "streams": { "shop.items": [{ "id": 0 }] },
        "namespaces": { "shop": { "items": [{ "id": 1 }, { "id": 2 }] } },
    });
    let source = source_factory::<MemorySource>()
        .connect(config, ConnectContext::new())
        .await
        .unwrap();
    let namespaced = StreamName::with_namespace("shop", "items").unwrap();
    let dotted = StreamName::new("shop.items").unwrap();
    let catalog = source.discover().await.unwrap();
    let offered: Vec<&StreamName> = catalog.iter().map(StreamSpec::name).collect();
    assert_eq!(offered, [&dotted, &namespaced]);
    assert_eq!(read_ids(&*source, namespaced).await, [1, 2]);
    assert_eq!(read_ids(&*source, dotted).await, [0]);
}

#[tokio::test]
async fn a_namespace_no_stream_may_have_is_refused_as_a_stream_s_name_is() {
    for (namespace, name) in [("", "items"), ("shop", ""), ("left\u{202e}right", "items")] {
        let config = json!({ "streams": {}, "namespaces": { namespace: { name: [] } } });
        let refused = source_factory::<MemorySource>()
            .connect(config, ConnectContext::new())
            .await
            .err()
            .expect("a namespace and name no stream takes");
        assert_eq!(
            (refused.kind(), refused.code()),
            (ConnectorErrorKind::Config, Some(STREAM_NAME_INVALID)),
            "{namespace:?} {name:?}"
        );
    }
}
