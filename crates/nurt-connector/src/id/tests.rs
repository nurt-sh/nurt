use proptest::prelude::*;

use super::{ConnectorId, Epoch, IdError, PartitionId, PipelineId, StreamName, TablePath};
use crate::LimitExceeded;
use crate::limits::{
    MAX_CONNECTOR_ID_BYTES, MAX_PARTITION_ID_BYTES, MAX_PIPELINE_ID_BYTES, MAX_STREAM_NAME_BYTES,
    MAX_TABLE_PATH_SEGMENT_BYTES,
};

#[test]
fn text_ids_accept_values_at_their_length_limit() {
    let longest = "x".repeat(128);
    assert_eq!(
        PipelineId::parse(longest.clone()).unwrap().as_str(),
        longest
    );
}

/// Each identifier's refusal of `text`, by the kind its refusal names.
type Parse = fn(&str) -> Result<(), IdError>;

#[test]
fn every_identifier_is_held_to_its_limit_and_one_past_it_is_refused_naming_the_limit() {
    let parsers: [(&str, usize, Parse); 6] = [
        ("pipeline id", MAX_PIPELINE_ID_BYTES, |text| {
            PipelineId::parse(text).map(drop)
        }),
        ("connector id", MAX_CONNECTOR_ID_BYTES, |text| {
            ConnectorId::parse(text).map(drop)
        }),
        ("partition id", MAX_PARTITION_ID_BYTES, |text| {
            PartitionId::parse(text).map(drop)
        }),
        ("stream name", MAX_STREAM_NAME_BYTES, |text| {
            StreamName::with_namespace("public", text).map(drop)
        }),
        ("stream namespace", MAX_STREAM_NAME_BYTES, |text| {
            StreamName::with_namespace(text, "orders").map(drop)
        }),
        ("table path segment", MAX_TABLE_PATH_SEGMENT_BYTES, |text| {
            TablePath::new(["orders", text]).map(drop)
        }),
    ];
    for (kind, most, parse) in parsers {
        assert_eq!(parse(&"x".repeat(most)), Ok(()), "{kind}");
        let refused = parse(&"x".repeat(most + 1)).unwrap_err();
        let name = format!("{kind} bytes");
        let IdError::TooLong { kind: said, limit } = refused else {
            panic!("{kind}: {refused:?}");
        };
        assert_eq!(
            (said, limit.name, limit.limit, limit.actual),
            (
                kind,
                name.as_str(),
                u64::try_from(most).unwrap(),
                u64::try_from(most + 1).unwrap()
            )
        );
        assert_eq!(
            refused.limit(),
            Some(limit),
            "{kind}: a refusal for length says its limit"
        );
    }
    assert_eq!((MAX_PARTITION_ID_BYTES, MAX_STREAM_NAME_BYTES), (256, 256));
    assert_eq!((MAX_PIPELINE_ID_BYTES, MAX_CONNECTOR_ID_BYTES), (128, 128));
    let other = [
        PartitionId::parse("").unwrap_err(),
        PartitionId::parse("a\nb").unwrap_err(),
    ];
    for refused in other {
        assert_eq!(refused.limit(), None, "{refused:?}");
    }
}

#[test]
fn text_ids_accept_their_alphabets() {
    assert_eq!(
        PipelineId::parse("orders-prod_2.v1").unwrap().as_str(),
        "orders-prod_2.v1"
    );
    assert_eq!(
        ConnectorId::parse("sh.nurt.postgres").unwrap().to_string(),
        "sh.nurt.postgres"
    );
    assert_eq!(
        PartitionId::parse("ctid 0..1000 ✓").unwrap().as_str(),
        "ctid 0..1000 ✓"
    );
    assert_eq!(PartitionId::whole(), PartitionId::parse("whole").unwrap());
}

#[test]
fn text_ids_reject_what_their_alphabets_exclude() {
    let cases = [
        (
            PipelineId::parse("").unwrap_err(),
            IdError::Empty {
                kind: "pipeline id",
            },
        ),
        (
            PipelineId::parse("orders prod").unwrap_err(),
            IdError::InvalidChar {
                kind: "pipeline id",
                character: ' ',
            },
        ),
        (
            PipelineId::parse("x".repeat(129)).unwrap_err(),
            IdError::TooLong {
                kind: "pipeline id",
                limit: LimitExceeded::new("pipeline id bytes", 128_u64, 129_u64),
            },
        ),
        (
            ConnectorId::parse("sh.Nurt").unwrap_err(),
            IdError::InvalidChar {
                kind: "connector id",
                character: 'N',
            },
        ),
        (
            PartitionId::parse("a\nb").unwrap_err(),
            IdError::InvalidChar {
                kind: "partition id",
                character: '\n',
            },
        ),
    ];
    for (actual, expected) in cases {
        assert_eq!(actual, expected);
    }
}

#[test]
fn identifiers_refuse_characters_that_hide_or_reorder_what_is_around_them() {
    for hidden in [
        '\u{202e}',
        '\u{200b}',
        '\u{feff}',
        '\u{2028}',
        '\u{e0041}',
        '\u{a0}',
    ] {
        let name = format!("orders{hidden}");
        let refused = IdError::InvalidChar {
            kind: "stream name",
            character: hidden,
        };
        assert_eq!(StreamName::new(&name).unwrap_err(), refused, "{hidden:?}");
        assert!(PartitionId::parse(&name).is_err(), "{hidden:?}");
        assert!(TablePath::new([name.as_str()]).is_err(), "{hidden:?}");
    }
    assert!(StreamName::new("zamówienia ze sklepu").is_ok());
}

#[test]
fn a_refusal_quotes_the_character_it_refuses_as_the_sdk_quotes_a_name() {
    for character in [
        '"', ' ', '\u{202e}', '\u{200b}', '\u{a0}', '\u{2028}', '\u{1b}',
    ] {
        let said = PipelineId::parse(format!("a{character}"))
            .unwrap_err()
            .to_string();
        let quoted = crate::in_quotes(character);
        assert!(said.contains(&quoted), "{quoted} in {said}");
        if crate::text::deceives(character) {
            assert!(!said.contains(character), "{character:?} raw in {said:?}");
        }
    }
}

#[test]
fn ids_deserialize_only_when_valid() {
    let valid: PipelineId = serde_json::from_str("\"orders\"").unwrap();
    assert_eq!(valid.as_str(), "orders");
    assert!(serde_json::from_str::<PipelineId>("\"has space\"").is_err());
    assert!(serde_json::from_str::<TablePath>("[]").is_err());
}

#[test]
fn stream_names_deserialize_only_when_valid() {
    let valid = StreamName::with_namespace("public", "orders").unwrap();
    let json = serde_json::to_string(&valid).unwrap();
    assert_eq!(serde_json::from_str::<StreamName>(&json).unwrap(), valid);
    for invalid in [
        r#"{"namespace":null,"name":""}"#,
        r#"{"namespace":"","name":"orders"}"#,
        r#"{"namespace":null,"name":"\u001b[31m"}"#,
    ] {
        assert!(
            serde_json::from_str::<StreamName>(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn stream_names_display_with_their_namespace() {
    assert_eq!(StreamName::new("orders").unwrap().to_string(), "orders");
    let qualified = StreamName::with_namespace("public", "orders").unwrap();
    assert_eq!(qualified.to_string(), "public.orders");
    assert_eq!(qualified.namespace(), Some("public"));
    assert_eq!(qualified.name(), "orders");
    assert!(StreamName::with_namespace("", "orders").is_err());
}

#[test]
fn table_paths_need_at_least_one_valid_segment() {
    assert_eq!(
        TablePath::new(["orders", "items"]).unwrap().to_string(),
        "orders/items"
    );
    assert_eq!(
        TablePath::new(Vec::<&str>::new()).unwrap_err(),
        IdError::Empty { kind: "table path" }
    );
    assert!(TablePath::new(["orders", ""]).is_err());
}

#[test]
fn a_path_outside_any_namespace_is_stored_as_its_segments() {
    for (path, json) in [
        (TablePath::new(["orders"]).unwrap(), r#"["orders"]"#),
        (
            TablePath::new(["orders", "lines"]).unwrap(),
            r#"["orders","lines"]"#,
        ),
        (
            TablePath::of(&StreamName::new("shop.items").unwrap()),
            r#"["shop.items"]"#,
        ),
    ] {
        assert_eq!(serde_json::to_string(&path).unwrap(), json);
        assert_eq!(serde_json::from_str::<TablePath>(json).unwrap(), path);
        assert_eq!(path.namespace(), None);
    }
}

#[test]
fn a_path_in_a_namespace_is_stored_as_its_namespace_and_segments() {
    let path = TablePath::with_namespace("shop", ["items", "tags"]).unwrap();
    let json = r#"{"namespace":"shop","segments":["items","tags"]}"#;
    assert_eq!(serde_json::to_string(&path).unwrap(), json);
    assert_eq!(serde_json::from_str::<TablePath>(json).unwrap(), path);
    nurt_testkit::required::every_member_required::<TablePath>(
        &serde_json::to_value(&path).unwrap(),
    );
}

#[test]
fn a_table_path_in_any_other_form_is_refused() {
    for stray in [
        r#"{"namespace":null,"segments":["items"]}"#,
        r#"{"segments":["items"]}"#,
        r#"{"namespace":"shop"}"#,
        r#"{"namespace":"shop","segments":["items"],"level":1}"#,
        r#"{"namespace":"shop","namespace":"shop","segments":["items"]}"#,
        r#"{"namespace":"","segments":["items"]}"#,
        r#"{"namespace":"\u001b[31m","segments":["items"]}"#,
        r#"{"namespace":"shop","segments":[]}"#,
        r#"{"namespace":"shop","segments":[""]}"#,
        r#"["shop",["items"]]"#,
        r#"[["items"],"shop"]"#,
        r#""items""#,
        "null",
    ] {
        assert!(serde_json::from_str::<TablePath>(stray).is_err(), "{stray}");
    }
}

#[test]
fn a_value_of_another_kind_is_refused_as_no_table_path() {
    for (value, said) in [
        ("7", "invalid type: integer `7`"),
        (r#""items""#, r#"invalid type: string "items""#),
        ("true", "invalid type: boolean `true`"),
    ] {
        let refused = serde_json::from_str::<TablePath>(value).unwrap_err();
        assert_eq!(
            refused.to_string(),
            format!(
                "{said}, expected a table path: its segments, or its namespace and segments at \
                 line 1 column {}",
                value.len()
            ),
            "{value}"
        );
    }
}

#[test]
fn a_stream_s_table_path_is_its_namespace_and_name() {
    let namespaced = TablePath::of(&StreamName::with_namespace("shop", "items").unwrap());
    assert_eq!(namespaced.namespace(), Some("shop"));
    assert_eq!(namespaced.segments().collect::<Vec<_>>(), ["items"]);
    assert_eq!(
        namespaced,
        TablePath::with_namespace("shop", ["items"]).unwrap()
    );
    assert_eq!(
        TablePath::of(&StreamName::new("orders").unwrap()),
        TablePath::new(["orders"]).unwrap()
    );
    let longest = "x".repeat(MAX_STREAM_NAME_BYTES);
    assert_eq!(
        TablePath::of(&StreamName::with_namespace(&longest, &longest).unwrap()),
        TablePath::with_namespace(&longest, [&longest]).unwrap(),
        "every stream's name is a table path's segment, and its namespace a path's"
    );
}

#[test]
fn streams_shown_alike_and_a_namespace_beside_a_child_table_are_distinct_paths() {
    let paths = [
        TablePath::of(&StreamName::with_namespace("shop", "items").unwrap()),
        TablePath::of(&StreamName::new("shop.items").unwrap()),
        TablePath::of(&StreamName::new("shop").unwrap())
            .child(["items"])
            .unwrap(),
        TablePath::of(&StreamName::with_namespace("public", "a.b").unwrap()),
        TablePath::of(&StreamName::with_namespace("public.a", "b").unwrap()),
    ];
    let distinct: std::collections::BTreeSet<&TablePath> = paths.iter().collect();
    assert_eq!(distinct.len(), paths.len(), "{paths:?}");
}

#[test]
fn a_child_table_s_path_keeps_its_stream_s_namespace() {
    let items = TablePath::of(&StreamName::with_namespace("shop", "items").unwrap());
    let tags = items.child(["tags"]).unwrap();
    assert_eq!(
        tags,
        TablePath::with_namespace("shop", ["items", "tags"]).unwrap()
    );
    assert_eq!(
        tags.child(["a\\.b", "c"]).unwrap(),
        TablePath::with_namespace("shop", ["items", "tags", "a\\.b", "c"]).unwrap()
    );
    assert_eq!(
        TablePath::new(["orders"])
            .unwrap()
            .child(["lines"])
            .unwrap(),
        TablePath::new(["orders", "lines"]).unwrap()
    );
    assert!(items.child([""]).is_err());
}

#[test]
fn a_table_path_tells_the_stream_whose_table_it_is_or_is_below() {
    for stream in [
        StreamName::with_namespace("shop", "items").unwrap(),
        StreamName::new("shop.items").unwrap(),
        StreamName::new("orders").unwrap(),
    ] {
        let own = TablePath::of(&stream);
        assert_eq!(own.stream().as_ref(), Some(&stream));
        let child = own.child(["tags", "a\\.b"]).unwrap();
        assert_eq!(
            child.stream(),
            Some(stream),
            "a child table's is its stream's"
        );
    }
    let unnamed = TablePath::new(["x".repeat(257)]).unwrap();
    assert_eq!(unnamed.stream(), None, "no stream's name is that long");
}

#[test]
fn a_table_path_shows_its_namespace_as_its_stream_does() {
    let tags = TablePath::with_namespace("shop", ["items", "tags"]).unwrap();
    assert_eq!(tags.to_string(), "shop.items/tags");
    assert_eq!(
        TablePath::new(["orders", "lines"]).unwrap().to_string(),
        "orders/lines"
    );
}

#[test]
fn a_table_path_segment_holds_its_deepest_keys_of_the_most_bytes_each_escaped_and_joined() {
    let keys = usize::try_from(nurt_wire::limits::NESTING_DEPTH).unwrap();
    let key = "\\.".repeat(crate::limits::MAX_TABLE_PATH_KEY_BYTES);
    let longest = vec![key; keys].join(".");
    assert_eq!(longest.len(), MAX_TABLE_PATH_SEGMENT_BYTES);
    assert!(TablePath::new(["orders", longest.as_str()]).is_ok());
    let longer = format!("{longest}k");
    assert!(TablePath::new(["orders", longer.as_str()]).is_err());
}

#[test]
fn counters_advance_by_one_and_never_past_their_largest() {
    assert_eq!(Epoch(u64::MAX).next(), None);
    assert_eq!(Epoch(4).next(), Some(Epoch(5)));
}

/// A table path segment: any text a reader is shown as it is.
fn segment() -> impl Strategy<Value = String> {
    "[\\p{L}\\p{N}\\p{P}\\p{S} ]{1,20}".prop_filter("shown as it is", |segment| {
        !segment.chars().any(crate::text::deceives)
    })
}

proptest! {
    #[test]
    fn parsed_ids_round_trip_through_json(text in "[A-Za-z0-9._-]{1,128}") {
        let id = PipelineId::parse(&text).unwrap();
        let json = serde_json::to_string(&id).unwrap();
        prop_assert_eq!(&json, &serde_json::to_string(&text).unwrap());
        prop_assert_eq!(serde_json::from_str::<PipelineId>(&json).unwrap(), id);
    }

    #[test]
    fn table_paths_round_trip_through_json(
        namespace in proptest::option::of(segment()),
        segments in proptest::collection::vec(segment(), 1..5),
    ) {
        let path = match &namespace {
            Some(namespace) => TablePath::with_namespace(namespace, &segments).unwrap(),
            None => TablePath::new(&segments).unwrap(),
        };
        let json = serde_json::to_string(&path).unwrap();
        prop_assert_eq!(serde_json::from_str::<TablePath>(&json).unwrap(), path.clone());
        prop_assert_eq!(path.namespace(), namespace.as_deref());
        prop_assert!(path.segments().eq(segments.iter().map(String::as_str)));
        if namespace.is_none() {
            prop_assert_eq!(json, serde_json::to_string(&segments).unwrap());
        }
    }
}

#[test]
fn a_stream_name_lacking_any_member_it_writes_is_refused() {
    for name in [
        StreamName::new("orders").unwrap(),
        StreamName::with_namespace("public", "orders").unwrap(),
    ] {
        nurt_testkit::required::every_member_required::<StreamName>(
            &serde_json::to_value(&name).unwrap(),
        );
    }
}
