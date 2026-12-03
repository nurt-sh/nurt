use std::time::Duration;

use proptest::prelude::*;
use schemars::{JsonSchema, schema_for};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{SizeText, SpanText, size, sized, span, spanned};

#[test]
fn sizes_and_spans_read_their_units_and_refuse_anything_else() {
    for (text, bytes) in [
        ("512MiB", 512 << 20),
        ("1", 1),
        ("64KiB", 65_536),
        ("0B", 0),
        ("3GiB", 3 << 30),
        ("2TiB", 2 << 40),
    ] {
        assert_eq!(size(text), Some(bytes), "{text}");
    }
    for text in [
        "",
        "MiB",
        "+5",
        "5 MiB",
        "5mib",
        "18446744073709551616",
        "17TiB0",
        "1TiBB",
        "-1",
        "1.5GiB",
        "16777216TiB",
    ] {
        assert_eq!(size(text), None, "{text}");
    }
    for (text, duration) in [
        ("10s", Duration::from_secs(10)),
        ("500ms", Duration::from_millis(500)),
        ("250us", Duration::from_micros(250)),
        ("5m", Duration::from_secs(300)),
        ("2h", Duration::from_secs(7_200)),
        ("7ns", Duration::from_nanos(7)),
    ] {
        assert_eq!(span(text), Some(duration), "{text}");
    }
    for text in [
        "10",
        "s",
        "1.5s",
        "-1s",
        "10 s",
        "10S",
        "+1s",
        "99999999999999999999999h",
    ] {
        assert_eq!(span(text), None, "{text}");
    }
}

#[test]
fn a_size_and_a_span_are_written_in_the_largest_unit_that_holds_them() {
    assert_eq!(sized(0), "0B");
    assert_eq!(sized(512 << 20), "512MiB");
    assert_eq!(sized((1 << 30) + 1), "1073741825B");
    assert_eq!(sized(3 << 40), "3TiB");
    assert_eq!(spanned(Duration::ZERO), "0s");
    assert_eq!(spanned(Duration::from_secs(600)), "10m");
    assert_eq!(spanned(Duration::from_millis(1_500)), "1500ms");
    assert_eq!(spanned(Duration::from_secs(7_200)), "2h");
}

proptest! {
    #[test]
    fn a_size_reads_back_as_it_was_written(bytes in any::<u64>()) {
        prop_assert_eq!(size(&sized(bytes)), Some(bytes));
    }

    #[test]
    fn a_span_reads_back_as_it_was_written(
        secs in 0..=u64::MAX / 4,
        nanos in 0..1_000_000_000_u32,
    ) {
        let duration = Duration::new(secs, nanos);
        prop_assert_eq!(span(&spanned(duration)), Some(duration));
    }
}

/// A connector's configuration, reading its timeouts and sizes as a document does.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
struct Config {
    #[serde(with = "super::duration")]
    #[schemars(with = "SpanText")]
    connect: Duration,
    #[serde(with = "super::bytes")]
    #[schemars(with = "SizeText")]
    buffer: u64,
    #[serde(default, with = "super::duration::option")]
    #[schemars(with = "Option<SpanText>")]
    idle: Option<Duration>,
    #[serde(default, with = "super::bytes::option")]
    #[schemars(with = "Option<SizeText>")]
    cap: Option<u64>,
}

fn config(connect: &Value) -> Result<Config, String> {
    let value = json!({ "connect": connect, "buffer": "1KiB" });
    serde_json::from_value(value).map_err(|error| error.to_string())
}

#[test]
fn a_configuration_reads_a_duration_and_a_size_as_a_document_does() {
    let config: Config = serde_json::from_value(json!({
        "connect": "10s",
        "buffer": "512MiB",
        "idle": "2m",
        "cap": 7,
    }))
    .expect("a valid configuration");
    assert_eq!(config.connect, Duration::from_secs(10));
    assert_eq!(config.buffer, 512 << 20);
    assert_eq!(config.idle, Some(Duration::from_secs(120)));
    assert_eq!(config.cap, Some(7));

    let config: Config = serde_json::from_value(json!({ "connect": "1h", "buffer": 0 }))
        .expect("the optional fields are absent");
    assert_eq!((config.idle, config.cap), (None, None));

    let written = serde_json::to_value(&config).expect("serializes");
    assert_eq!(written["connect"], "1h");
    assert_eq!(written["buffer"], "0B");
    assert_eq!(written["idle"], Value::Null);
}

#[test]
fn a_configuration_refuses_what_a_document_refuses_without_quoting_it() {
    assert_eq!(
        config(&json!("10s")).map(|c| c.connect),
        Ok(Duration::from_secs(10))
    );
    for refused in ["10", "10 s", "10S", "1.5s", "-1s"] {
        let message = config(&json!(refused)).expect_err(refused);
        assert_eq!(
            message,
            "invalid value: text, expected a duration such as 10s"
        );
    }
    for refused in [json!(10), json!(true), json!(1.5), json!(null)] {
        config(&refused).expect_err("not text");
    }
    let message = config(&json!(10)).expect_err("a bare number");
    assert!(
        message.starts_with("invalid type: an integer, expected a duration"),
        "{message}"
    );

    let value = json!({ "connect": "1s", "buffer": "1 KiB" });
    let message = serde_json::from_value::<Config>(value).expect_err("a spaced size");
    assert!(
        message
            .to_string()
            .starts_with("invalid value: text, expected a size such as 512MiB"),
        "{message}"
    );
    for refused in [json!(-1), json!(1.5), json!(true)] {
        let value = json!({ "connect": "1s", "buffer": refused });
        serde_json::from_value::<Config>(value).expect_err("not a size");
    }
}

#[test]
fn a_configuration_publishes_the_schema_of_the_document() {
    let schema = serde_json::to_value(schema_for!(Config)).expect("serializes");
    let properties = &schema["properties"];
    let defs = &schema["$defs"];
    let duration = json!({
        "description": "A duration: digits and one of ns, us, ms, s, m, h.",
        "type": "string",
        "pattern": "^[0-9]{1,29}(ns|us|ms|s|m|h)$"
    });
    let size = json!({
        "description": "Bytes: a whole number, or digits and one of B, KiB, MiB, GiB, TiB.",
        "anyOf": [
            { "type": "integer", "minimum": 0 },
            { "type": "string", "pattern": "^[0-9]{1,20}(B|KiB|MiB|GiB|TiB)?$" }
        ]
    });
    assert_eq!(properties["connect"], json!({ "$ref": "#/$defs/Duration" }));
    assert_eq!(properties["buffer"], json!({ "$ref": "#/$defs/Size" }));
    assert_eq!(defs["Duration"], duration);
    assert_eq!(defs["Size"], size);
    assert_eq!(schema["required"], json!(["connect", "buffer"]));
}
