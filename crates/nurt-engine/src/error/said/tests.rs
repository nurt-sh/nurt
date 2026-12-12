use crate::error::{Code, ErrorKind, ErrorReport, Origin};

fn report(origin: Origin, code: Option<&'static str>, connector: [Option<&str>; 2]) -> ErrorReport {
    let [connector_code, connector_hint] = connector.map(|text| text.map(str::to_owned));
    ErrorReport {
        kind: ErrorKind::Config,
        origin,
        stream: None,
        code: code.map(Code::new),
        connector_code,
        connector_hint,
        message: "placing the source: connector `x` did not connect".to_owned(),
        causes: Vec::new(),
        retryable: false,
    }
}

fn said(report: &ErrorReport) -> Vec<String> {
    let said = report.said();
    said.iter()
        .map(|said| format!("{}: {}", said.label, said.text))
        .collect()
}

#[test]
fn each_code_is_named_by_who_gave_it_the_connector_s_beside_its_hint_and_first() {
    let both = [Some("cursor_null"), Some("give it NOT NULL")];
    let cases: [(ErrorReport, &[&str]); 6] = [
        (
            report(Origin::Source, Some("handshake_failed"), both),
            &[
                "the source's code: cursor_null",
                "the source's hint: give it NOT NULL",
                "the host's code: handshake_failed",
            ],
        ),
        (
            report(Origin::Destination, None, [Some("table_owned"), None]),
            &["the destination's code: table_owned"],
        ),
        (
            report(Origin::Destination, Some("binary_shared"), [None, None]),
            &["the host's code: binary_shared"],
        ),
        (
            report(Origin::Source, None, [None, Some("wait")]),
            &["the source's hint: wait"],
        ),
        (
            report(Origin::Engine, Some("state_invalid"), [None, None]),
            &["the engine's code: state_invalid"],
        ),
        (report(Origin::Engine, None, [None, None]), &[]),
    ];
    for (report, expected) in cases {
        assert_eq!(said(&report), expected, "{report:?}");
    }
}

#[test]
fn a_connector_s_words_on_an_error_of_the_engine_are_named_the_connector_s() {
    let given = report(Origin::Engine, None, [Some("busy"), Some("try later")]);
    assert_eq!(
        said(&given),
        [
            "the connector's code: busy",
            "the connector's hint: try later"
        ]
    );
}
