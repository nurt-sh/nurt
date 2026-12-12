use std::collections::BTreeSet;
use std::path::Path;

use super::{ALL, By, Code, given_by};
use crate::error::{ConnectorError, ConnectorErrorKind, LimitExceeded};
use crate::id::{PartitionId, StreamName};

/// Every part of the SDK, and the connector and its host, that gives a code.
const EVERY_GIVER: [By; 11] = [
    By::Connector,
    By::Config,
    By::Source,
    By::Rows,
    By::Changes,
    By::Fence,
    By::Sqlgen,
    By::Merge,
    By::Serve,
    By::Certify,
    By::Host,
];

/// The listed code `error` carries, where its kind is one the code lists.
fn listed_with_its_kind(error: &ConnectorError) -> Option<&'static Code> {
    let code = error.code()?;
    ALL.iter()
        .find(|listed| listed.text() == code)
        .filter(|listed| listed.kinds().contains(&error.kind()))
}

#[test]
fn every_code_is_listed_once_with_a_kind_and_who_gives_it() {
    let mut texts = BTreeSet::new();
    for code in ALL {
        assert!(texts.insert(code.text()), "{} is listed twice", code.text());
        assert!(!code.kinds().is_empty(), "{} comes in no kind", code.text());
        assert!(!code.by().is_empty(), "{} is given by none", code.text());
    }
    assert!(ALL.len() >= 70, "too few codes listed: {}", ALL.len());
}

#[test]
fn every_code_is_one_the_protocol_admits_and_a_host_keeps_only_its_own() {
    let token = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "_.-".contains(c);
    for code in ALL {
        let text = code.text();
        assert!(text.chars().all(token), "{text} holds what no code may");
        assert!(
            text.len() <= crate::limits::MAX_ERROR_CODE_BYTES,
            "{text} is too long"
        );
        let host_alone = matches!(code.by(), [By::Host]);
        assert_eq!(
            super::HOST_CODES.contains(&text),
            host_alone && text != super::INVALID_CODE,
            "{text}: a host's own finding is given by the host alone"
        );
    }
}

#[test]
fn given_by_answers_the_codes_its_parts_give_and_no_other() {
    let source: Vec<&str> = given_by(&[By::Source]).map(Code::text).collect();
    for given in [
        super::CURSOR_VERSION,
        super::UNKNOWN_STREAM,
        super::BARRIER_UNREQUESTED,
        super::LIMIT_EXCEEDED,
        super::UNSENDABLE_TYPE,
    ] {
        assert!(source.contains(&given), "{given} reaches every source");
    }
    for named in [
        super::CONFIG_INVALID,
        super::CONNECTION_LOST,
        super::JSON_NOT_OBJECT,
        super::TABLE_UNOWNED,
    ] {
        assert!(!source.contains(&named), "{named} is given by another");
    }
    assert_eq!(given_by(&[]).count(), 0);
    assert_eq!(given_by(&EVERY_GIVER).count(), ALL.len());
    let connection: BTreeSet<&str> = super::connection::LISTED.iter().map(Code::text).collect();
    let own: BTreeSet<&str> = given_by(&[By::Connector]).map(Code::text).collect();
    assert!(
        connection.is_subset(&own),
        "a connector gives its connection's codes"
    );
}

#[test]
fn the_sdk_gives_each_code_of_its_own_as_a_kind_the_code_lists() {
    let refused_name = StreamName::new("a\u{202e}").unwrap_err();
    let refused_id = PartitionId::parse(&"p".repeat(300)).unwrap_err();
    let limit = LimitExceeded::new("rows", 1_u64, 2_u64);
    let given = [
        crate::config::parse::<u16>(&serde_json::json!("x")).unwrap_err(),
        crate::Cursor::encode(1, &0_u8)
            .unwrap()
            .decode::<u8>(2)
            .unwrap_err(),
        ConnectorError::retention_lost("dropped"),
        ConnectorError::cursor_unissued("beyond"),
        ConnectorError::table_owned("t", "p"),
        ConnectorError::stream_name_invalid("table \"a\"", refused_name),
        ConnectorError::partition_id_invalid("file \"p\"", refused_id),
        ConnectorError::exceeds(limit),
        ConnectorError::config_exceeds(limit),
    ];
    for error in &given {
        assert!(
            listed_with_its_kind(error).is_some(),
            "{:?} {:?} is not listed with its kind",
            error.kind(),
            error.code()
        );
    }
    let changes =
        arrow_array::RecordBatch::new_empty(std::sync::Arc::new(arrow_schema::Schema::empty()));
    let refused = crate::validate_change_batch(&changes).unwrap_err();
    assert_eq!(
        listed_with_its_kind(&refused).map(Code::text),
        Some(super::CHANGE_BATCH)
    );
    assert_eq!(refused.kind(), ConnectorErrorKind::Data);
}

#[test]
fn every_code_defined_beneath_the_sdk_and_the_protocol_is_listed_and_named_after_its_text() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut defined = Vec::new();
    for root in [manifest.join("src"), manifest.join("../nurt-wire/src")] {
        codes_beneath(&root, &mut defined);
    }
    assert!(defined.len() >= 60, "too few codes found: {defined:?}");
    for (name, text) in &defined {
        assert!(super::published(text), "{text} is not listed");
        assert_eq!(
            *name,
            text.to_ascii_uppercase(),
            "{name} is not named after its text"
        );
    }
}

#[test]
fn no_code_the_sdk_gives_is_written_out_where_it_gives_it() {
    let mut written = Vec::new();
    literal_codes_beneath(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut written,
    );
    assert!(
        written.is_empty(),
        "codes written out, not named: {written:?}"
    );
}

/// Adds to `codes` the name and text of each constant of a `&str`, public within the crate or
/// beyond, beneath `directory` whose documentation, above any attributes, starts "The code".
fn codes_beneath(directory: &Path, codes: &mut Vec<(String, String)>) {
    for (_, source) in sources_beneath(directory) {
        let lines: Vec<&str> = source.lines().map(str::trim).collect();
        for (at, line) in lines.iter().enumerate() {
            let defined = ["pub const ", "pub(crate) const "]
                .iter()
                .find_map(|public| line.strip_prefix(public));
            let Some((name, text)) = defined.and_then(|defined| defined.split_once(": &str = \""))
            else {
                continue;
            };
            let above = lines[..at].iter().rev();
            let documented = above
                .skip_while(|line| line.starts_with("#["))
                .take_while(|line| line.starts_with("///"));
            if documented
                .last()
                .is_some_and(|first| first.starts_with("/// The code"))
            {
                codes.push((name.to_owned(), text.trim_end_matches("\";").to_owned()));
            }
        }
    }
}

/// Adds to `written` each line beneath `directory`, outside its tests, that gives an error a code
/// written out as a literal.
fn literal_codes_beneath(directory: &Path, written: &mut Vec<String>) {
    for (path, source) in sources_beneath(directory) {
        let tests = |part: std::path::Component<'_>| part.as_os_str() == "tests";
        if path.ends_with("tests.rs") || path.components().any(tests) {
            continue;
        }
        for line in source
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
        {
            if line.contains("with_code(\"") {
                written.push(format!("{}: {}", path.display(), line.trim()));
            }
        }
    }
}

/// Each Rust source beneath `directory`, with its path.
fn sources_beneath(directory: &Path) -> Vec<(std::path::PathBuf, String)> {
    let mut sources = Vec::new();
    for entry in std::fs::read_dir(directory).expect("the sources list") {
        let path = entry.expect("an entry").path();
        if path.is_dir() {
            sources.extend(sources_beneath(&path));
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            let source = std::fs::read_to_string(&path).expect("a source reads");
            sources.push((path, source));
        }
    }
    sources
}
