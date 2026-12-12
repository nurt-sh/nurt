use std::error::Error as _;
use std::ptr;
use std::time::Duration;

use proptest::prelude::*;

use super::{
    ConnectorError, ConnectorErrorKind, ContextExt, HostRefusal, LimitExceeded, ResultExt,
};
use crate::StreamName;
use crate::codes::{
    COLUMN_MISSING, INVALID_CODE, LIMIT_EXCEEDED, PARTITION_ID_INVALID, PERMISSION_DENIED,
    RETENTION_LOST, SCHEMA_CONFLICT, SCHEMA_MISSING, STREAM_NAME_INVALID, TABLE_MISSING,
    TABLE_OWNED, TEXT_UNSTORABLE, TYPE_UNSTORABLE, VALUE_OUT_OF_RANGE, VALUE_UNREPRESENTABLE,
};
use crate::limits::{MAX_PARTITION_ID_BYTES, MAX_STREAM_NAME_BYTES};
use crate::{Signed as _, Unsigned as _};

#[test]
fn only_transient_and_rate_limited_errors_are_retryable() {
    use ConnectorErrorKind as K;
    let retryable = [K::Transient, K::RateLimited];
    let final_kinds = [
        K::Config,
        K::Auth,
        K::Data,
        K::Unsupported,
        K::Fenced,
        K::Stopped,
        K::Internal,
    ];
    for kind in retryable {
        assert!(ConnectorError::new(kind, "x").is_retryable(), "{kind:?}");
    }
    for kind in final_kinds {
        assert!(!ConnectorError::new(kind, "x").is_retryable(), "{kind:?}");
    }
}

#[test]
fn classifying_a_foreign_error_keeps_it_as_the_cause() {
    let parsed: Result<u16, _> = "70000".parse::<u16>();
    let error = parsed.config("port is not a u16").unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.to_string(), "port is not a u16");
    assert_eq!(
        error.source().unwrap().to_string(),
        "number too large to fit in target type"
    );
}

#[test]
fn every_classifier_sets_its_kind() {
    let failing = || Err::<(), _>(std::io::Error::other("boom"));
    let cases = [
        (failing().config("c"), ConnectorErrorKind::Config),
        (failing().auth("c"), ConnectorErrorKind::Auth),
        (failing().transient("c"), ConnectorErrorKind::Transient),
        (failing().data("c"), ConnectorErrorKind::Data),
        (failing().unsupported("c"), ConnectorErrorKind::Unsupported),
        (failing().internal("c"), ConnectorErrorKind::Internal),
    ];
    for (result, kind) in cases {
        assert_eq!(result.unwrap_err().kind(), kind);
    }
}

#[test]
fn each_kind_a_connector_raises_has_a_constructor_as_it_has_a_classifier() {
    let cases = [
        (ConnectorError::config("c"), ConnectorErrorKind::Config),
        (ConnectorError::auth("c"), ConnectorErrorKind::Auth),
        (
            ConnectorError::transient("c"),
            ConnectorErrorKind::Transient,
        ),
        (ConnectorError::data("c"), ConnectorErrorKind::Data),
        (
            ConnectorError::unsupported("c"),
            ConnectorErrorKind::Unsupported,
        ),
        (ConnectorError::internal("c"), ConnectorErrorKind::Internal),
    ];
    for (error, kind) in cases {
        assert_eq!((error.kind(), error.code()), (kind, None));
        assert_eq!(error.to_string(), "c");
    }
}

#[test]
fn a_limit_exceeded_takes_counts_of_any_width_saturating_one_no_u64_holds() {
    let limit = LimitExceeded::new("row bytes", 64_usize, 100_u32);
    let literal = LimitExceeded {
        name: "row bytes",
        limit: 64,
        actual: 100,
    };
    assert_eq!(limit, literal);
    let wide = LimitExceeded::new("row bytes", u64::MAX, u128::MAX);
    assert_eq!((wide.limit, wide.actual), (u64::MAX, u64::MAX));
    let narrow = LimitExceeded::new("row bytes", u8::MAX, u16::MAX);
    assert_eq!((narrow.limit, narrow.actual), (255, 65_535));
}

#[test]
fn limit_errors_carry_the_limit_and_a_code() {
    let limit = LimitExceeded {
        name: "cursor bytes",
        limit: 4,
        actual: 9,
    };
    let error = ConnectorError::exceeds(limit);
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED));
    assert_eq!(LIMIT_EXCEEDED, nurt_wire::limits::LIMIT_EXCEEDED);
    assert_eq!(error.limit(), Some(limit));
    assert_eq!(error.to_string(), "cursor bytes is 9, over the limit of 4");
}

#[test]
fn a_configuration_beyond_a_limit_is_a_config_error_carrying_the_limit() {
    let limit = LimitExceeded {
        name: "partitions",
        limit: 64,
        actual: 65,
    };
    let error = ConnectorError::config_exceeds(limit);
    assert_eq!(
        (error.kind(), error.code(), error.limit()),
        (
            ConnectorErrorKind::Config,
            Some(LIMIT_EXCEEDED),
            Some(limit)
        )
    );
    assert_eq!(
        error.to_string(),
        ConnectorError::exceeds(limit).to_string()
    );
    assert!(!error.is_retryable());
}

#[test]
fn context_names_the_subject_and_keeps_what_classifies_the_error() {
    let limit = LimitExceeded {
        name: "row bytes",
        limit: 64,
        actual: 100,
    };
    let wait = Some(Duration::from_secs(3));
    let raised = [
        ConnectorError::exceeds(limit).with_source(*chain(2, "driver").expect("a chain")),
        ConnectorError::rate_limited("slow down", wait),
        ConnectorError::data("holds a NUL").with_code(TEXT_UNSTORABLE),
        ConnectorError::fenced("a newer session holds the table"),
    ];
    for error in raised {
        let said = error.to_string();
        let kept = (
            error.kind(),
            error.code().map(str::to_owned),
            error.limit(),
            error.retry_after(),
            causes(&error),
        );
        let named = error.context(format_args!("table {}", "orders"));
        assert_eq!(named.to_string(), format!("table orders: {said}"));
        let named_kept = (
            named.kind(),
            named.code().map(str::to_owned),
            named.limit(),
            named.retry_after(),
            causes(&named),
        );
        assert_eq!(named_kept, kept, "{said}");
    }
}

#[test]
fn at_on_a_connector_s_own_result_names_its_subject_and_keeps_what_classifies_it() {
    let limit = LimitExceeded {
        name: "row bytes",
        limit: 64,
        actual: 100,
    };
    let failed: super::Result<()> = Err(ConnectorError::exceeds(limit));
    let named = failed.at("table orders").unwrap_err();
    assert_eq!(
        (named.kind(), named.code(), named.limit()),
        (ConnectorErrorKind::Data, Some(LIMIT_EXCEEDED), Some(limit))
    );
    let said = ConnectorError::exceeds(limit).to_string();
    assert_eq!(named.to_string(), format!("table orders: {said}"));
    let passed: super::Result<u8> = Ok(7);
    assert_eq!(passed.at("table orders").unwrap(), 7);
}

#[test]
fn at_with_makes_its_subject_only_where_the_result_failed() {
    let made = std::cell::Cell::new(0);
    let subject = || {
        made.set(made.get() + 1);
        "table orders"
    };
    let passed: super::Result<u8> = Ok(7);
    assert_eq!(passed.at_with(subject).unwrap(), 7);
    assert_eq!(made.get(), 0);
    let limit = LimitExceeded::new("row bytes", 64_u64, 100_u64);
    let failed: super::Result<()> = Err(ConnectorError::exceeds(limit));
    let named = failed.at_with(subject).unwrap_err();
    assert_eq!(made.get(), 1);
    assert_eq!(
        (named.kind(), named.code(), named.limit()),
        (ConnectorErrorKind::Data, Some(LIMIT_EXCEEDED), Some(limit))
    );
    let said = ConnectorError::exceeds(limit).to_string();
    assert_eq!(named.to_string(), format!("table orders: {said}"));
}

#[test]
fn a_hint_says_how_to_mend_a_failure_apart_from_its_message_and_subject() {
    let limit = LimitExceeded::new("schemas", 64_u64, 65_u64);
    let error = ConnectorError::config_exceeds(limit).with_hint("list fewer schemas");
    assert_eq!(error.hint(), Some("list fewer schemas"));
    let said = error.to_string();
    assert!(!said.contains("fewer"), "{said}");
    let failed: super::Result<()> = Err(error);
    let named = failed.at("the configuration's schemas").unwrap_err();
    assert_eq!(named.hint(), Some("list fewer schemas"));
    assert_eq!(
        (named.to_string(), named.limit()),
        (format!("the configuration's schemas: {said}"), Some(limit))
    );
    assert_eq!(ConnectorError::config("refused").hint(), None);
}

#[test]
fn an_empty_hint_is_no_hint_and_keeps_one_given_before() {
    for empty in ["", " ", " \t\n "] {
        let error = ConnectorError::config("refused").with_hint(empty);
        assert_eq!(error.hint(), None, "{empty:?}");
        let kept = ConnectorError::config("refused")
            .with_hint("list fewer schemas")
            .with_hint(empty);
        assert_eq!(kept.hint(), Some("list fewer schemas"), "{empty:?}");
    }
}

#[test]
fn a_hint_is_given_as_any_form_of_text_and_as_an_option_of_each() {
    use std::borrow::Cow;
    use std::sync::Arc;
    let text = "list fewer schemas";
    let owned = text.to_owned();
    let hinted = |error: ConnectorError| error.hint().map(str::to_owned);
    let refused = || ConnectorError::config("refused");
    let given = [
        hinted(refused().with_hint(text)),
        hinted(refused().with_hint(owned.clone())),
        hinted(refused().with_hint(&owned)),
        hinted(refused().with_hint(Box::<str>::from(text))),
        hinted(refused().with_hint(Cow::Borrowed(text))),
        hinted(refused().with_hint(Cow::<str>::Owned(owned.clone()))),
        hinted(refused().with_hint(Arc::<str>::from(text))),
        hinted(refused().with_hint(Some(&owned))),
        hinted(refused().with_hint(Some(Box::<str>::from(text)))),
        hinted(refused().with_hint(Some(Cow::Borrowed(text)))),
        hinted(refused().with_hint(Some(Arc::<str>::from(text)))),
    ];
    for hint in given {
        assert_eq!(hint.as_deref(), Some(text));
    }
    let none: [Option<String>; 3] = [
        hinted(refused().with_hint(None::<&String>)),
        hinted(refused().with_hint(Box::<str>::from(" "))),
        hinted(refused().with_hint(Cow::Borrowed("\t"))),
    ];
    assert_eq!(none, [None, None, None]);
}

#[test]
fn an_optional_code_is_given_in_one_call_and_none_keeps_one_given_before() {
    use std::borrow::Cow;
    use std::sync::Arc;
    let refused = || ConnectorError::auth("refused");
    let given: Option<&str> = Some(PERMISSION_DENIED);
    assert_eq!(refused().with_code(given).code(), Some(PERMISSION_DENIED));
    let none: Option<&str> = None;
    assert_eq!(refused().with_code(none).code(), None);
    let kept = refused().with_code("pg.login_failed").with_code(none);
    assert_eq!(kept.code(), Some("pg.login_failed"));
    let replaced = refused().with_code("pg.login_failed").with_code(given);
    assert_eq!(replaced.code(), Some(PERMISSION_DENIED));
    let owned = PERMISSION_DENIED.to_owned();
    let coded = |error: ConnectorError| error.code().map(str::to_owned);
    let forms = [
        coded(refused().with_code(owned.clone())),
        coded(refused().with_code(&owned)),
        coded(refused().with_code(Box::<str>::from(PERMISSION_DENIED))),
        coded(refused().with_code(Cow::Borrowed(PERMISSION_DENIED))),
        coded(refused().with_code(Arc::<str>::from(PERMISSION_DENIED))),
        coded(refused().with_code(Some(owned.clone()))),
        coded(refused().with_code(Some(Arc::<str>::from(PERMISSION_DENIED)))),
    ];
    for code in forms {
        assert_eq!(code.as_deref(), Some(PERMISSION_DENIED));
    }
}

#[test]
fn a_shared_code_is_kept_as_it_was_given_and_never_copied() {
    use std::sync::Arc;
    let code: Arc<str> = Arc::from("pg.login_failed");
    let given = [
        ConnectorError::auth("refused").with_code(Arc::clone(&code)),
        ConnectorError::auth("refused").with_code(Some(Arc::clone(&code))),
    ];
    for error in given {
        let kept = error.code().expect("the code given");
        assert!(ptr::eq(kept, code.as_ref()), "{kept} was copied");
    }
}

#[test]
fn an_optional_hint_is_given_in_one_call_and_none_keeps_one_given_before() {
    let grant = "grant the role CONNECT on the database";
    let given: Option<&str> = Some(grant);
    assert_eq!(
        ConnectorError::auth("refused").with_hint(given).hint(),
        Some(grant)
    );
    let owned: Option<String> = Some(format!("{grant} again"));
    let error = ConnectorError::auth("refused").with_hint(owned.clone());
    assert_eq!(error.hint(), owned.as_deref());
    let none: Option<String> = None;
    let error = ConnectorError::auth("refused").with_hint(none.clone());
    assert_eq!(error.hint(), None);
    let kept = ConnectorError::auth("refused")
        .with_hint("list fewer schemas")
        .with_hint(none);
    assert_eq!(kept.hint(), Some("list fewer schemas"));
    let replaced = ConnectorError::auth("refused")
        .with_hint("list fewer schemas")
        .with_hint(given);
    assert_eq!(replaced.hint(), Some(grant));
    let blank: Option<&str> = Some(" ");
    let kept = ConnectorError::auth("refused")
        .with_hint(grant)
        .with_hint(blank);
    assert_eq!(kept.hint(), Some(grant));
}

#[test]
fn a_connector_s_own_result_names_its_subject_beside_anyhows_context() {
    // A connector that reports with anyhow too has its `Context` in scope, which every `Result`
    // whose error is a std error has.
    use anyhow::Context as _;
    let failed: super::Result<()> = Err(ConnectorError::data("refused"));
    let named = failed.at("table orders").unwrap_err();
    assert_eq!(named.to_string(), "table orders: refused");
    let wrapped = Err::<(), _>(ConnectorError::data("refused")).context("loading");
    assert_eq!(format!("{:#}", wrapped.unwrap_err()), "loading: refused");
}

#[test]
fn contexts_name_their_subjects_outermost_first() {
    let error = ConnectorError::exceeds(LimitExceeded {
        name: "row bytes",
        limit: 64,
        actual: 100,
    });
    let said = error.to_string();
    let column = crate::text::quoted("b");
    let named = error
        .context(format_args!("column {column}"))
        .context("stream orders");
    assert_eq!(
        named.to_string(),
        format!("stream orders: column \"b\": {said}")
    );
}

#[test]
fn the_codes_of_refused_values_are_the_engine_s_and_a_host_keeps_them_whole() {
    let codes = [
        (VALUE_OUT_OF_RANGE, "value_out_of_range"),
        (VALUE_UNREPRESENTABLE, "value_unrepresentable"),
        (TEXT_UNSTORABLE, "text_unstorable"),
        (TYPE_UNSTORABLE, "type_unstorable"),
    ];
    // A scrubber that would change each, as one a value occurs in would.
    let scrubbed = |text: String| text.replace('_', "***");
    for (code, text) in codes {
        assert_eq!(code, text);
        let raised = ConnectorError::data("refused").with_code(code);
        assert_eq!(raised.received(&scrubbed).code(), Some(code));
    }
}

#[test]
fn the_codes_of_what_a_connector_cannot_find_or_reach_are_shared_and_a_host_keeps_them_whole() {
    let codes = [
        (SCHEMA_MISSING, "schema_missing", ConnectorErrorKind::Config),
        (TABLE_MISSING, "table_missing", ConnectorErrorKind::Config),
        (COLUMN_MISSING, "column_missing", ConnectorErrorKind::Config),
        (
            PERMISSION_DENIED,
            "permission_denied",
            ConnectorErrorKind::Auth,
        ),
    ];
    // A scrubber that would change each, as one a value occurs in would.
    let scrubbed = |text: String| text.replace('_', "***");
    for (code, text, kind) in codes {
        assert_eq!(code, text);
        let raised = ConnectorError::new(kind, "refused").with_code(code);
        let received = raised.received(&scrubbed);
        assert_eq!((received.kind(), received.code()), (kind, Some(code)));
    }
}

/// Characters no name takes that hide or reorder what is around them, or act on a terminal.
const HIDDEN: [char; 7] = [
    '\u{202e}',
    '\u{200b}',
    '\u{feff}',
    '\u{2028}',
    '\u{e0041}',
    '\u{a0}',
    '\u{1b}',
];

#[test]
fn a_name_no_stream_takes_is_refused_alike_saying_why_and_never_the_name_raw() {
    let long = "x".repeat(300);
    let mut refusals = vec![
        StreamName::with_namespace("", "orders").unwrap_err(),
        StreamName::new(&long).unwrap_err(),
    ];
    for hidden in HIDDEN {
        refusals
            .push(StreamName::with_namespace("public", format!("left{hidden}right")).unwrap_err());
    }
    for refused in refusals {
        let reason = refused.to_string();
        let error = ConnectorError::stream_name_invalid("table 7", refused);
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Config, Some(STREAM_NAME_INVALID))
        );
        let said = error.to_string();
        assert!(
            said.starts_with("table 7: ") && said.ends_with(&format!(": {reason}")),
            "the message names its subject and says why: {said}"
        );
        assert_eq!(causes(&error), [reason], "the reason stays its cause");
        let texts = [said].into_iter().chain(causes(&error));
        for text in texts {
            assert!(!text.contains(HIDDEN) && !text.contains(&long), "{text}");
        }
        let received = error.received(&|text| text.replace('_', "***"));
        assert_eq!(received.code(), Some(STREAM_NAME_INVALID));
    }
    assert_eq!(STREAM_NAME_INVALID, "stream_name_invalid");
}

#[test]
fn a_refused_name_s_character_is_quoted_as_the_sdk_quotes_a_name() {
    for hidden in HIDDEN {
        let refused = crate::PartitionId::parse(format!("a{hidden}")).unwrap_err();
        let said = ConnectorError::partition_id_invalid("file 7", refused).to_string();
        let quoted = crate::in_quotes(hidden);
        assert!(said.contains(&quoted), "{quoted} in {said}");
        assert!(!said.contains(hidden), "{hidden:?} raw in {said}");
    }
}

#[test]
fn a_name_refused_for_its_length_carries_the_limit_it_passed_and_none_other_does() {
    let long = "x".repeat(300);
    let refused = crate::PartitionId::parse(&long).unwrap_err();
    let error = ConnectorError::partition_id_invalid("file 7", refused);
    let limit = LimitExceeded::new("partition id bytes", MAX_PARTITION_ID_BYTES, 300_usize);
    assert_eq!(
        (error.code(), error.limit()),
        (Some(PARTITION_ID_INVALID), Some(limit))
    );
    let named = error.context("stream orders");
    assert_eq!(named.limit(), Some(limit), "a subject keeps the limit");
    let refused = StreamName::with_namespace(&long, "orders").unwrap_err();
    let error = ConnectorError::stream_name_invalid("table 7", refused);
    let limit = LimitExceeded::new("stream namespace bytes", MAX_STREAM_NAME_BYTES, 300_usize);
    assert_eq!(
        (error.code(), error.limit()),
        (Some(STREAM_NAME_INVALID), Some(limit))
    );
    let refused = StreamName::new(&long).unwrap_err();
    let limit = LimitExceeded::new("stream name bytes", MAX_STREAM_NAME_BYTES, 300_usize);
    let error = ConnectorError::stream_name_invalid("table 7", refused);
    assert_eq!(error.limit(), Some(limit));
    for refused in [
        crate::PartitionId::parse("left\u{202e}right").unwrap_err(),
        crate::PartitionId::parse("").unwrap_err(),
    ] {
        let error = ConnectorError::partition_id_invalid("file 7", refused);
        assert_eq!(error.limit(), None, "{error}");
    }
    let refused = StreamName::new("left\u{202e}right").unwrap_err();
    assert_eq!(
        ConnectorError::stream_name_invalid("table 7", refused).limit(),
        None
    );
}

#[test]
fn a_name_no_partition_takes_is_refused_alike_naming_what_bore_it() {
    for name in ["left\u{202e}right", ""] {
        let refused = crate::PartitionId::parse(name).unwrap_err();
        let reason = refused.to_string();
        let error = ConnectorError::partition_id_invalid("file 7", refused);
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Config, Some(PARTITION_ID_INVALID))
        );
        let said = error.to_string();
        assert!(
            said.starts_with("file 7: ") && said.ends_with(&format!(": {reason}")),
            "the message names its subject and says why: {said}"
        );
        assert_eq!(causes(&error), [reason]);
        let received = error.received(&|text| text.replace('_', "***"));
        assert_eq!(received.code(), Some(PARTITION_ID_INVALID));
    }
    assert_eq!(PARTITION_ID_INVALID, "partition_id_invalid");
}

#[test]
fn rate_limits_carry_the_requested_wait() {
    let error = ConnectorError::rate_limited("slow down", Some(Duration::from_secs(3)));
    assert_eq!(error.retry_after(), Some(Duration::from_secs(3)));
    assert_eq!(ConnectorError::data("x").retry_after(), None);
    assert_eq!(
        ConnectorError::fenced("x").kind(),
        ConnectorErrorKind::Fenced
    );
    assert_eq!(
        ConnectorError::stopped().kind(),
        ConnectorErrorKind::Stopped
    );
    assert_eq!(
        ConnectorError::internal("x").with_code("a.b").code(),
        Some("a.b")
    );
}

#[test]
fn a_table_of_another_pipeline_is_refused_as_owned() {
    let refused = ConnectorError::table_owned("orders", "other");
    assert_eq!(
        (refused.kind(), refused.code()),
        (ConnectorErrorKind::Config, Some(TABLE_OWNED))
    );
    assert_eq!(TABLE_OWNED, "table_owned");
}

#[test]
fn a_lost_retention_is_a_data_error_no_retry_finds() {
    let error = ConnectorError::retention_lost("offset 4 is gone");
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(error.code(), Some(RETENTION_LOST));
    assert!(!error.is_retryable());
}

/// An error whose text is `text`, caused by `source`.
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
struct Driver {
    text: String,
    #[source]
    source: Option<Box<Driver>>,
}

/// A chain of `depth` driver errors, each saying its depth and `said`.
fn chain(depth: usize, said: &str) -> Option<Box<Driver>> {
    (0..depth).rev().fold(None, |source, level| {
        let text = format!("level {level}: {said}");
        Some(Box::new(Driver { text, source }))
    })
}

fn causes(error: &ConnectorError) -> Vec<String> {
    let mut causes = Vec::new();
    let mut cause = error.source();
    while let Some(error) = cause {
        causes.push(error.to_string());
        cause = error.source();
    }
    causes
}

/// A server's refusal as a connector classifies it: coded, hinted, past a limit, with a wait and
/// a cause.
fn classified() -> ConnectorError {
    let limit = LimitExceeded::new("row bytes", 64_u64, 100_u64);
    let mut error = ConnectorError::exceeds(limit)
        .with_code("pg.value_refused")
        .with_hint("grant the role USAGE on the type")
        .with_source(std::io::Error::other("the server's own words"))
        .context("inserting");
    error.retry_after = Some(Duration::from_secs(3));
    error
}

#[test]
fn a_re_kinded_error_keeps_its_message_hint_limit_wait_and_causes() {
    use ConnectorErrorKind as K;
    let failed = classified();
    let said = failed.to_string();
    // A widen the server refuses, a conflict of the schema's: named, re-kinded and re-coded.
    let conflict = classified()
        .context(format_args!(
            "table {}: column {} does not widen in place",
            "t", "c"
        ))
        .with_kind(K::Data)
        .with_code(SCHEMA_CONFLICT);
    // A statement kept prepared that no longer fits: a retry prepares it again.
    let stale = classified()
        .context("a statement kept prepared on its connection")
        .with_kind(K::Transient)
        .with_code("pg.statement_stale");
    let cases = [
        (
            conflict,
            K::Data,
            SCHEMA_CONFLICT,
            "table t: column c does not widen in place",
        ),
        (
            stale,
            K::Transient,
            "pg.statement_stale",
            "a statement kept prepared on its connection",
        ),
    ];
    for (error, kind, code, subject) in cases {
        assert_eq!((error.kind(), error.code()), (kind, Some(code)));
        assert_eq!(error.is_retryable(), kind == K::Transient, "{kind:?}");
        assert_eq!(error.to_string(), format!("{subject}: {said}"));
        assert_eq!(
            (error.hint(), error.limit(), error.retry_after()),
            (failed.hint(), failed.limit(), failed.retry_after())
        );
        assert_eq!(causes(&error), causes(&failed));
    }
    let same = classified().with_kind(K::Data);
    assert_eq!((same.kind(), same.code()), (K::Data, failed.code()));
}

#[test]
fn an_error_a_host_received_keeps_what_classifies_it() {
    let limit = LimitExceeded {
        name: "max_batch_rows",
        limit: 1,
        actual: 2,
    };
    let raised = ConnectorError::exceeds(limit).with_hint("ask for fewer rows");
    let received = raised.received(&|text| text);
    assert_eq!(received.kind(), ConnectorErrorKind::Data);
    assert_eq!(received.code(), Some("limit_exceeded"));
    assert_eq!(received.limit(), Some(limit));
    assert_eq!(received.hint(), Some("ask for fewer rows"));
    assert_eq!(received.to_string(), raised.to_string());
    let wait = Some(Duration::from_secs(7));
    let received = ConnectorError::rate_limited("slow down", wait).received(&|text| text);
    assert_eq!(received.retry_after(), wait);
    assert!(received.is_retryable());
    assert!(received.source().is_none());
}

#[test]
fn an_error_a_host_received_shows_its_message_code_hint_and_causes_and_obeys_none() {
    let hostile = "\u{1b}[2J\r INFO forged\n\u{202e}\u{200b}\u{9b}";
    let raised = ConnectorError::internal(hostile)
        .with_code(hostile)
        .with_hint(hostile)
        .with_source(*chain(3, hostile).expect("a chain"));
    let received = raised.received(&|text| text);
    let said = [
        received.to_string(),
        received.code().unwrap().to_owned(),
        received.hint().unwrap().to_owned(),
    ];
    let texts: Vec<String> = said.into_iter().chain(causes(&received)).collect();
    assert_eq!(texts.len(), 6);
    for text in texts {
        assert!(
            text.is_ascii() && !text.chars().any(char::is_control),
            "{text:?}"
        );
        assert!(text.contains(r"\u{1b}[2J\r INFO forged"), "{text:?}");
    }
}

#[test]
fn an_error_a_host_received_is_bounded_in_text_and_in_causes() {
    use crate::limits::{MAX_ERROR_CAUSES, MAX_ERROR_CODE_BYTES, MAX_ERROR_TEXT_BYTES};
    let long = "x".repeat(MAX_ERROR_TEXT_BYTES * 4);
    for depth in [0, 1, MAX_ERROR_CAUSES, MAX_ERROR_CAUSES + 1, 1000] {
        let mut raised = ConnectorError::internal(&long)
            .with_code(long.as_str())
            .with_hint(&long);
        if let Some(source) = chain(depth, &long) {
            raised = raised.with_source(*source);
        }
        let received = raised.received(&|text| text);
        assert_eq!(received.to_string().len(), MAX_ERROR_TEXT_BYTES);
        assert_eq!(received.hint().unwrap().len(), MAX_ERROR_TEXT_BYTES);
        assert_eq!(received.code().unwrap().len(), MAX_ERROR_CODE_BYTES);
        let causes = causes(&received);
        assert_eq!(causes.len(), depth.min(MAX_ERROR_CAUSES), "{depth}");
        for (level, cause) in causes.iter().enumerate() {
            assert_eq!(cause.len(), MAX_ERROR_TEXT_BYTES);
            // Outermost first, as they were.
            assert!(cause.starts_with(&format!("level {level}: ")), "{cause}");
        }
    }
}

#[test]
fn what_a_host_scrubs_is_gone_from_every_text_of_an_error_before_any_is_cut() {
    use crate::limits::MAX_ERROR_TEXT_BYTES;
    // One secret is kept whole, and the other straddles the point where the text is cut.
    let said = format!("hunter2 {}hunter2", "x".repeat(MAX_ERROR_TEXT_BYTES - 11));
    let raised = ConnectorError::config(&said)
        .with_code("hunter2")
        .with_hint(&said)
        .with_source(*chain(2, &said).expect("a chain"));
    let received = raised.received(&|text| text.replace("hunter2", "***"));
    let texts = [received.to_string(), received.hint().unwrap().to_owned()];
    for text in texts.into_iter().chain(causes(&received)) {
        assert!(!text.contains("hun"), "{text}");
        assert!(
            text.contains("*** x"),
            "the secret kept whole is masked: {text}"
        );
    }
    assert_eq!(received.code(), Some(INVALID_CODE));
}

#[test]
fn an_error_is_about_one_subject_shown_once_and_first() {
    let refused = ConnectorError::data("holds a NUL")
        .with_code(TEXT_UNSTORABLE)
        .with_hint("remove it")
        .context("column \"note\"");
    let about = refused.with_subject("table \"orders\"");
    assert_eq!(about.subject(), Some("table \"orders\""));
    assert_eq!(
        about.to_string(),
        "table \"orders\": column \"note\": holds a NUL"
    );
    let again = about
        .with_subject("table \"orders\"")
        .with_subject("stream orders");
    assert_eq!(
        again.to_string(),
        "table \"orders\": column \"note\": holds a NUL"
    );
    let read = again.context("reading the rows");
    assert_eq!(
        read.to_string(),
        "table \"orders\": reading the rows: column \"note\": holds a NUL"
    );
    assert_eq!(
        (read.subject(), read.code(), read.hint()),
        (
            Some("table \"orders\""),
            Some(TEXT_UNSTORABLE),
            Some("remove it")
        )
    );
}

#[test]
fn an_error_with_no_subject_or_an_empty_one_names_none() {
    let refused = ConnectorError::data("refused");
    assert_eq!(refused.subject(), None);
    let empty = refused.with_subject("");
    assert_eq!(
        (empty.subject(), empty.to_string()),
        (None, "refused".to_owned())
    );
    let named = empty.context("column c").with_subject("table t");
    assert_eq!(named.to_string(), "table t: column c: refused");
}

#[test]
fn a_result_s_error_is_about_its_subject_once_and_its_closure_runs_only_where_it_names_none() {
    let refused = StreamName::new("a\u{202e}").unwrap_err();
    let failed: Result<(), ConnectorError> =
        Err(ConnectorError::stream_name_invalid("table \"a\"", refused));
    let error = failed.about("table \"a\"").unwrap_err();
    assert_eq!(error.subject(), Some("table \"a\""));
    assert_eq!(
        error.to_string().matches("table \"a\"").count(),
        1,
        "{error}"
    );
    let named: Result<(), ConnectorError> = Err(error);
    let kept = named
        .about_with(|| -> String { panic!("an error naming its subject asks for none") })
        .unwrap_err();
    assert_eq!(kept.subject(), Some("table \"a\""));
    let bare: Result<(), ConnectorError> = Err(ConnectorError::data("refused"));
    let about = bare.about_with(|| "table t").unwrap_err();
    assert_eq!(about.to_string(), "table t: refused");
    let fine: Result<u8, ConnectorError> = Ok(1);
    assert_eq!(
        fine.about_with(|| -> String { panic!("a success asks for none") })
            .unwrap(),
        1
    );
}

#[test]
fn a_host_keeps_a_subject_as_it_keeps_the_message() {
    let error = ConnectorError::data("refused")
        .with_subject("table t")
        .context("column c");
    let received = error.received(&|text| text);
    assert_eq!(received.to_string(), "table t: column c: refused");
    assert_eq!(received.subject(), Some("table t"));
    // A scrubbing that runs across the subject's end leaves the message no subject.
    let across = error.received(&|text| text.replace("t: c", "***"));
    assert_eq!(
        (across.subject(), across.to_string()),
        (None, "table ***olumn c: refused".to_owned())
    );
}

#[test]
fn without_hint_drops_the_hint_and_keeps_the_rest() {
    let refused = ConnectorError::config("refused")
        .with_code(PERMISSION_DENIED)
        .with_hint("grant it")
        .context("table orders");
    let held = refused
        .with_kind(ConnectorErrorKind::Transient)
        .without_hint();
    assert_eq!(
        (held.kind(), held.code(), held.hint()),
        (ConnectorErrorKind::Transient, Some(PERMISSION_DENIED), None)
    );
    assert_eq!(held.to_string(), "table orders: refused");
    assert_eq!(
        held.with_hint("connect again").hint(),
        Some("connect again")
    );
}

#[test]
fn an_error_re_kinded_as_rate_limited_carries_the_wait_it_is_given_to_its_host() {
    let wait = Duration::from_secs(5);
    let limited = ConnectorError::transient("too many clients")
        .with_kind(ConnectorErrorKind::RateLimited)
        .with_retry_after(wait);
    assert_eq!(limited.retry_after(), Some(wait));
    assert!(limited.is_retryable());
    let kept = limited.with_retry_after(None);
    assert_eq!(
        kept.retry_after(),
        Some(wait),
        "no wait keeps the one it has"
    );
    let later = kept.with_retry_after(Some(Duration::from_secs(9)));
    assert_eq!(later.retry_after(), Some(Duration::from_secs(9)));
    assert_eq!(
        later.received(&|text| text).retry_after(),
        Some(Duration::from_secs(9))
    );
}

#[test]
fn a_code_a_host_received_is_kept_whole_or_withheld_whole() {
    // Values sent that occur in codes, which scrubbing a code would make another.
    let scrubbed = |text: String| text.replace("lost", "***").replace('_', "***");
    for code in crate::codes::ALL.iter().map(crate::codes::Code::text) {
        let raised = ConnectorError::config("failed").with_code(code);
        assert_eq!(raised.received(&scrubbed).code(), Some(code));
    }
    for (code, kept) in [
        ("pg.lost", INVALID_CODE),
        ("auth_failed", INVALID_CODE),
        ("pg.denied", "pg.denied"),
    ] {
        let raised = ConnectorError::config("failed").with_code(code);
        assert_eq!(raised.received(&scrubbed).code(), Some(kept), "{code}");
    }
}

#[test]
fn a_host_s_refusal_is_found_where_it_gave_one_and_never_where_a_connector_did() {
    let refusal = HostRefusal::new("named_by_secret");
    let refused = ConnectorError::config("refused").with_source(refusal);
    assert_eq!(HostRefusal::of(&refused), Some(refusal));
    assert_eq!(refusal.code(), "named_by_secret");
    // A connector's own refusal, as its host keeps it, and a connector's code of the same text.
    assert_eq!(HostRefusal::of(&refused.received(&|text| text)), None);
    let coded = ConnectorError::config("refused").with_code("named_by_secret");
    assert_eq!(HostRefusal::of(&coded), None);
}

#[test]
fn a_count_converts_to_each_unsigned_width_saturating_where_it_holds_less() {
    let columns: usize = 12;
    assert_eq!(columns.saturating_into::<u64>(), 12_u64);
    assert_eq!(columns.saturating_into::<u128>(), 12_u128);
    assert_eq!(u64::MAX.saturating_into::<u32>(), u32::MAX);
    assert_eq!(256_u16.saturating_into::<u8>(), u8::MAX);
    assert_eq!(255_u16.saturating_into::<u8>(), 255_u8);
    assert_eq!(u128::MAX.saturating_into::<usize>(), usize::MAX);
    assert_eq!(0_u128.saturating_into::<u8>(), 0_u8);
}

#[test]
fn a_signed_count_converts_to_each_unsigned_width_reading_one_below_zero_as_zero() {
    assert_eq!((-1_i64).saturating_into::<u64>(), 0_u64);
    assert_eq!(i64::MIN.saturating_into::<u64>(), 0_u64);
    assert_eq!(i128::MIN.saturating_into::<u128>(), 0_u128);
    assert_eq!(512_i64.saturating_into::<u64>(), 512_u64);
    assert_eq!(i128::MAX.saturating_into::<u64>(), u64::MAX);
    assert_eq!(
        i128::MAX.saturating_into::<u128>(),
        u128::try_from(i128::MAX).unwrap()
    );
    assert_eq!(300_i16.saturating_into::<u8>(), u8::MAX);
    assert_eq!(127_i8.saturating_into::<u8>(), 127_u8);
    assert_eq!(isize::MAX.saturating_into::<usize>(), usize::MAX / 2);
    assert_eq!((-7_i32).saturating_into::<usize>(), 0_usize);
}

proptest! {
    #[test]
    fn a_signed_count_is_zero_below_zero_and_kept_where_its_width_holds_it(value: i128) {
        let counted = value.max(0).unsigned_abs();
        let wide: u64 = value.saturating_into();
        prop_assert_eq!(u128::from(wide), counted.min(u128::from(u64::MAX)));
        let narrow: u8 = value.saturating_into();
        prop_assert_eq!(u128::from(narrow), counted.min(u128::from(u8::MAX)));
        let widest: u128 = value.saturating_into();
        prop_assert_eq!(widest, counted);
    }

    #[test]
    fn a_count_is_kept_where_its_width_holds_it_and_is_the_largest_where_it_does_not(
        value: u128,
    ) {
        let wide: u64 = value.saturating_into();
        prop_assert_eq!(u128::from(wide), value.min(u128::from(u64::MAX)));
        let narrow: u8 = value.saturating_into();
        prop_assert_eq!(u128::from(narrow), value.min(u128::from(u8::MAX)));
        let size: usize = value.saturating_into();
        let largest = u128::try_from(usize::MAX).unwrap();
        prop_assert_eq!(u128::try_from(size).unwrap(), value.min(largest));
        prop_assert_eq!(wide.saturating_into::<u128>(), u128::from(wide));
    }
}
