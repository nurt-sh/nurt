use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nurt_connector::prelude::*;
use nurt_connector_reference::{MemoryDestination, MemorySource};
use pyo3::types::{PyAnyMethods as _, PyString, PyTypeMethods as _};

use super::builder::ResetStream;
use super::{NativePipeline, NativePipelineBuilder};
use crate::host::NativeHost;
use crate::host::tests::settings_holding;
use crate::{embedded, runtime};

/// A document that loads `rows` rows from the memory source into the memory store `name`.
pub(crate) fn memory_document(name: &str, rows: usize) -> String {
    let rows: Vec<serde_json::Value> = (0..rows).map(|n| serde_json::json!({ "n": n })).collect();
    serde_json::json!({
        "version": 1,
        "pipeline": name,
        "source": { "connector": "sh.nurt.memory", "config": { "streams": { "rows": rows } } },
        "destination": { "connector": "sh.nurt.memory", "config": { "store": name } },
        "streams": [{ "name": "rows" }],
    })
    .to_string()
}

/// A host that places the memory connectors in process.
pub(crate) fn memory_host() -> Arc<nurt::Host> {
    Arc::new(
        nurt::Host::new()
            .source::<MemorySource>()
            .destination::<MemoryDestination>(),
    )
}

#[test]
fn a_document_builds_checks_and_prints_itself() {
    embedded::with(|py| {
        let builder = nurt::Pipeline::from_text(&memory_document("built", 3), "test").unwrap();
        let pipeline = NativePipeline::built(py, builder, memory_host()).expect("it builds");
        pipeline.check(py).expect("it checks");
        let document: serde_json::Value = serde_json::from_str(&pipeline.document()).unwrap();
        assert_eq!(document["pipeline"], "built");
    });
}

#[test]
fn a_mistake_raises_the_config_error_and_never_its_value() {
    embedded::with(|py| {
        let mut document: serde_json::Value =
            serde_json::from_str(&memory_document("mistaken", 1)).unwrap();
        document["destination"]["config"]["store_name"] = "hunter2-secret".into();
        let builder = nurt::Pipeline::from_text(&document.to_string(), "test").unwrap();
        let raised = NativePipeline::built(py, builder, memory_host())
            .err()
            .expect("refused");
        assert_eq!(
            raised.get_type(py).name().unwrap().to_string(),
            "ConfigError"
        );
        let said = raised.value(py).str().unwrap().to_string();
        assert!(!said.contains("hunter2-secret"), "{said}");
    });
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct Nothing {}

/// How many times the test source's check has run: it passes the first, a build's, and fails later.
static CHECKS: AtomicUsize = AtomicUsize::new(0);

/// A source whose check passes the first time and fails every other time.
struct CheckedOnce;

#[source(id = "test.checked-once")]
impl SourceConnector for CheckedOnce {
    type Config = Nothing;

    async fn connect(_config: Nothing, _context: &ConnectContext) -> Result<Self> {
        Ok(Self)
    }

    async fn check(&self) -> Result<()> {
        if CHECKS.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(())
        } else {
            Err(ConnectorError::data("only the first check passes"))
        }
    }

    fn streams(&self) -> Streams<Self> {
        Streams::new().with(Rowless)
    }
}

struct Rowless;

impl ReadStream<CheckedOnce> for Rowless {
    type Cursor = u64;

    fn spec(&self) -> StreamSpec {
        StreamSpec::new(StreamName::new("rows").expect("a valid name"))
    }

    async fn read(
        &self,
        _: &CheckedOnce,
        _: &Partition,
        _: u64,
        _: &mut Emitter<u64>,
    ) -> Result<()> {
        Ok(())
    }
}

#[test]
fn a_check_fails_where_the_connector_fails_after_the_build_passed() {
    embedded::with(|py| {
        let mut document: serde_json::Value =
            serde_json::from_str(&memory_document("rechecked", 1)).unwrap();
        document["source"] = serde_json::json!({ "connector": "test.checked-once" });
        let builder = nurt::Pipeline::from_text(&document.to_string(), "test").unwrap();
        let host = nurt::Host::new()
            .source::<CheckedOnce>()
            .destination::<MemoryDestination>();
        let pipeline =
            NativePipeline::built(py, builder, Arc::new(host)).expect("the first check passes");
        let raised = pipeline.check(py).expect_err("the second check fails");
        assert_eq!(
            raised.get_type(py).name().unwrap().to_string(),
            "SourceError"
        );
    });
}

#[test]
fn a_built_pipeline_discovers_its_catalog_and_its_builder_resets_its_streams() {
    embedded::with(|py| {
        let builder = nurt::Pipeline::from_text(&memory_document("discovered", 2), "test").unwrap();
        let pipeline = NativePipeline::built(py, builder.clone(), memory_host()).unwrap();
        let catalog: serde_json::Value =
            serde_json::from_str(&pipeline.discover(py).unwrap()).unwrap();
        assert_eq!(catalog.as_array().map(Vec::len), Some(1), "{catalog}");
        let running = Arc::clone(&pipeline.pipeline);
        let outcome = runtime::wait(py, async move { running.start().await }).unwrap();
        assert!(outcome.error.is_none(), "{:?}", outcome.error);
        // The destination alone resets: a host holding no source.
        let host = Arc::new(nurt::Host::new().destination::<MemoryDestination>());
        let streams = vec![ResetStream::Shown("rows".to_owned())];
        let reset = NativePipelineBuilder::resetting(
            py,
            builder.clone(),
            Arc::clone(&host),
            streams,
            false,
        )
        .unwrap();
        let reset: serde_json::Value = serde_json::from_str(&reset).unwrap();
        let rows = serde_json::json!([{ "namespace": null, "name": "rows" }]);
        assert_eq!(reset["streams"], rows);
        assert_eq!(reset["dropped"], serde_json::json!([]));
        assert!(reset["epoch"].is_u64(), "{reset}");
        // State a run reads is reset stream by stream.
        let raised = NativePipelineBuilder::resetting_all(py, builder, host).unwrap_err();
        assert_eq!(
            raised.get_type(py).name().unwrap().to_string(),
            "ConfigError"
        );
        let code = raised.value(py).getattr("code").unwrap();
        assert_eq!(code.extract::<String>().unwrap(), "reset_readable");
    });
}

/// The settings' destinations: the package's Python memory destination, its placement kept in
/// `builtins` as a host keeps it while its class is placed.
const PYTHON_MEMORY: &str = "(__import__('builtins').__dict__.setdefault('placed_memory', \
     __import__('nurt.connector._destination', fromlist=['placed']).placed(\
     __import__('tests.connectors.memory', fromlist=['Memory']).Memory))[0],)";

#[test]
fn a_native_builder_answers_its_resets_on_a_host_whose_settings_hold_the_destination_alone() {
    embedded::with(|py| {
        let mut document: serde_json::Value =
            serde_json::from_str(&memory_document("reset-native", 3)).unwrap();
        document["destination"]["connector"] = "io.example.memory".into();
        let text = document.to_string();
        // The run's host holds the source as well.
        let running = NativeHost::new(settings_holding(py, "OTHER", "None", PYTHON_MEMORY), None)
            .host(py)
            .unwrap()
            .source::<MemorySource>();
        let builder = nurt::Pipeline::from_text(&text, "test").unwrap();
        let pipeline = NativePipeline::built(py, builder, Arc::new(running)).unwrap();
        let (_, error) = embedded::ended_within(py, &pipeline.start(py).unwrap());
        assert_eq!(error, None);
        let host = NativeHost::new(settings_holding(py, "OTHER", "None", PYTHON_MEMORY), None);
        let resetting = NativePipelineBuilder::parse(py, &PyString::new(py, &text)).unwrap();
        let streams = vec![ResetStream::Shown("rows".to_owned())];
        let reset = resetting.reset(py, &host, streams, false).unwrap();
        let reset: serde_json::Value = serde_json::from_str(&reset).unwrap();
        let rows = serde_json::json!([{ "namespace": null, "name": "rows" }]);
        assert_eq!(reset["streams"], rows);
        assert_eq!(reset["dropped"], serde_json::json!([]));
        // The run opened the pipeline's first session, the reset a later one.
        assert!(
            reset["epoch"].as_u64().is_some_and(|epoch| epoch > 1),
            "{reset}"
        );
        // The Python memory destination drops no tables, so no whole reset of it opens.
        let raised = resetting.reset_all(py, &host).unwrap_err();
        let code = raised.value(py).getattr("code").unwrap();
        assert_eq!(code.extract::<String>().unwrap(), "drop_unsupported");
    });
}

#[test]
fn a_reset_refuses_an_identity_that_is_no_stream_and_quotes_nothing() {
    embedded::with(|py| {
        let builder = nurt::Pipeline::from_text(&memory_document("identity", 1), "test").unwrap();
        let streams = vec![ResetStream::Identity {
            namespace: Some("hunter2\u{1}".to_owned()),
            name: "rows".to_owned(),
        }];
        let raised = NativePipelineBuilder::resetting(py, builder, memory_host(), streams, false)
            .unwrap_err();
        assert_eq!(
            raised.get_type(py).name().unwrap().to_string(),
            "ConfigError"
        );
        let said = raised.value(py).str().unwrap().to_string();
        assert!(!said.contains("hunter2"), "{said}");
        let code = raised.value(py).getattr("code").unwrap();
        assert_eq!(code.extract::<String>().unwrap(), "stream_invalid");
    });
}

#[test]
fn a_run_ends_with_its_rows() {
    embedded::with(|py| {
        let builder = nurt::Pipeline::from_text(&memory_document("ran", 25), "test").unwrap();
        let pipeline = NativePipeline::built(py, builder, memory_host()).unwrap();
        let (outcome, error) = pipeline.run(py).expect("it ends");
        assert_eq!(error, None);
        let outcome: serde_json::Value = serde_json::from_str(&outcome).unwrap();
        assert_eq!(outcome["report"]["rows"], 25);
    });
}

#[test]
fn a_subscriber_that_falls_behind_is_told_how_many_it_missed() {
    embedded::with(|py| {
        let mut document: serde_json::Value =
            serde_json::from_str(&memory_document("behind", 40)).unwrap();
        document["source"]["config"]["page_size"] = 5.into();
        document["commit"] = serde_json::json!({ "rows": 5 });
        let builder = nurt::Pipeline::from_text(&document.to_string(), "test").unwrap();
        let host = memory_host();
        let built = runtime::wait(py, async move { builder.build(&host).await })
            .unwrap()
            .unwrap();
        let pipeline = NativePipeline {
            pipeline: Arc::new(built.with_event_buffer(NonZeroUsize::new(2).unwrap())),
        };
        let run = pipeline.start(py).unwrap();
        let events = run.events(py).unwrap();
        run.wait(py).unwrap();
        let mut dropped = Vec::new();
        while let Some(item) = events.__next__(py).unwrap() {
            let item: serde_json::Value = serde_json::from_str(&item).unwrap();
            dropped.extend(item["lagged"]["dropped"].as_u64());
        }
        assert!(
            !dropped.is_empty() && dropped.iter().all(|&count| count > 0),
            "{dropped:?}"
        );
    });
}
