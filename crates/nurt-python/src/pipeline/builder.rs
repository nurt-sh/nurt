//! `_native.PipelineBuilder`: a pipeline's document, built against a host or reset from its
//! destination alone.

use std::path::PathBuf;
use std::sync::Arc;

use nurt::{ResetScope, StreamName, StreamSelector};
use pyo3::types::{PyString, PyStringMethods as _};
use pyo3::{Bound, FromPyObject, PyErr, Python, pyclass, pymethods};

use super::NativePipeline;
use crate::host::NativeHost;
use crate::{errors, runtime};

/// What a document's errors name it as where it came from no file.
const ORIGIN: &str = "<python>";

/// A pipeline's document, read: built against a host, or reset with its destination placed
/// alone.
#[pyclass(module = "nurt._native", name = "PipelineBuilder", frozen)]
pub(crate) struct NativePipelineBuilder {
    builder: nurt::PipelineBuilder,
}

/// A stream a reset names: as the pipeline's state shows it, or by its identity.
#[derive(FromPyObject)]
pub(crate) enum ResetStream {
    Shown(String),
    Identity {
        namespace: Option<String>,
        name: String,
    },
}

impl ResetStream {
    /// The facade's selector of the stream; a refused identity quotes nothing of what it holds.
    fn selector(self, py: Python<'_>) -> Result<StreamSelector, PyErr> {
        let (namespace, name) = match self {
            Self::Shown(shown) => return Ok(StreamSelector::from(shown)),
            Self::Identity { namespace, name } => (namespace, name),
        };
        let identity = match namespace {
            Some(namespace) => StreamName::with_namespace(namespace, name),
            None => StreamName::new(name),
        };
        identity.map(StreamSelector::from).map_err(|_| {
            errors::config(
                py,
                nurt::codes::STREAM_INVALID,
                "a stream's identity is not valid",
            )
        })
    }
}

#[pymethods]
impl NativePipelineBuilder {
    /// Parses `text`, a document in YAML or JSON.
    #[staticmethod]
    pub(crate) fn parse(py: Python<'_>, text: &Bound<'_, PyString>) -> Result<Self, PyErr> {
        // Refused here so the exception holds nothing of the text: Python's error holds it whole.
        let text = text.to_str().map_err(|_| {
            errors::config(
                py,
                nurt::codes::DOCUMENT_INVALID,
                "the document is not valid Unicode text",
            )
        })?;
        let builder =
            nurt::Pipeline::from_text(text, ORIGIN).map_err(|error| errors::raised(py, &error))?;
        Ok(Self { builder })
    }

    /// Reads and parses the document at `path`.
    #[staticmethod]
    fn read(py: Python<'_>, path: PathBuf) -> Result<Self, PyErr> {
        let read = runtime::wait(py, nurt::Pipeline::from_path(path))?;
        let builder = read.map_err(|error| errors::raised(py, &error))?;
        Ok(Self { builder })
    }

    /// Builds the pipeline against `host`: validates, places and handshakes; no data moves.
    pub(crate) fn build(&self, py: Python<'_>, host: &NativeHost) -> Result<NativePipeline, PyErr> {
        NativePipeline::built(py, self.builder.clone(), host.shared(py)?)
    }

    /// Resets `streams`' committed state, with `tables` dropping their tables too, in one commit,
    /// the destination placed alone on `host`; what was reset, as JSON.
    #[pyo3(signature = (host, streams, *, tables))]
    pub(crate) fn reset(
        &self,
        py: Python<'_>,
        host: &NativeHost,
        streams: Vec<ResetStream>,
        tables: bool,
    ) -> Result<String, PyErr> {
        let builder = self.builder.clone();
        Self::resetting(py, builder, host.shared(py)?, streams, tables)
    }

    /// Resets the whole pipeline whose state no run reads in one commit, the destination placed
    /// alone on `host`: deletes every record of it and drops every table the destination names as
    /// its own; what was reset, as JSON.
    pub(crate) fn reset_all(&self, py: Python<'_>, host: &NativeHost) -> Result<String, PyErr> {
        Self::resetting_all(py, self.builder.clone(), host.shared(py)?)
    }
}

impl NativePipelineBuilder {
    /// Resets `builder`'s `streams` as [`reset`](Self::reset) says, on `host`, the GIL released
    /// while it places the destination and commits.
    pub(crate) fn resetting(
        py: Python<'_>,
        builder: nurt::PipelineBuilder,
        host: Arc<nurt::Host>,
        streams: Vec<ResetStream>,
        tables: bool,
    ) -> Result<String, PyErr> {
        let scope = if tables {
            ResetScope::Tables
        } else {
            ResetScope::Positions
        };
        let streams: Vec<StreamSelector> = streams
            .into_iter()
            .map(|stream| stream.selector(py))
            .collect::<Result<_, _>>()?;
        let reset = runtime::wait(
            py,
            async move { builder.reset(&host, streams, scope).await },
        )?;
        let report = reset.map_err(|error| errors::raised(py, &error))?;
        let shown = serde_json::json!({
            "streams": report.streams,
            "dropped": report.dropped,
            "epoch": report.epoch.0,
        });
        Ok(shown.to_string())
    }

    /// Resets the whole of `builder`'s pipeline as [`reset_all`](Self::reset_all) says, on
    /// `host`, the GIL released while it places the destination and commits.
    pub(crate) fn resetting_all(
        py: Python<'_>,
        builder: nurt::PipelineBuilder,
        host: Arc<nurt::Host>,
    ) -> Result<String, PyErr> {
        let reset = runtime::wait(py, async move { builder.reset_all(&host).await })?;
        let report = reset.map_err(|error| errors::raised(py, &error))?;
        let shown = serde_json::json!({
            "dropped": report.dropped.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "deleted": report.deleted,
            "epoch": report.epoch.0,
        });
        Ok(shown.to_string())
    }
}
