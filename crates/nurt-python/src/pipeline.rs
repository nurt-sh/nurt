//! `_native.Pipeline`: a pipeline built against a host, and the calls on it.

mod builder;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use builder::NativePipelineBuilder;

use std::sync::Arc;

use pyo3::{PyErr, Python, pyclass, pymethods};

use crate::run::NativeRun;
use crate::{errors, runtime};

/// A built pipeline: after the build no configuration error can occur.
#[pyclass(module = "nurt._native", name = "Pipeline", frozen)]
pub(crate) struct NativePipeline {
    pipeline: Arc<nurt::Pipeline>,
}

#[pymethods]
impl NativePipeline {
    /// The pipeline as its document, in JSON.
    pub(crate) fn document(&self) -> String {
        serde_json::to_string(self.pipeline.document())
            .expect("a built pipeline's document has a key only as a secret reference")
    }

    /// Does what `build` does again, now: validates and handshakes; no data moves.
    pub(crate) fn check(&self, py: Python<'_>) -> Result<(), PyErr> {
        let pipeline = Arc::clone(&self.pipeline);
        let checked = runtime::wait(py, async move { pipeline.check().await })?;
        checked
            .map(drop)
            .map_err(|error| errors::raised(py, &error))
    }

    /// The source's catalog, as JSON.
    pub(crate) fn discover(&self, py: Python<'_>) -> Result<String, PyErr> {
        let pipeline = Arc::clone(&self.pipeline);
        let found = runtime::wait(py, async move { pipeline.discover().await })?;
        let catalog = found.map_err(|error| errors::raised(py, &error))?;
        Ok(serde_json::to_string(&catalog).expect("a catalog serializes"))
    }

    /// Starts a run; it is cancelled once every handle to it is dropped.
    pub(crate) fn start(&self, py: Python<'_>) -> Result<NativeRun, PyErr> {
        runtime::get(py)?;
        NativeRun::started(py, self.pipeline.start())
    }

    /// Runs to the end, the GIL released; a first Ctrl-C stops after the next commit, a second
    /// cancels the run and raises.
    pub(crate) fn run(&self, py: Python<'_>) -> Result<(String, Option<String>), PyErr> {
        self.start(py)?.wait(py)
    }
}

impl NativePipeline {
    /// `builder` built against `host`, the GIL released while it places and handshakes.
    pub(crate) fn built(
        py: Python<'_>,
        builder: nurt::PipelineBuilder,
        host: Arc<nurt::Host>,
    ) -> Result<Self, PyErr> {
        let built = runtime::wait(py, async move { builder.build(&host).await })?;
        let pipeline = built.map_err(|error| errors::raised(py, &error))?;
        Ok(Self {
            pipeline: Arc::new(pipeline),
        })
    }
}
