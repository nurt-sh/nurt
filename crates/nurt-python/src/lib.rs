//! The native half of the `nurt` Python package, imported as `nurt._native`; the package's
//! typed Python layer is its public API.
//!
//! ```text
//! >>> import nurt
//! >>> nurt.__version__
//! '0.0.0'
//! ```
//!
//! Fallible functions return `Result<T, PyErr>`, never the `PyResult` alias: mutation testing
//! offers `Ok(..)` only for a type spelled `Result`.

#![forbid(unsafe_code)]

mod arrow;
mod awaitable;
mod calls;
mod certify;
mod destination;
#[cfg(test)]
mod embedded;
mod errors;
mod host;
mod json;
mod landed;
mod merge;
mod pipeline;
mod run;
mod runtime;
mod secrets;
mod serve;
mod source;
#[cfg(test)]
mod tests;
mod transform;

use pyo3::types::{PyModule, PyModuleMethods as _, PyTuple};
use pyo3::{Bound, PyErr, pymodule};

/// The extension module `nurt._native`.
#[pymodule]
#[pyo3(name = "_native")]
fn native(module: &Bound<'_, PyModule>) -> Result<(), PyErr> {
    register(module)
}

/// The codes of the failures the Rust SDK names, which a Python connector raises as Rust's do.
const CODES: [(&str, &str); 16] = [
    ("COMMIT_STALE", nurt_connector::COMMIT_STALE),
    ("TABLE_OWNED", nurt_connector::TABLE_OWNED),
    ("SCHEMA_CONFLICT", nurt_connector::SCHEMA_CONFLICT),
    ("COLUMN_MISSING", nurt_connector::COLUMN_MISSING),
    ("RETENTION_LOST", nurt_connector::RETENTION_LOST),
    ("CURSOR_UNISSUED", nurt_connector::CURSOR_UNISSUED),
    ("LIMIT_EXCEEDED", nurt_connector::LIMIT_EXCEEDED),
    ("TYPE_UNSTORABLE", nurt_connector::TYPE_UNSTORABLE),
    ("TEXT_UNSTORABLE", nurt_connector::TEXT_UNSTORABLE),
    ("VALUE_OUT_OF_RANGE", nurt_connector::VALUE_OUT_OF_RANGE),
    (
        "VALUE_UNREPRESENTABLE",
        nurt_connector::VALUE_UNREPRESENTABLE,
    ),
    ("SCHEMA_MISSING", nurt_connector::SCHEMA_MISSING),
    ("TABLE_MISSING", nurt_connector::TABLE_MISSING),
    ("PERMISSION_DENIED", nurt_connector::PERMISSION_DENIED),
    ("STREAM_NAME_INVALID", nurt_connector::STREAM_NAME_INVALID),
    ("PARTITION_ID_INVALID", nurt_connector::PARTITION_ID_INVALID),
];

/// Adds the extension's classes and functions to `module`.
fn register(module: &Bound<'_, PyModule>) -> Result<(), PyErr> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    // The codes a host keeps for its own findings, which no connector may give.
    let host_codes = PyTuple::new(module.py(), nurt_connector::wire::HOST_CODES)?;
    module.add("HOST_CODES", host_codes)?;
    for (name, code) in CODES {
        module.add(name, code)?;
    }
    // The columns of a change batch the Rust SDK names, which a Python read's batch carries.
    for (name, column) in [
        ("OP_COLUMN", nurt_connector::OP_COLUMN),
        ("SEQ_COLUMN", nurt_connector::SEQ_COLUMN),
        ("UNCHANGED_COLUMN", nurt_connector::UNCHANGED_COLUMN),
    ] {
        module.add(name, column)?;
    }
    module.add_class::<host::NativeHost>()?;
    module.add_class::<pipeline::NativePipeline>()?;
    module.add_class::<pipeline::NativePipelineBuilder>()?;
    module.add_class::<run::NativeRun>()?;
    module.add_class::<run::NativeEvents>()?;
    module.add_class::<source::context::NativeStreamContext>()?;
    module.add_class::<source::context::NativeCheckpoint>()?;
    module.add_class::<source::context::NativeChanges>()?;
    module.add_class::<source::context::NativeNotice>()?;
    module.add_class::<source::NativeSourceFactory>()?;
    module.add_class::<destination::NativeDestinationFactory>()?;
    module.add_class::<transform::NativeTransform>()?;
    module.add_function(pyo3::wrap_pyfunction!(serve::serve, module)?)?;
    module.add_function(pyo3::wrap_pyfunction!(arrow::table_schema, module)?)?;
    module.add_function(pyo3::wrap_pyfunction!(
        destination::minimal_capabilities,
        module
    )?)?;
    module.add_function(pyo3::wrap_pyfunction!(
        destination::unreadable_capabilities,
        module
    )?)?;
    module.add_function(pyo3::wrap_pyfunction!(landed::answer, module)?)?;
    module.add_function(pyo3::wrap_pyfunction!(errors::in_quotes, module)?)?;
    merge::register(module)?;
    module.add_function(pyo3::wrap_pyfunction!(certify::clauses, module)?)?;
    module.add_function(pyo3::wrap_pyfunction!(certify::certify_source, module)?)?;
    module.add_function(pyo3::wrap_pyfunction!(
        certify::certify_destination,
        module
    )?)?;
    module.add_function(pyo3::wrap_pyfunction!(certify::certify_transform, module)?)?;
    Ok(())
}
