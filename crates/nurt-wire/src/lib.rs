//! The wire protocol between nurt and connectors that run out of process: the messages of
//! package `nurt.connector.v1`, the codec carrying Arrow batches in them, the limits each end
//! enforces on what it receives, and the flow control of its calls.

#![forbid(unsafe_code)]

// Kani compiles every crate aborting, and runs nothing it compiles.
#[cfg(all(panic = "abort", not(kani)))]
compile_error!(
    "nurt-wire refuses a frame Arrow panics on by unwinding: build with panic = \"unwind\""
);

pub mod aligned;
pub mod bounded;
pub mod codec;
pub mod error;
pub mod flow;
pub mod limits;
pub mod plane;
pub mod scan;
#[cfg(test)]
mod testing;
#[cfg(feature = "tls")]
pub mod tls;
pub mod trace;

/// The messages of package `nurt.connector.v1`, and its `Connector` service's client
/// (`connector_client`) and server (`connector_server`) for every call but the data plane's,
/// which [`plane`] serves and calls, generated from the `.proto` files under `proto/` by
/// `cargo xtask codegen`.
#[expect(
    clippy::doc_markdown,
    clippy::large_enum_variant,
    clippy::struct_excessive_bools,
    reason = "generated code keeps the .proto files' comments and messages as written"
)]
#[expect(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::default_trait_access,
    clippy::too_many_lines,
    unused_qualifications,
    reason = "tonic's generated client and server are written in its style, not this workspace's"
)]
#[path = "generated/nurt.connector.v1.rs"]
pub mod v1;

pub use codec::{
    Cut, Decoder, Encoder, IpcFrame, Shape, Weigher, Weight, child_fields, quiet_panics,
    schema_held_bytes, schema_message_bytes,
};
pub use error::{Frame, Part, Problem, WireError};
pub use limits::{Limit, Limits, Refusal, Shortfall};
pub use prost;
pub use tonic;

/// The protocol's major version: a peer of another major version is refused at the handshake.
///
/// It stays as it is until the core freezes, after the initial connectors, and is set then: a
/// change to the wire before the freeze does not move it. While it is held, a host and a
/// connector built from different commits may differ on the wire with no version to tell them
/// apart, so both are built from one commit.
pub const PROTOCOL_MAJOR: u32 = 9;

/// The handshake's feature a host offers to read back what a destination published, and a
/// destination that can accepts: then it serves `ReadPublished`.
pub const PUBLISHED: &str = "published";

/// The handshake's feature a host offers to ask where a source stands outside the engine, and a
/// source that tells accepts: then it serves `ReadAcknowledged`.
pub const ACKNOWLEDGED: &str = "acknowledged";
