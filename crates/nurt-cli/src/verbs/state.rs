//! `nurt state reset`, of streams or of a whole pipeline.

#[cfg(test)]
mod tests;

use std::path::Path;

use nurt::{ResetScope, StreamName, StreamSelector};

use crate::Exit;
use crate::args::HostArgs;
use crate::output::{self, Failure, Mode};
use crate::ui::{self, Tone, Ui};

/// The streams `names` name: each as the pipeline's state shows it, or by its identity, a name in
/// `namespace`, or in no namespace where `no_namespace` says.
///
/// # Errors
///
/// `stream_invalid` for an identity no stream can have, as an empty name or namespace.
pub(crate) fn selected(
    names: &[String],
    namespace: Option<&str>,
    no_namespace: bool,
) -> Result<Vec<StreamSelector>, Failure> {
    let selector = |name: &String| {
        let identity = match (namespace, no_namespace) {
            (Some(namespace), _) => StreamName::with_namespace(namespace, name),
            (None, true) => StreamName::new(name),
            (None, false) => return Ok(StreamSelector::from(name)),
        };
        identity.map(StreamSelector::from).map_err(|error| {
            let message = format!("a stream's identity is not one: {error}");
            let code = nurt::codes::STREAM_INVALID.as_str();
            Failure::coded(Exit::Config, code, message)
        })
    };
    names.iter().map(selector).collect()
}

/// Resets `streams` of the pipeline `document` describes, each as the pipeline's state shows it or
/// by its identity: their positions, or their tables too where `tables` asks; the destination is
/// placed alone.
pub(crate) async fn reset(
    document: &Path,
    streams: &[StreamSelector],
    tables: bool,
    host: &HostArgs,
    mode: Mode,
    ui: &Ui,
) -> Result<Exit, Failure> {
    ui.task("Resetting");
    let builder = crate::host::document(document).await?;
    let host = crate::host::host(host).await?;
    let scope = if tables {
        ResetScope::Tables
    } else {
        ResetScope::Positions
    };
    let reset = builder.reset(&host, streams.iter().cloned(), scope).await?;
    let json = serde_json::json!({
        "streams": reset.streams,
        "dropped": reset.dropped,
        "epoch": reset.epoch.0,
    });
    let plain = || {
        let named: Vec<String> = streams.iter().map(ToString::to_string).collect();
        vec![format!(
            "reset {} at epoch {}",
            named.join(", "),
            reset.epoch.0
        )]
    };
    let rich = || {
        let streams: Vec<String> = reset.streams.iter().map(ToString::to_string).collect();
        let dropped: Vec<String> = reset.dropped.iter().map(ToString::to_string).collect();
        ui::reset(&streams, &dropped, reset.epoch.0, ui)
    };
    output::result(ui, mode, Some(Tone::Good), plain, rich, &json).await?;
    Ok(Exit::Success)
}

/// Resets the whole pipeline `document` describes, whose state no run reads: deletes every record
/// of its state and drops every table the destination names as its own; the destination is placed
/// alone.
pub(crate) async fn reset_all(
    document: &Path,
    host: &HostArgs,
    mode: Mode,
    ui: &Ui,
) -> Result<Exit, Failure> {
    ui.task("Resetting");
    let builder = crate::host::document(document).await?;
    let host = crate::host::host(host).await?;
    let reset = builder.reset_all(&host).await?;
    let dropped: Vec<String> = reset.dropped.iter().map(ToString::to_string).collect();
    let json = serde_json::json!({
        "dropped": dropped,
        "deleted": reset.deleted,
        "epoch": reset.epoch.0,
    });
    let plain = || {
        vec![format!(
            "reset the pipeline at epoch {}: {}, {}",
            reset.epoch.0,
            ui::counted(dropped.len(), "table dropped", "tables dropped"),
            ui::counted(reset.deleted, "record deleted", "records deleted")
        )]
    };
    let rich = || ui::reset(&[], &dropped, reset.epoch.0, ui);
    output::result(ui, mode, Some(Tone::Good), plain, rich, &json).await?;
    Ok(Exit::Success)
}
