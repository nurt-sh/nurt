//! `nurt check`, `discover` and `schema`.

use std::path::Path;

use crate::Exit;
use crate::args::{HostArgs, Side};
use crate::output::{self, Failure, Mode};
use crate::ui::{self, Tone, Ui};

/// Builds and checks the pipeline `document` describes, moving no data.
pub(crate) async fn check(
    document: &Path,
    host: &HostArgs,
    mode: Mode,
    ui: &Ui,
) -> Result<Exit, Failure> {
    ui.task("Placing connectors");
    let builder = crate::host::document(document).await?;
    let pipeline = builder.build(&crate::host::host(host).await?).await?;
    ui.task("Checking");
    let checked = pipeline.check().await?;
    let json = serde_json::to_value(&checked).expect("a check's report serializes");
    let plain = || {
        vec![format!(
            "ok: pipeline {} loads {} from {} into {}",
            checked.pipeline,
            checked.streams.join(", "),
            checked.source.id,
            checked.destination.id
        )]
    };
    let rich = || ui::check(&checked, ui);
    output::result(ui, mode, Some(Tone::Good), plain, rich, &json).await?;
    Ok(Exit::Success)
}

/// Prints the catalog of the source `document` names, its streams not chosen yet.
pub(crate) async fn discover(
    document: &Path,
    host: &HostArgs,
    mode: Mode,
    ui: &Ui,
) -> Result<Exit, Failure> {
    ui.task("Reading the catalog");
    let builder = crate::host::document(document).await?;
    let catalog = builder.discover(&crate::host::host(host).await?).await?;
    let json = serde_json::to_value(&catalog).expect("a catalog serializes");
    let plain = || {
        catalog
            .iter()
            .map(|stream| stream.name().to_string())
            .collect()
    };
    let rich = || ui::catalog(&catalog, ui);
    output::result(ui, mode, None, plain, rich, &json).await?;
    Ok(Exit::Success)
}

/// Prints the document's JSON Schema, or the configuration schema of the connector `id`, placed
/// as a pipeline would place it, on standard output in either mode.
pub(crate) async fn schema(
    document: bool,
    id: Option<&str>,
    role: Side,
    host: &HostArgs,
) -> Result<Exit, Failure> {
    let schema = match (document, id) {
        (true, _) => nurt::Document::json_schema(),
        (false, Some(id)) => {
            let role = match role {
                Side::Source => nurt::Role::Source,
                Side::Destination => nurt::Role::Destination,
            };
            let host = crate::host::host(host).await?;
            host.spec(&nurt::Connector::new(id), role)
                .await?
                .config_schema
        }
        (false, None) => return Err(Failure::usage("name a connector, or --document")),
    };
    let written = serde_json::to_string_pretty(&schema).expect("a schema serializes");
    output::stdout(&format!("{written}\n")).await?;
    Ok(Exit::Success)
}
