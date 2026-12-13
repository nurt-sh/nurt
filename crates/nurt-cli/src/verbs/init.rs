//! `nurt init`: a starter document.

use std::path::Path;

use tokio::io::AsyncWriteExt as _;

use crate::Exit;
use crate::output::{self, Failure, Mode};
use crate::ui::{self, Ui};

/// A pipeline of the reference connectors: the generator's rows loaded into SQLite in the
/// document's directory, which the destination is let write.
///
/// Both paths are relative, so they are the document's directory's wherever it is run from: the
/// grant is taken from the directory, and the destination starts in it.
const STARTER: &str = "\
# A starter pipeline: rows the generator makes, loaded into SQLite beside this file.
# `nurt check nurt.yaml` builds it; `nurt run nurt.yaml` loads it, with the generator and
# SQLite connectors where your host finds them (`nurt connectors`). Its paths are relative to
# this file's directory, wherever you run it from. A sandboxed connector writes only where its
# host lets it: pass `--allow-write` naming this directory, or `--trust-binaries`.
version: 1
pipeline: starter
source:
  connector: sh.nurt.generator
  config: { seed: 7, streams: [{ name: events, rows: 1000 }] }
destination:
  connector: sh.nurt.sqlite
  config: { path: starter.db }
  access: { write: [.] }
streams:
  - name: events
";

/// Writes the starter document at `path`, which must not exist.
pub(crate) async fn init(path: &Path, mode: Mode, ui: &Ui) -> Result<Exit, Failure> {
    let text = STARTER;
    let creating =
        |error: std::io::Error| Failure::io(&format!("creating {}", path.display()), &error);
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await
        .map_err(creating)?;
    let written = async {
        file.write_all(text.as_bytes()).await?;
        file.flush().await
    };
    if let Err(error) = written.await {
        // A failed write leaves no file to refuse the next attempt.
        tokio::fs::remove_file(path).await.ok();
        return Err(Failure::io(&format!("writing {}", path.display()), &error));
    }
    let wrote = || vec![format!("wrote {}", path.display())];
    let json = serde_json::json!({ "wrote": path.display().to_string() });
    let rich = || {
        let shown = path.display();
        let next = [format!("nurt check {shown}"), format!("nurt run {shown}")];
        ui::created(path, &next, ui)
    };
    output::result(ui, mode, None, wrote, rich, &json).await?;
    Ok(Exit::Success)
}
