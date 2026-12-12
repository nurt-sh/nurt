//! `nurt connectors`: what the host can place, and what this machine can run of it.

use std::path::{Path, PathBuf};

use nurt::Code;
use nurt_host::ProviderError;

use crate::Exit;
use crate::args::HostArgs;
use crate::output::{self, Failure, Mode};
use crate::ui::{self, Ui};

/// A connector binary a connector directory holds, as the host finds it.
struct Listed {
    /// Its file name.
    name: String,
    /// Where it lies.
    path: PathBuf,
    /// Why the host would not spawn it, where it would not.
    refused: Option<Refusal>,
}

/// Why the host would not spawn a binary: the code its refusal has, and why.
struct Refusal {
    code: &'static str,
    why: String,
}

/// What the host can place: each connector binary its directories hold, marked where the host
/// would refuse it, with why; how it runs local connectors, and where that is in the sandbox,
/// whether this machine can make it; and whether it reaches remote connectors.
///
/// Compiled-in connectors are an embedder's, and the command line has none.
pub(crate) async fn connectors(host: &HostArgs, mode: Mode, ui: &Ui) -> Result<Exit, Failure> {
    let policy = crate::host::policy(host).await?;
    let dirs = policy.connectors.clone();
    let listed = tokio::task::spawn_blocking(move || found_in(&dirs))
        .await
        .unwrap_or_else(|joined| std::panic::resume_unwind(joined.into_panic()));
    let sandbox = crate::host::sandbox(&policy).await;
    let sandboxing = match &sandbox {
        None => ui::Sandboxing::Trusted,
        Some(Ok(())) => ui::Sandboxing::Sandboxed,
        Some(Err(error)) => ui::Sandboxing::Unmade {
            why: error.to_string(),
            hint: error.code().and_then(|code| ui::code_hint(code.as_str())),
        },
    };
    let remotes = if policy.remote.is_some() {
        ui::Remotes::Reached
    } else {
        ui::Remotes::NotReached
    };
    let json = serde_json::json!({
        "local": listed.iter().map(json_of).collect::<Vec<_>>(),
        "sandboxed": !policy.trust_binaries,
        "sandbox": sandbox.as_ref().map(|tried| match tried {
            Ok(()) => serde_json::json!({ "usable": true }),
            Err(error) => serde_json::json!({
                "usable": false,
                "code": error.code().map(Code::as_str),
                "message": error.to_string(),
            }),
        }),
        "remote": policy.remote.is_some(),
    });
    let plain = || plain_lines(&listed, &sandboxing, remotes);
    let rich = || {
        let table: Vec<ui::LocalConnector> = listed
            .iter()
            .map(|found| ui::LocalConnector {
                name: found.name.clone(),
                path: found.path.display().to_string(),
                refused: found.refused.as_ref().map(|refusal| refusal.why.clone()),
            })
            .collect();
        ui::connectors(&table, &sandboxing, remotes, ui)
    };
    output::result(ui, mode, None, plain, rich, &json).await?;
    Ok(Exit::Success)
}

/// Each `nurt-connector-*` entry of each of `dirs`, by its name, with why the host would refuse
/// it there.
fn found_in(dirs: &[PathBuf]) -> Vec<Listed> {
    let mut listed = Vec::new();
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.map_while(Result::ok) {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("nurt-connector-") {
                let refused = refusal(dir, &name);
                let path = entry.path();
                listed.push(Listed {
                    name,
                    path,
                    refused,
                });
            }
        }
    }
    listed.sort_by(|one, other| one.name.cmp(&other.name));
    listed
}

/// Why the host would not spawn the connector `name` in the connector directory `dir`, as it
/// finds one there by its name; none where it would.
fn refusal(dir: &Path, name: &str) -> Option<Refusal> {
    let Some(id) = crate::host::binary_id(name) else {
        let why = "the host finds no connector by this name: it finds one whose id's last segment \
                   is <name> as nurt-connector-<name>, of lower-case letters, digits, `_` and `-`";
        return Some(Refusal {
            code: "binary_name",
            why: why.to_owned(),
        });
    };
    let refused = crate::host::found(dir, &id).err()?;
    let why = match &refused {
        ProviderError::Shared {
            path, owner, mode, ..
        } => format!(
            "{} belongs to user {owner} with mode {mode:o}, so another user may change it",
            path.display()
        ),
        ProviderError::NotFound {
            source: Some(source),
            ..
        } => source.to_string(),
        ProviderError::NotFound { source: None, .. } => {
            "the host finds nothing it would run there, following no link".to_owned()
        }
        other => other.to_string(),
    };
    Some(Refusal {
        code: refused.code(),
        why,
    })
}

/// `found` as JSON: its name, its path and its refusal, coded, or null.
fn json_of(found: &Listed) -> serde_json::Value {
    let refused = found
        .refused
        .as_ref()
        .map(|refusal| serde_json::json!({ "code": refusal.code, "message": refusal.why }));
    serde_json::json!({
        "name": found.name,
        "path": found.path.display().to_string(),
        "refused": refused,
    })
}

/// The lines `--output plain` prints: each binary, with why the host would refuse it, then how
/// local connectors run and whether remote ones are reached.
fn plain_lines(
    listed: &[Listed],
    sandboxing: &ui::Sandboxing,
    remotes: ui::Remotes,
) -> Vec<String> {
    let mut lines: Vec<String> = listed
        .iter()
        .map(|found| match &found.refused {
            None => format!("local   {}", found.path.display()),
            Some(refusal) => format!(
                "local   {}   refused: {}",
                found.path.display(),
                refusal.why
            ),
        })
        .collect();
    lines.push(format!("local connectors run {}", sandboxing.words()));
    let remote = match remotes {
        ui::Remotes::Reached => "are reached over mutual TLS",
        ui::Remotes::NotReached => "are not reached",
    };
    lines.push(format!("remote connectors {remote}"));
    lines
}
