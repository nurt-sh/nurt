//! The host the command line places pipelines by: the operator's host file, then the flags.

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

use crate::args::HostArgs;
use crate::output::Failure;

/// The policy `args` and the operator's file say, a flag given standing in place of the file's
/// setting; with neither, the default host: sandboxed, connectors from
/// `$XDG_DATA_HOME/nurt/connectors`, no secret allowed.
pub(crate) async fn policy(args: &HostArgs) -> Result<nurt::HostFile, Failure> {
    read(args, config().as_deref()).await
}

/// The host `args` and the operator's file allow.
pub(crate) async fn host(args: &HostArgs) -> Result<nurt::Host, Failure> {
    hosted(args, config().as_deref()).await
}

/// Where the operator's host file is looked for where `--host` names none: `nurt/host.yaml`
/// beneath this.
fn config() -> Option<PathBuf> {
    xdg("XDG_CONFIG_HOME", ".config")
}

/// The directory the default host file is looked for in, which no root a connector may write
/// beneath may hold, beside what a host file it read names: whether or not a file is there, a
/// connector could make one for the next run.
pub(crate) fn kept() -> Option<PathBuf> {
    kept_in(config().as_deref())
}

/// The directory [`kept`] names, the default host file looked for beneath `config`.
fn kept_in(config: Option<&Path>) -> Option<PathBuf> {
    config.map(|dir| dir.join("nurt"))
}

/// The host `args` and the operator's file allow, the file looked for beneath `config` where
/// `args` names none, holding what it keeps from every root.
async fn hosted(args: &HostArgs, config: Option<&Path>) -> Result<nurt::Host, Failure> {
    let host = read(args, config).await?.host().await?;
    Ok(match kept_in(config) {
        Some(directory) => host.guarded_dir(directory),
        None => host,
    })
}

/// The policy `args` and the operator's file say, as [`policy`] says, the file looked for beneath
/// `config` where `args` names none.
async fn read(args: &HostArgs, config: Option<&Path>) -> Result<nurt::HostFile, Failure> {
    let file = match &args.file {
        Some(path) => Some(nurt::HostFile::from_path(path).await?),
        None => match config {
            Some(dir) => {
                let path = dir.join("nurt/host.yaml");
                // A missing file is the default host; anything else that cannot be read fails.
                match tokio::fs::metadata(&path).await {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    _ => Some(nurt::HostFile::from_path(&path).await?),
                }
            }
            None => None,
        },
    };
    let mut policy = file.unwrap_or_default();
    replaced(&mut policy.connectors, &args.connectors);
    replaced(&mut policy.allow_write, &args.allow_write);
    replaced(&mut policy.allow_read, &args.allow_read);
    replaced(&mut policy.allow_env, &args.allow_env);
    replaced(&mut policy.allow_secret_files, &args.allow_secret_files);
    if policy.connectors.is_empty() {
        policy
            .connectors
            .extend(xdg("XDG_DATA_HOME", ".local/share").map(|dir| dir.join("nurt/connectors")));
    }
    policy.trust_binaries |= args.trust_binaries;
    policy.allow_network |= args.allow_network;
    if let (Some(cert), Some(key), Some(ca)) = (&args.tls_cert, &args.tls_key, &args.tls_ca) {
        policy.remote = Some(nurt::RemoteFiles::new(cert, key, ca));
    }
    Ok(policy)
}

/// The pipeline the document at `path` describes, read by the facade, which refuses a path that
/// is no regular file and whose errors start with the path; one that cannot be read exits 74.
pub(crate) async fn document(path: &Path) -> Result<nurt::PipelineBuilder, Failure> {
    nurt::Pipeline::from_path(path)
        .await
        .map_err(|error| Failure::of_document(&error))
}

/// Whether this machine can make the sandbox `policy` runs local connectors in, tried as a
/// placement tries it, on a thread that may block; none where `policy` trusts their binaries.
pub(crate) async fn sandbox(policy: &nurt::HostFile) -> Option<Result<(), nurt::Error>> {
    if policy.trust_binaries {
        return None;
    }
    let tried = tokio::task::spawn_blocking(|| nurt::Host::new().usable()).await;
    Some(tried.unwrap_or_else(|joined| std::panic::resume_unwind(joined.into_panic())))
}

/// The id whose connector the host finds by the file name `name`, where it finds one by it:
/// `name` is `nurt-connector-<the id's last segment>`, so the id is that segment, a connector id
/// holding no dot.
pub(crate) fn binary_id(name: &str) -> Option<nurt::ConnectorId> {
    let last = name.strip_prefix("nurt-connector-")?;
    if last.contains('.') {
        return None;
    }
    nurt::ConnectorId::parse(last).ok()
}

/// Where the host finds `id`'s connector in the connector directory `dir`, as it finds one a
/// reference names without a path: a binary, or a directory connector's launcher.
///
/// # Errors
///
/// The host's refusal: [`ProviderError::Shared`](nurt_host::ProviderError::Shared) where it, or a
/// directory on the way to it, is another user's to change, and
/// [`ProviderError::NotFound`](nurt_host::ProviderError::NotFound) where nothing it would run
/// is there.
pub(crate) fn found(
    dir: &Path,
    id: &nurt::ConnectorId,
) -> Result<PathBuf, nurt_host::ProviderError> {
    let local = nurt_host::Local::trusting_binaries().connectors(dir);
    local.resolve(&nurt_host::ConnectorRef::new(id.clone()))
}

/// `$name`, or `$HOME/<fallback>` where it is unset or not absolute; none without a home.
fn xdg(name: &str, fallback: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(fallback)))
}

/// `flags`, where any are given, in place of `setting`.
fn replaced<T: Clone>(setting: &mut Vec<T>, flags: &[T]) {
    if !flags.is_empty() {
        setting.clear();
        setting.extend_from_slice(flags);
    }
}
