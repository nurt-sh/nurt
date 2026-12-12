//! The connector directory an install places a connector in: made where it is not there, each
//! directory it makes its user's alone, and refused where the host would refuse a connector
//! beneath it, as the host itself finds one.

use std::fs::DirBuilder;
use std::io;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};

use nurt::ConnectorId;
use nurt_host::{ConnectorRef, Local, ProviderError};

use super::{InstallError, io_error};

/// The connector directory `connectors`, as an absolute path, made where it is not there, each
/// directory made on the way mode 0700; refused, what this made removed, where the host would
/// refuse a connector beneath a directory there, `id`'s looked up as the host looks it up.
///
/// The path is the one the host searches, links unresolved.
pub(super) fn made(connectors: &Path, id: &ConnectorId) -> Result<PathBuf, InstallError> {
    let absolute = std::path::absolute(connectors)
        .map_err(io_error(format!("resolving {}", connectors.display())))?;
    let missing: Vec<&Path> = absolute
        .ancestors()
        .take_while(|dir| dir.symlink_metadata().is_err())
        .collect();
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&absolute)
        .map_err(io_error(format!("making {}", absolute.display())))?;
    if let Err(refused) = found(&absolute, id) {
        // Deepest first, and only while empty: what this made, and nothing put there since.
        for made in missing {
            std::fs::remove_dir(made).ok();
        }
        return Err(refused);
    }
    Ok(absolute)
}

/// Where the host finds `id`'s connector in the connector directory `connectors`, as it finds a
/// connector a reference names without a path; none where nothing it would run is there, or
/// what is there, which an install replaces, is not its user's alone.
///
/// # Errors
///
/// [`InstallError::Shared`] where a directory on the way to it is one another user may change,
/// which the host refuses every connector beneath.
pub(super) fn found(connectors: &Path, id: &ConnectorId) -> Result<Option<PathBuf>, InstallError> {
    let last = id.as_str().rsplit('.').next().unwrap_or(id.as_str());
    let entry = connectors.join(format!("nurt-connector-{last}"));
    let local = Local::trusting_binaries().connectors(connectors);
    match local.resolve(&ConnectorRef::new(id.clone())) {
        Ok(path) => Ok(Some(path)),
        Err(ProviderError::NotFound { .. }) => Ok(None),
        Err(ProviderError::Shared { path, .. }) if path.starts_with(&entry) => Ok(None),
        Err(ProviderError::Shared {
            path, owner, mode, ..
        }) => Err(InstallError::Shared { path, owner, mode }),
        Err(other) => Err(InstallError::Io {
            context: format!("finding {} as the host finds it", entry.display()),
            source: io::Error::other(other),
        }),
    }
}
