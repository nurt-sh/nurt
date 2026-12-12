//! A native connector's binary placed in the connector directory by its name, as the host finds
//! it: never run, its user's alone, and put in place in one step.

use std::fs::{File, Permissions};
use std::io::{self, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use nurt::ConnectorId;
use nurt_host::Digest;
use sha2::Digest as _;

use super::{InstallError, blocking, directory, io_error, tree};

/// What an install of a native binary placed.
#[derive(Debug)]
pub(crate) struct Placed {
    /// Where the binary lies: `nurt-connector-<name>` in the connector directory.
    pub(crate) path: PathBuf,
    /// The SHA-256 digest of what was written there, as a document's `digest` takes it.
    pub(crate) digest: Digest,
}

/// Places the binary at `binary` in the connector directory `connectors`, made where it is not
/// there, under its own name, `nurt-connector-<name>`, which the host finds the connector whose
/// id's last segment is `<name>` by; what is there is replaced in one step.
///
/// The binary is copied to a file of its own in the connector directory, made mode 0700 and
/// renamed over its place, while the install holds the directory's lock: a pipeline that starts
/// the connector meets the old binary or the new one, whole.
///
/// # Errors
///
/// An [`InstallError`]: the name the host would find no connector by, a directory the host would
/// refuse a connector beneath, a directory connector of that name, or a file that could not be
/// read or written.
pub(crate) async fn place(binary: &Path, connectors: &Path) -> Result<Placed, InstallError> {
    let (name, id) = named(binary)?;
    let into = {
        let (connectors, id) = (connectors.to_owned(), id.clone());
        blocking(move || directory::made(&connectors, &id)).await?
    };
    let locked = tree::locked(&into).await?;
    tree::swept(&into).await;
    let (binary, at) = (binary.to_owned(), into.join(name));
    blocking(move || {
        let digest = written(&binary, &into, &at)?;
        drop(locked);
        match directory::found(&into, &id)? {
            Some(found) if found == at => Ok(Placed { path: at, digest }),
            _ => {
                let unfound =
                    io::Error::other("the host finds no binary of its user's alone there");
                Err(io_error(format!(
                    "finding {} as the host finds it",
                    at.display()
                ))(unfound))
            }
        }
    })
    .await
}

/// The file name `binary` is placed by, `nurt-connector-<name>`, and the id `<name>`, whose
/// connector the host finds by it; refused where the host would find none by it.
fn named(binary: &Path) -> Result<(String, ConnectorId), InstallError> {
    let unnamed = || InstallError::BinaryName {
        path: binary.to_owned(),
    };
    let name = binary
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(unnamed)?;
    let last = name
        .strip_prefix("nurt-connector-")
        .filter(|last| !last.contains('.'))
        .ok_or_else(unnamed)?;
    let id = ConnectorId::parse(last).map_err(|_| unnamed())?;
    Ok((name.to_owned(), id))
}

/// Copies the file at `binary` to a file of its own in `directory`, made mode 0700, and renames
/// that to `at`, over what is there; the digest of what it wrote.
fn written(binary: &Path, directory: &Path, at: &Path) -> Result<Digest, InstallError> {
    let mut source =
        File::open(binary).map_err(io_error(format!("opening {}", binary.display())))?;
    let file = source
        .metadata()
        .map_err(io_error(format!("reading {}", binary.display())))?
        .is_file();
    if !file {
        return Err(InstallError::NoFile {
            path: binary.to_owned(),
        });
    }
    if at.symlink_metadata().is_ok_and(|held| held.is_dir()) {
        return Err(InstallError::TreeThere {
            path: at.to_owned(),
        });
    }
    let making = format!("making a file in {}", directory.display());
    let mut staged = tempfile::Builder::new()
        .prefix(tree::STAGED)
        .tempfile_in(directory)
        .map_err(io_error(making))?;
    let copying = format!("copying {} into {}", binary.display(), directory.display());
    let mut hashing = Hashing {
        file: staged.as_file_mut(),
        hasher: sha2::Sha256::new(),
    };
    io::copy(&mut source, &mut hashing).map_err(io_error(copying.clone()))?;
    let digest = Digest(hashing.hasher.finalize().into());
    let held = staged.as_file();
    held.set_permissions(Permissions::from_mode(0o700))
        .and_then(|()| held.sync_all())
        .map_err(io_error(copying))?;
    staged.persist(at).map_err(|refused| {
        io_error(format!("renaming the copy to {}", at.display()))(refused.error)
    })?;
    // The rename lasts once the directory that names it is written out.
    File::open(directory)
        .and_then(|opened| opened.sync_all())
        .map_err(io_error(format!("writing out {}", directory.display())))?;
    Ok(digest)
}

/// A writer to `file` that hashes what it writes.
struct Hashing<'a> {
    file: &'a mut File,
    hasher: sha2::Sha256,
}

impl io::Write for Hashing<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.file.write(bytes)?;
        self.hasher.update(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
