use std::error::Error as _;
use std::io;
use std::path::{Path, PathBuf};

use rustix::io::Errno;

use super::{GrantKind, OsError, SandboxError};

/// The launcher failed, as `error` says.
fn failed(error: io::Error) -> SandboxError {
    SandboxError::failed(Path::new("/usr/bin/bwrap"), error)
}

#[test]
fn launchers_that_failed_are_equal_where_the_system_gave_one_error() {
    let denied = || failed(io::Error::from(Errno::ACCESS));
    let refused = denied();
    assert_eq!(refused, refused.clone());
    assert_eq!(refused, denied());
    // Of the same kind, each a permission denied, and of another error number.
    let unpermitted = failed(io::Error::from(Errno::PERM));
    assert_ne!(refused, unpermitted);
    assert_ne!(refused, failed(io::Error::from(Errno::NOENT)));
}

/// A step that failed, for a reason of its own.
#[derive(Debug, thiserror::Error)]
#[error("the step failed")]
struct Step(#[source] Why);

#[derive(Debug, thiserror::Error)]
#[error("the reason")]
struct Why;

#[test]
fn a_launcher_that_failed_shows_the_systems_error_and_its_causes() {
    let refused = failed(io::Error::other(Step(Why)));
    assert_eq!(refused.code(), "sandbox_failed");
    let cause = refused.source().expect("a cause");
    let os = cause.downcast_ref::<OsError>().expect("the system's error");
    assert_eq!(cause.to_string(), os.io().to_string());
    let why = cause.source().expect("the system's error's own cause");
    assert!(why.downcast_ref::<Why>().is_some(), "{why}");
}

#[test]
fn a_grant_s_refusal_gives_a_path_to_type_only_where_a_shell_takes_it_as_it_is() {
    // What a document's `access` may name: a command a shell runs, an escape a terminal obeys,
    // and a mark that reorders what is shown.
    let hostile = [
        "/data/$(touch pwned)",
        "/data/a\u{1b}[2J",
        "/data/a\u{202e}b",
    ];
    for (kind, flag) in [
        (GrantKind::Write, "--allow-write"),
        (GrantKind::Read, "--allow-read"),
    ] {
        for path in hostile {
            let said = SandboxError::Outside {
                path: PathBuf::from(path),
                kind,
            }
            .to_string();
            assert!(said.contains(&format!("with `{flag}` (")), "{said}");
            assert!(!said.contains(&format!("{flag} {path}")), "{said}");
        }
        let said = SandboxError::Outside {
            path: PathBuf::from("/data/out"),
            kind,
        }
        .to_string();
        assert!(said.contains(&format!("`{flag} /data/out`")), "{said}");
    }
    for path in hostile.into_iter().chain(["/data/out"]) {
        for kind in [GrantKind::Write, GrantKind::Read] {
            let path = PathBuf::from(path);
            let refusals = [
                SandboxError::Outside {
                    path: path.clone(),
                    kind,
                },
                SandboxError::Root { path, kind },
            ];
            for refused in refusals {
                let said = refused.to_string();
                let escaped = nurt_connector::text::shown(&said, said.len() * 2);
                assert_eq!(said, escaped, "nothing in it acts on a terminal");
            }
        }
    }
}
