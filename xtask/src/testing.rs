//! Helpers the tests of several modules share.

use std::path::Path;
use std::process::Command;

/// Runs `git args` in `root`, and fails the test when git does.
pub(crate) fn git(root: &Path, args: &[&str]) {
    // `git rebase --exec` exports these, which would send this at the repository being rebased.
    let status = Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .arg("-C")
        .arg(root)
        .args(args)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?}");
}
