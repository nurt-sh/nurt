use std::path::Path;

use super::{changed, committed};

#[test]
fn a_change_lists_what_was_added_then_what_was_removed() {
    let committed = "pub fn nurt::a()\npub fn nurt::b()\n";
    let listed = "pub fn nurt::b()\npub fn nurt::c()\n";
    assert_eq!(
        changed(committed, listed),
        ["+ pub fn nurt::c()", "- pub fn nurt::a()"]
    );
    assert!(changed(listed, listed).is_empty());
}

#[test]
fn a_snapshot_with_the_same_lines_says_how_it_differs() {
    let listed = "pub fn nurt::a()\npub fn nurt::b()\n";
    for (snapshot, said) in [
        ("pub fn nurt::a()\r\npub fn nurt::b()\r\n", "CRLF"),
        ("pub fn nurt::a()\npub fn nurt::b()", "last line"),
        ("pub fn nurt::b()\npub fn nurt::a()\n", "order"),
        (
            "pub fn nurt::a()\npub fn nurt::a()\npub fn nurt::b()\n",
            "repeats",
        ),
    ] {
        let differences = changed(snapshot, listed);
        assert!(
            differences.iter().any(|note| note.contains(said)),
            "{differences:?}"
        );
    }
}

#[test]
fn a_snapshot_that_cannot_be_read_is_an_error_naming_it() {
    let missing = Path::new("/nonexistent/public-api.txt");
    let refused = committed(missing).expect_err("no such file");
    assert!(
        refused.to_string().contains("/nonexistent/public-api.txt"),
        "{refused}"
    );
}
