use std::path::Path;

use super::{path, variable};

#[test]
fn a_variable_s_name_is_given_to_type_only_in_its_portable_form() {
    for name in ["DB_PASSWORD", "_private", "a1", "Z"] {
        assert!(variable(name), "{name}");
    }
    for name in [
        "",
        "1A",
        "A-B",
        "A B",
        "A;B",
        "A'B",
        "A\"B",
        "A`B`",
        "$(touch pwned)",
        "A\u{1b}[2J",
        "A\u{202e}B",
        "Ä",
    ] {
        assert!(!variable(name), "{name:?}");
    }
}

#[test]
fn a_path_is_given_to_type_only_from_the_root_in_plain_characters() {
    for given in ["/run/secrets", "/srv/nurt-data/v1.2", "/a_b/c-d", "/"] {
        assert!(path(Path::new(given)), "{given}");
    }
    for given in [
        "",
        "relative/dir",
        "/a/../b",
        "/a b",
        "/a;b",
        "/a'b",
        "/a\nb",
        "/$(touch pwned)",
        "/a\u{1b}[2J",
        "/a\u{202e}b",
        "/ä",
    ] {
        assert!(!path(Path::new(given)), "{given:?}");
    }
}
