use nurt::{StreamName, StreamSelector};

use super::selected;

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

#[test]
fn a_reset_names_each_stream_as_it_shows_or_by_its_identity() {
    let shown = selected(&names(&["c", "b.c"]), None, false).ok();
    let as_shown = vec![StreamSelector::from("c"), StreamSelector::from("b.c")];
    assert_eq!(shown, Some(as_shown));
    // `a.b` + `c` beside `a` + `b.c`: each named by its namespace and its name apart.
    let within = selected(&names(&["c", "d"]), Some("a.b"), false).ok();
    let identities = ["c", "d"]
        .map(|name| StreamName::with_namespace("a.b", name).expect("a stream's identity"));
    assert_eq!(within, Some(identities.map(StreamSelector::from).to_vec()));
    let bare = selected(&names(&["a.b.c"]), None, true).ok();
    let identity = StreamName::new("a.b.c").expect("a stream's identity");
    assert_eq!(bare, Some(vec![StreamSelector::from(identity)]));
}

#[test]
fn a_reset_refuses_an_identity_no_stream_can_have() {
    for (name, namespace, bare) in [
        ("c", Some(""), false),
        ("", None, true),
        ("", Some("a"), false),
    ] {
        let refused = selected(&names(&[name]), namespace, bare).expect_err("no stream has it");
        assert_eq!(refused.code, Some("stream_invalid"), "{refused:?}");
        assert_eq!(refused.exit, crate::Exit::Config, "{refused:?}");
    }
}
