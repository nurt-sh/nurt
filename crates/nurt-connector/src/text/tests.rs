use proptest::prelude::*;

use super::{CUT, QUOTED_CUT, quoted, quoted_within, shown};
use crate::limits::QUOTED_BYTES;

/// Every character of a general category that hides, reorders, breaks or pads the text
/// around it, or acts on a terminal, and every one a renderer ignores by default: all but
/// the space itself.
fn deceiving() -> regex::Regex {
    let categories = r"\p{Cc}\p{Cf}\p{Zl}\p{Zp}\p{Zs}\p{Co}\p{Default_Ignorable_Code_Point}";
    let noncharacters = r"\p{Noncharacter_Code_Point}";
    regex::Regex::new(&format!("[{categories}{noncharacters}--[ ]]")).expect("a valid class")
}

fn characters() -> impl Iterator<Item = char> {
    (0..=u32::from(char::MAX)).filter_map(char::from_u32)
}

#[test]
fn every_character_that_can_deceive_a_reader_is_shown_as_an_escape_that_names_it() {
    let deceiving = deceiving();
    let mut buffer = [0; 4];
    let mut escaped = 0_u32;
    for c in characters() {
        let raw: &str = c.encode_utf8(&mut buffer);
        if !deceiving.is_match(raw) {
            continue;
        }
        escaped += 1;
        let text = shown(format_args!("a{c}b"), 64);
        let escape: String = c.escape_default().collect();
        assert_eq!(text, format!("a{escape}b"), "U+{:04X}", u32::from(c));
        assert!(text.is_ascii(), "U+{:04X}", u32::from(c));
    }
    // Controls, format characters, separators, spaces, private use and ignorables: none of
    // the categories is empty.
    assert!(escaped > 130_000, "{escaped}");
}

#[test]
fn letters_marks_digits_symbols_and_punctuation_are_shown_as_they_are() {
    let kept = regex::Regex::new(r"^[\p{L}\p{M}\p{N}\p{P}\p{S}]$").expect("a valid class");
    let (deceiving, mut buffer) = (deceiving(), [0; 4]);
    let mut same = 0_u32;
    for c in characters() {
        let raw: &str = c.encode_utf8(&mut buffer);
        if !kept.is_match(raw) || deceiving.is_match(raw) {
            continue;
        }
        // The blank of Braille is a symbol that shows as a space.
        if c == '\u{2800}' {
            continue;
        }
        same += 1;
        assert_eq!(shown(raw, 64), raw, "U+{:04X}", u32::from(c));
    }
    assert!(same > 100_000, "{same}");
}

#[test]
fn a_character_that_shows_as_blank_is_escaped_whatever_its_category() {
    for c in [
        '\u{2800}', '\u{3164}', '\u{115f}', '\u{ffa0}', '\u{a0}', '\u{3000}',
    ] {
        let text = shown(c, 64);
        assert!(text.starts_with("\\u{"), "U+{:04X}: {text}", u32::from(c));
    }
}

#[test]
fn what_a_terminal_would_obey_reads_as_text_on_one_line() {
    let hostile = "\u{1b}[2J\u{1b}]0;title\u{7}\r INFO fake\n  pass S-CHECK\u{9b}2J\u{7f}";
    let text = shown(hostile, 256);
    assert_eq!(
        text,
        r"\u{1b}[2J\u{1b}]0;title\u{7}\r INFO fake\n pass S-CHECK\u{9b}2J\u{7f}"
    );
}

#[test]
fn a_run_of_spaces_is_one_space() {
    for (given, kept) in [
        ("a b", "a b"),
        ("a  b", "a b"),
        ("x)          pass S-RESUME", "x) pass S-RESUME"),
        ("  lead and trail  ", " lead and trail "),
        // Spaces in pieces of a text formatted apart are one run.
        ("a \t b", r"a \t b"),
    ] {
        assert_eq!(shown(given, 64), kept, "{given:?}");
    }
    assert_eq!(shown(format_args!("{}{}", "a ", " b"), 64), "a b");
    let padded = format!("x){}pass", " ".repeat(1 << 16));
    assert_eq!(shown(padded, 64), "x) pass");
}

#[test]
fn a_text_that_fits_is_kept_whole_and_one_that_does_not_is_cut_and_marked() {
    for bytes in [CUT.len(), 7, 16, 64, 2048] {
        for length in 0..=bytes + 3 {
            let given = "x".repeat(length);
            let text = shown(&given, bytes);
            if length <= bytes {
                assert_eq!(text, given, "{length} in {bytes}");
            } else {
                assert_eq!(text.len(), bytes, "{length} in {bytes}");
                let kept = text.strip_suffix(CUT).expect("a cut text is marked");
                assert!(given.starts_with(kept));
            }
        }
    }
}

#[test]
fn a_text_is_cut_between_characters_and_escapes_never_within_one() {
    for wide in ["é", "名", "🦀", "\u{202e}", "\n"] {
        for lead in 0..12 {
            let given = format!("{}{}", "x".repeat(lead), wide.repeat(64));
            let text = shown(&given, 48);
            assert!(text.len() <= 48, "{wide:?} {lead}");
            let kept = text.strip_suffix(CUT).expect("a cut text is marked");
            let whole = shown(&given, usize::MAX);
            assert!(whole.starts_with(kept), "{wide:?} {lead}: {text}");
            // What follows the kept text is a whole character or escape.
            let piece = shown(wide, 64);
            assert_eq!(
                (kept.len() - lead) % piece.len(),
                0,
                "{wide:?} {lead}: {text}"
            );
        }
    }
}

#[test]
fn a_cut_leaves_no_space_before_its_mark() {
    let text = shown("abcdefghi jklmnop", 16);
    assert_eq!(text, format!("abcdefghi{CUT}"));
}

/// Counts how much of it was formatted.
struct Counted<'a>(&'a std::cell::Cell<usize>);

impl std::fmt::Display for Counted<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for _ in 0..1_000_000 {
            self.0.set(self.0.get() + 1);
            formatter.write_str("0123456789")?;
        }
        Ok(())
    }
}

#[test]
fn no_more_of_a_text_is_formatted_than_is_kept() {
    let pieces = std::cell::Cell::new(0);
    let text = shown(Counted(&pieces), 100);
    assert_eq!(text.len(), 100);
    assert!(pieces.get() <= 11, "{}", pieces.get());
    let both = shown(format_args!("{}{}", Counted(&pieces), "tail"), 100);
    assert!(!both.contains("tail"));
}

#[test]
fn a_limit_smaller_than_the_mark_keeps_the_mark_alone() {
    assert_eq!(shown("abcdefgh", 3), CUT);
    assert_eq!(shown("ab", 3), "ab");
}

/// The text the inside of a quoted text names, each escape read back; none where it holds one
/// that `quoted` does not write.
fn unescaped(inside: &str) -> Option<String> {
    let mut inner = inside.chars();
    let mut text = String::new();
    while let Some(c) = inner.next() {
        if c != '\\' {
            text.push(c);
            continue;
        }
        let escaped = match inner.next()? {
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'u' => {
                let (hex, rest) = inner.as_str().strip_prefix('{')?.split_once('}')?;
                inner = rest.chars();
                char::from_u32(u32::from_str_radix(hex, 16).ok()?)?
            }
            other @ ('"' | '\\') => other,
            _ => return None,
        };
        text.push(escaped);
    }
    Some(text)
}

/// The text a whole quoted text names; none where it is not one.
fn unquoted(quoted: &str) -> Option<String> {
    let inside = quoted.strip_prefix('"')?.strip_suffix('"')?;
    if inside.ends_with('\u{2026}') {
        return None;
    }
    unescaped(inside)
}

/// What a quoted text that was cut kept of its text; none where it was not cut.
fn kept(quoted: &str) -> Option<String> {
    unescaped(quoted.strip_prefix('"')?.strip_suffix(QUOTED_CUT)?)
}

#[test]
fn a_quoted_text_reads_as_one_text_between_its_quotes() {
    for (given, quoted_as) in [
        ("orders", r#""orders""#),
        ("", r#""""#),
        ("say \"hi\"", r#""say \"hi\"""#),
        (r"C:\temp", r#""C:\\temp""#),
        // An escape's text reads apart from the character it names.
        (r"\u{202e}", r#""\\u{202e}""#),
        ("\u{202e}evil", r#""\u{202e}evil""#),
        ("line\nbreak", r#""line\nbreak""#),
        // Every space of a run is kept, which a reader could not count were they shown.
        ("a  b", r#""a \u{20}b""#),
        (" lead", r#"" lead""#),
        // A value's own ellipsis reads apart from the mark of a cut.
        ("wait…", r#""wait\u{2026}""#),
        // A mark joins what is before it: the opening quote or an escape is not the value's.
        ("\u{301}e", r#""\u{301}e""#),
        ("\"\u{301}", r#""\"\u{301}""#),
        ("e\u{301}", "\"e\u{301}\""),
        (" \u{301}", "\" \u{301}\""),
    ] {
        let text = quoted_within(given, 64);
        assert_eq!(text, quoted_as, "{given:?}");
        assert_eq!(unquoted(&text).as_deref(), Some(given), "{given:?}");
    }
}

#[test]
fn a_mark_that_would_join_what_quoting_adds_is_escaped_and_one_after_the_value_s_own_is_not() {
    let marks = regex::Regex::new(r"^\p{M}$").expect("a valid class");
    let mut buffer = [0; 4];
    let mut met = 0_u32;
    for c in characters() {
        if !marks.is_match(c.encode_utf8(&mut buffer)) {
            continue;
        }
        met += 1;
        let escape: String = c.escape_default().collect();
        for given in [format!("{c}x"), format!("\"{c}x"), format!("a  {c}x")] {
            let text = quoted_within(&given, 64);
            assert!(!text.contains(c), "U+{:04X}: {text}", u32::from(c));
            assert!(text.contains(&escape), "U+{:04X}: {text}", u32::from(c));
        }
        if !super::deceives(c) {
            assert_eq!(quoted_within(format!("a{c}"), 64), format!("\"a{c}\""));
        }
    }
    assert!(met > 2_000, "{met}");
}

#[test]
fn quoted_alone_gives_a_value_the_budget_a_message_gives_one() {
    let long = "x".repeat(4 * QUOTED_BYTES);
    for given in ["orders", "a\"b\u{202e}", long.as_str()] {
        assert_eq!(
            quoted(given),
            quoted_within(given, QUOTED_BYTES),
            "{given:?}"
        );
    }
    assert_eq!(quoted(&long).len(), QUOTED_BYTES);
    assert!(quoted(&long).ends_with(QUOTED_CUT));
}

#[test]
fn a_quoted_text_that_does_not_fit_is_cut_within_its_quotes_and_marked() {
    for bytes in [1 + QUOTED_CUT.len(), 16, 64, 2048] {
        for length in 0..=bytes + 3 {
            let given = "x".repeat(length);
            let text = quoted_within(&given, bytes);
            if length + 2 <= bytes {
                assert_eq!(text, format!("\"{given}\""), "{length} in {bytes}");
            } else {
                assert_eq!(text.len(), bytes, "{length} in {bytes}");
                let kept = kept(&text).expect("a cut text is marked");
                assert!(given.starts_with(&kept), "{length} in {bytes}");
            }
        }
    }
}

#[test]
fn a_quoted_text_cut_reads_apart_from_one_whole_and_from_a_text_shown_cut() {
    let cut = quoted_within("x".repeat(64), 16);
    assert!(cut.ends_with(QUOTED_CUT) && !cut.ends_with(CUT), "{cut}");
    for whole in ["x…", "x…\"", "x\u{2026}\\"] {
        let text = quoted_within(whole, 64);
        assert!(!text.ends_with(QUOTED_CUT), "{text}");
        assert_eq!(unquoted(&text).as_deref(), Some(whole));
    }
}

#[test]
fn a_limit_smaller_than_the_quote_and_the_mark_keeps_them_alone() {
    assert_eq!(quoted_within("abcdefgh", 3), format!("\"{QUOTED_CUT}"));
    assert_eq!(quoted_within("a", 3), "\"a\"");
}

#[test]
fn no_more_of_a_quoted_text_is_formatted_than_is_kept() {
    let pieces = std::cell::Cell::new(0);
    let text = quoted_within(Counted(&pieces), 100);
    assert_eq!(text.len(), 100);
    assert!(pieces.get() <= 11, "{}", pieces.get());
}

proptest! {
    #[test]
    fn showing_what_was_shown_changes_nothing(given in any::<String>(), bytes in 6_usize..200) {
        let once = shown(&given, bytes);
        prop_assert_eq!(shown(&once, bytes), once.clone());
        prop_assert_eq!(shown(&once, usize::MAX), once);
    }

    #[test]
    fn a_shown_text_holds_nothing_that_deceives(given in any::<String>()) {
        let text = shown(&given, usize::MAX);
        prop_assert!(!deceiving().is_match(&text), "{:?}", text);
        prop_assert!(!text.contains("  "));
    }

    #[test]
    fn a_quoted_text_names_its_text_and_showing_it_changes_nothing(
        given in any::<String>(),
        bytes in 1 + QUOTED_CUT.len()..200,
    ) {
        let text = quoted_within(&given, bytes);
        prop_assert!(text.len() <= bytes, "{:?}", text);
        prop_assert!(!deceiving().is_match(&text), "{:?}", text);
        prop_assert_eq!(shown(&text, bytes), text.clone());
        if let Some(kept) = kept(&text) {
            prop_assert!(given.starts_with(&kept), "{:?}", text);
        } else {
            prop_assert_eq!(unquoted(&text), Some(given));
        }
    }

    #[test]
    fn a_shown_text_is_the_same_in_json_and_out(given in any::<String>()) {
        let text = shown(&given, 512);
        let json = serde_json::to_string(&text).expect("a string serializes");
        // Nothing but the quote and the backslash needs JSON's own escapes.
        prop_assert!(json.is_ascii() || !deceiving().is_match(&json));
        let back: String = serde_json::from_str(&json).expect("it parses");
        prop_assert_eq!(back, text);
    }
}
