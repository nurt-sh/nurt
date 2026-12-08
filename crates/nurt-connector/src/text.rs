//! Text a connector sent, as a host keeps and shows it: nothing in it is obeyed by a terminal
//! or hidden from a reader, and it has a bounded length.

use std::fmt::{self, Write as _};
use std::mem;

use crate::limits::QUOTED_BYTES;

#[cfg(test)]
mod tests;

/// What ends a text that was cut at its limit.
pub const CUT: &str = " [cut]";

/// What ends a quoted text that was cut at its limit, in place of its closing quote: a `…` in a
/// value is escaped, so no value quoted whole ends so.
pub const QUOTED_CUT: &str = "…\"";

/// `text` as a reader may be shown it, in `bytes` of UTF-8 at most.
///
/// Every character that acts on a terminal, reorders or hides what is around it, or shows as
/// nothing is written as an escape that names it, `\u{202e}`; a run of spaces is one space;
/// and a text that does not fit ends in [`CUT`]. Showing what was shown changes nothing, so
/// every place that receives a connector's text may apply it. No more of `text` is formatted
/// than is kept.
pub fn shown(text: impl fmt::Display, bytes: usize) -> String {
    Showing::new(Form::Shown, bytes).show(text)
}

/// `text` in double quotes as a reader may be shown it, naming that text and no other, within
/// [`QUOTED_BYTES`]: what a message gives a value it names, as a column or the key of a row it
/// refuses, where it has no budget of its own.
///
/// It is [`quoted_within`] that budget; [`in_quotes`](crate::in_quotes) at the crate's root is
/// this function, for a connector whose own `text` or `quoted` would hide this one.
///
/// ```
/// use nurt_connector::text::quoted;
///
/// assert_eq!(quoted("orders"), r#""orders""#);
/// assert_eq!(quoted("a\"b\u{202e}"), r#""a\"b\u{202e}""#);
/// ```
pub fn quoted(text: impl fmt::Display) -> String {
    quoted_within(text, QUOTED_BYTES)
}

/// `text` in double quotes as a reader may be shown it, naming that text and no other, in
/// `bytes` of UTF-8 at most where they hold the opening quote and [`QUOTED_CUT`].
///
/// It is shown as [`shown`] shows it, but that each of these is written as an escape that names
/// it: a `"`, a `\` and a `…`; every space of a run after the first, `\u{20}`; and a mark that
/// would join the opening quote or an escape rather than a character of the text. So a message
/// naming a value names that value alone. A text that does not fit is cut within its quotes and
/// ends in [`QUOTED_CUT`]. Showing a quoted text changes nothing, and a host scrubs a secret
/// from it, whole or cut, as from the text itself; not from a quoted text written again by
/// `{:?}` or JSON, whose escapes are escaped again.
pub fn quoted_within(text: impl fmt::Display, bytes: usize) -> String {
    Showing::new(Form::Quoted, bytes).show(text)
}

/// How a text is shown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Form {
    /// As it reads, a run of spaces as one.
    Shown,
    /// In double quotes, naming its text alone.
    Quoted,
}

impl Form {
    /// What opens the text, and closes it where it is whole.
    const fn quote(self) -> &'static str {
        match self {
            Self::Shown => "",
            Self::Quoted => "\"",
        }
    }

    /// What ends the text where it was cut.
    const fn mark(self) -> &'static str {
        match self {
            Self::Shown => CUT,
            Self::Quoted => QUOTED_CUT,
        }
    }
}

/// Text being shown: what is kept of it so far.
struct Showing {
    text: String,
    form: Form,
    /// Bytes the text may take, what closes it among them.
    bytes: usize,
    /// How much of the text leaves room for the mark of a cut.
    fits_mark: usize,
    /// Whether the last character of the text was a space.
    spaced: bool,
    /// Whether the last character kept is one of the text as it is, which a mark after it
    /// joins, rather than the opening quote or an escape.
    bare: bool,
    cut: bool,
}

impl Showing {
    /// A text of `form` within `bytes`, opened.
    fn new(form: Form, bytes: usize) -> Self {
        let text = String::from(form.quote());
        Self {
            fits_mark: text.len(),
            text,
            form,
            bytes,
            spaced: false,
            bare: false,
            cut: false,
        }
    }

    /// `text` as this shows it, closed, or marked where it was cut.
    fn show(mut self, text: impl fmt::Display) -> String {
        // An error here is the cut, which the mark records.
        write!(self, "{text}").ok();
        if !self.cut {
            self.text.push_str(self.form.quote());
            return self.text;
        }
        self.text.truncate(self.fits_mark);
        if self.form == Form::Shown {
            // The mark starts with a space, which one before it would make a run of.
            let kept = self.text.trim_end_matches(' ').len();
            self.text.truncate(kept);
        }
        self.text.push_str(self.form.mark());
        self.text
    }

    /// Whether `c` is written as an escape: one that deceives, and in quotes one that would
    /// close them, start an escape or read as a cut, and a mark with no character to join.
    fn escapes(&self, c: char) -> bool {
        let quoting = matches!(c, '"' | '\\' | '…') || (!self.bare && joins(c));
        deceives(c) || (self.form == Form::Quoted && quoting)
    }

    /// Keeps `c` as the escape that names it.
    fn escape(&mut self, c: char) -> fmt::Result {
        let escape: String = if c == ' ' {
            c.escape_unicode().collect()
        } else {
            c.escape_default().collect()
        };
        self.keep(&escape)?;
        self.bare = false;
        Ok(())
    }

    /// Keeps `piece` whole, or cuts the text.
    fn keep(&mut self, piece: &str) -> fmt::Result {
        if self.text.len() + piece.len() + self.form.quote().len() > self.bytes {
            self.cut = true;
            return Err(fmt::Error);
        }
        self.text.push_str(piece);
        if self.text.len() + self.form.mark().len() <= self.bytes {
            self.fits_mark = self.text.len();
        }
        Ok(())
    }
}

impl fmt::Write for Showing {
    fn write_str(&mut self, piece: &str) -> fmt::Result {
        if self.cut {
            return Err(fmt::Error);
        }
        let mut buffer = [0; 4];
        for c in piece.chars() {
            let spaced = mem::replace(&mut self.spaced, c == ' ');
            // A reader counts no run of spaces: shown it is one, and quoted each after the
            // first is named.
            if c == ' ' && spaced {
                if self.form == Form::Quoted {
                    self.escape(c)?;
                }
            } else if self.escapes(c) {
                self.escape(c)?;
            } else {
                self.keep(c.encode_utf8(&mut buffer))?;
                self.bare = true;
            }
        }
        Ok(())
    }
}

/// Whether `c` could deceive a reader shown it raw: a control, a format character, a
/// separator of lines, a space that is not U+0020, a character that shows as nothing, or
/// one with no meaning of its own.
///
/// Identifiers refuse such characters, so two that read alike are alike.
pub fn deceives(c: char) -> bool {
    c.is_control() || blank(c) || format(c) || ignorable(c) || unmeaning(c)
}

/// Whether `c` is a mark, which joins the character before it.
fn joins(c: char) -> bool {
    use unicode_general_category::{GeneralCategory as Category, get_general_category};
    matches!(
        get_general_category(c),
        Category::NonspacingMark | Category::SpacingMark | Category::EnclosingMark
    )
}

/// The separators of lines and paragraphs, the spaces other than U+0020, and the letters
/// that show as blank.
fn blank(c: char) -> bool {
    matches!(
        c,
        '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{2800}'
                | '\u{3000}'
    )
}

/// The format characters: the marks, embeddings, overrides and isolates that reorder text,
/// the joiners and spaces of no width, and the marks that shape or annotate what is around
/// them.
fn format(c: char) -> bool {
    matches!(
        c,
        '\u{ad}'
            | '\u{600}'..='\u{605}'
            | '\u{61c}'
            | '\u{6dd}'
            | '\u{70f}'
            | '\u{890}'..='\u{891}'
            | '\u{8e2}'
            | '\u{180e}'
            | '\u{200b}'..='\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2060}'..='\u{206f}'
            | '\u{feff}'
            | '\u{fff9}'..='\u{fffb}'
            | '\u{110bd}'
            | '\u{110cd}'
            | '\u{13430}'..='\u{1343f}'
            | '\u{1bca0}'..='\u{1bca3}'
            | '\u{1d173}'..='\u{1d17a}'
    )
}

/// The characters a renderer ignores by default: fillers, variation selectors and tags.
fn ignorable(c: char) -> bool {
    matches!(
        c,
        '\u{34f}'
            | '\u{115f}'..='\u{1160}'
            | '\u{17b4}'..='\u{17b5}'
            | '\u{180b}'..='\u{180f}'
            | '\u{3164}'
            | '\u{fe00}'..='\u{fe0f}'
            | '\u{ffa0}'
            | '\u{fff0}'..='\u{fff8}'
            | '\u{e0000}'..='\u{e0fff}'
    )
}

/// The characters with no meaning a reader shares: those of private use, and those that
/// are no character.
fn unmeaning(c: char) -> bool {
    matches!(
        c,
        '\u{e000}'..='\u{f8ff}'
            | '\u{fdd0}'..='\u{fdef}'
            | '\u{f0000}'..='\u{10ffff}'
    ) || u32::from(c) & 0xfffe == 0xfffe
}
