//! What [`ConnectorError::with_hint`](super::ConnectorError::with_hint) takes: a hint's text, or
//! an `Option` of one.

/// A hint as [`ConnectorError::with_hint`](super::ConnectorError::with_hint) takes one: its text,
/// as `&str`, `String`, `Box<str>` or `Cow<str>`, or an [`Option`] of it, `None` being no hint.
///
/// It is sealed: text, and an `Option` of text, have it, and nothing else may.
pub trait IntoHint: sealed::Text {}

impl<T: sealed::Text> IntoHint for T {}

mod sealed {
    use std::borrow::Cow;

    /// What [`IntoHint`](super::IntoHint) is sealed by: text, or an `Option` of it.
    pub trait Text {
        /// The hint's text, or none.
        fn into_text(self) -> Option<String>;
    }

    impl Text for &str {
        fn into_text(self) -> Option<String> {
            Some(self.to_owned())
        }
    }

    impl Text for String {
        fn into_text(self) -> Option<String> {
            Some(self)
        }
    }

    impl Text for &String {
        fn into_text(self) -> Option<String> {
            Some(self.clone())
        }
    }

    impl Text for Box<str> {
        fn into_text(self) -> Option<String> {
            Some(self.into_string())
        }
    }

    impl Text for Cow<'_, str> {
        fn into_text(self) -> Option<String> {
            Some(self.into_owned())
        }
    }

    impl<T: Text> Text for Option<T> {
        fn into_text(self) -> Option<String> {
            self.and_then(Text::into_text)
        }
    }
}

/// The text of `hint` that is a hint: none where it is none, or nothing but whitespace.
pub(super) fn text(hint: impl IntoHint) -> Option<Box<str>> {
    hint.into_text()
        .filter(|text| !text.trim().is_empty())
        .map(String::into_boxed_str)
}
