//! What [`ConnectorError::with_hint`](super::ConnectorError::with_hint) and
//! [`with_code`](super::ConnectorError::with_code) take: text, or an `Option` of it.

use std::sync::Arc;

/// A hint as [`ConnectorError::with_hint`](super::ConnectorError::with_hint) takes one: its text,
/// as `&str`, `String`, `Box<str>`, `Arc<str>` or `Cow<str>`, or an [`Option`] of it, `None`
/// being no hint.
///
/// A helper that passes a hint on takes `impl IntoHint`. It is sealed: text, and an `Option` of
/// text, have it, and nothing else may.
pub trait IntoHint: sealed::Text {}

impl<T: sealed::Text> IntoHint for T {}

/// A code as [`ConnectorError::with_code`](super::ConnectorError::with_code) takes one: its
/// text, in the forms [`IntoHint`] takes, or an [`Option`] of it, `None` being no code.
///
/// It is sealed, as `IntoHint` is.
pub trait IntoCode: sealed::Text {}

impl<T: sealed::Text> IntoCode for T {}

mod sealed {
    use std::borrow::Cow;
    use std::sync::Arc;

    /// What [`IntoHint`](super::IntoHint) and [`IntoCode`](super::IntoCode) are sealed by: text,
    /// or an `Option` of it.
    pub trait Text {
        /// The text, or none.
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

    impl Text for Arc<str> {
        fn into_text(self) -> Option<String> {
            Some(self.as_ref().to_owned())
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
pub(super) fn hint(hint: impl IntoHint) -> Option<Box<str>> {
    hint.into_text()
        .filter(|text| !text.trim().is_empty())
        .map(String::into_boxed_str)
}

/// The text of `code`, none where it is none.
pub(super) fn code(code: impl IntoCode) -> Option<Arc<str>> {
    code.into_text().map(Arc::from)
}
