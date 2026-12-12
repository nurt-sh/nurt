//! What names each code a failure carries, and its connector's hint: whose words they are.

#[cfg(test)]
mod tests;

use super::{ErrorReport, Origin};

/// A code or the connector's hint an [`ErrorReport`] carries, named as whose words it is, as a
/// reader is shown it: a connector's guide is searched by the connector's own code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Said<'a> {
    /// What names it: `the source's code` or `the source's hint` for its connector's words, of
    /// the destination for a destination's, `the host's code` for the code the host serving the
    /// side that failed gave, and `the engine's code` for the engine's own.
    pub label: &'static str,
    /// The code or the hint, shown and bounded as the report holds it.
    pub text: &'a str,
}

impl ErrorReport {
    /// The codes and the connector's hint the report carries, each named as whose words it is,
    /// in the order a reader is shown them: the connector's code and its hint, under its side's
    /// name, then the code the engine or a trusted layer above it gave.
    ///
    /// That code is the host's where a side failed, since a code there that is no connector's is
    /// what the host serving the side gave ([`Origin`]), and the engine's where the engine
    /// failed.
    pub fn said(&self) -> Vec<Said<'_>> {
        let (code, hint, trusted) = match self.origin {
            Origin::Source => ("the source's code", "the source's hint", "the host's code"),
            Origin::Destination => (
                "the destination's code",
                "the destination's hint",
                "the host's code",
            ),
            Origin::Engine => (
                "the connector's code",
                "the connector's hint",
                "the engine's code",
            ),
        };
        let mut said = Vec::new();
        if let Some(text) = &self.connector_code {
            said.push(Said { label: code, text });
        }
        if let Some(text) = &self.connector_hint {
            said.push(Said { label: hint, text });
        }
        if let Some(given) = self.code {
            said.push(Said {
                label: trusted,
                text: given.as_str(),
            });
        }
        said
    }
}
