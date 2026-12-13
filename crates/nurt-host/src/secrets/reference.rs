//! Secret references in a configuration's text values: found, checked and replaced.

use std::fmt;
use std::fmt::Write as _;
use std::path::{Component, Path};

use nurt_connector::text::shown;
use zeroize::Zeroizing;

use super::redact::maskable;
use super::{Redactions, SecretError, SecretFault, SecretKind, SecretReference, SecretResolver};
use crate::limits::SECRET_NAME_BYTES;
use crate::pasted;

/// Bytes: bounds the field path, or the reference, an error names.
pub(super) const FIELD_BYTES: usize = 256;

/// What is wrong with a secret reference.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ReferenceFault {
    /// It has no closing brace.
    #[error("is not closed: a literal `${{` is written `$${{`")]
    Unclosed,
    /// It names no kind this host knows: `env`, `file` or `secret`.
    #[error("is of no known kind: `env`, `file` or `secret`")]
    Kind,
    /// Its name is empty, too long, or holds a control character.
    #[error("has no usable name")]
    Name,
    /// The text is not one reference and nothing else, where one is asked for.
    #[error("is not one reference and nothing else")]
    NotOne,
}

impl SecretReference {
    /// The reference `text` is, where it is one reference and nothing else: a value only a
    /// resolver may give, such as a credential, never written in a configuration itself.
    ///
    /// # Errors
    ///
    /// [`ReferenceFault::NotOne`] for text that holds no reference, more than one, or anything
    /// beside it; the fault of a malformed reference otherwise.
    pub fn parse(text: &str) -> Result<Self, ReferenceFault> {
        match pieces(text)?.as_slice() {
            [Piece::Reference(reference)] => Ok(reference.clone()),
            _ => Err(ReferenceFault::NotOne),
        }
    }
}

/// The reference as a configuration writes it, `${env:NAME}`: where a secret is kept, never the
/// secret.
impl fmt::Display for SecretReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "${{{}:{}}}", self.kind, self.name)
    }
}

/// Why the host refuses `reference`, naming it as a reader may be shown it, and what allows it
/// where an operator may: the variable with `--allow-env`, or the file's directory with
/// `--allow-secret-files`, each the host file's key of the same name.
///
/// A document is hostile input, so the flag is given with its value only where a shell takes the
/// value as it is: a variable's portable name, or a directory of plain characters.
pub(super) fn refusal(reference: &SecretReference) -> String {
    let name = &reference.name;
    let shown_reference = shown(reference, FIELD_BYTES);
    match reference.kind {
        SecretKind::Env => {
            let allow = if pasted::variable(name) {
                format!("allow it with `--allow-env {name}`")
            } else {
                "allow its variable with `--allow-env`".to_owned()
            };
            format!(
                "its reference `{shown_reference}` names a variable this host lets no \
                 configuration reach: {allow} (`allow_env` in the host file)"
            )
        }
        SecretKind::File => {
            let path = Path::new(name);
            let plain = path
                .components()
                .all(|step| matches!(step, Component::RootDir | Component::Normal(_)));
            match path.parent() {
                Some(directory) if plain && path.is_absolute() => {
                    let allow = if pasted::path(directory) {
                        let directory = directory.display();
                        format!("allow its directory with `--allow-secret-files {directory}`")
                    } else {
                        "allow its directory with `--allow-secret-files`".to_owned()
                    };
                    format!(
                        "its reference `{shown_reference}` names a file beneath no directory \
                         this host lets a configuration reach: {allow} (`allow_secret_files` in \
                         the host file)"
                    )
                }
                _ => format!(
                    "its reference `{shown_reference}` names no file by a plain path from the \
                     root, with no `.` or `..`, as this host reaches a secret's file"
                ),
            }
        }
        SecretKind::Named => format!(
            "its reference `{shown_reference}` is to nothing this host resolves: it resolves \
             `${{secret:..}}` only through the secret store it is given"
        ),
    }
}

/// A piece of a text value: text as it is, or a reference to resolve.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Piece<'a> {
    /// Text of the value, borrowed: a copy would be left unwiped.
    Text(&'a str),
    Reference(SecretReference),
}

/// The pieces of `text`: each `${kind:name}` a reference, each `$${` a literal `${`.
pub(super) fn pieces(text: &str) -> Result<Vec<Piece<'_>>, ReferenceFault> {
    let (mut pieces, mut rest) = (Vec::new(), text);
    while let Some(at) = rest.find("${") {
        let after = &rest[at + 2..];
        if rest[..at].ends_with('$') {
            // `$${` is `${`: the text to its first `$`, and on from its brace.
            literal(&mut pieces, &rest[..at]);
            rest = &rest[at + 1..];
            continue;
        }
        literal(&mut pieces, &rest[..at]);
        let end = after.find('}').ok_or(ReferenceFault::Unclosed)?;
        let (kind, name) = after[..end].split_once(':').ok_or(ReferenceFault::Kind)?;
        let kind = match kind {
            "env" => SecretKind::Env,
            "file" => SecretKind::File,
            "secret" => SecretKind::Named,
            _ => return Err(ReferenceFault::Kind),
        };
        let unusable =
            name.is_empty() || name.len() > SECRET_NAME_BYTES || name.chars().any(char::is_control);
        if unusable {
            return Err(ReferenceFault::Name);
        }
        let name = name.to_owned();
        pieces.push(Piece::Reference(SecretReference { kind, name }));
        rest = &after[end + 1..];
    }
    literal(&mut pieces, rest);
    Ok(pieces)
}

/// Adds `text` to `pieces`, unless it is empty.
fn literal<'a>(pieces: &mut Vec<Piece<'a>>, text: &'a str) {
    if !text.is_empty() {
        pieces.push(Piece::Text(text));
    }
}

/// How many of `pieces` are references.
pub(super) fn count(pieces: &[Piece<'_>]) -> usize {
    let reference = |piece: &&Piece<'_>| matches!(piece, Piece::Reference(_));
    pieces.iter().filter(reference).count()
}

/// The text `pieces`, in `field`, make once `secrets` has resolved each reference, every
/// resolved value added to `redactions`; `None` for a text that stays as it is.
pub(super) async fn resolved(
    pieces: &[Piece<'_>],
    field: &str,
    secrets: &dyn SecretResolver,
    redactions: &Redactions,
) -> Option<Result<Zeroizing<String>, SecretError>> {
    // A text with no reference is one piece as it is, or none; a literal `${` makes more.
    if count(pieces) == 0 && pieces.len() < 2 {
        return None;
    }
    let mut secrets_sent = Vec::with_capacity(count(pieces));
    for piece in pieces {
        let Piece::Reference(reference) = piece else {
            continue;
        };
        let secret = match secrets.resolve(reference).await {
            Ok(secret) => secret,
            Err(fault) => return Some(Err(unresolved(field, reference, fault))),
        };
        let value = secret.expose();
        if !value.is_empty() && !maskable(value) {
            let (field, kind) = (field.to_owned(), reference.kind);
            return Some(Err(SecretError::Unredactable { field, kind }));
        }
        redactions.add(value);
        secrets_sent.push(secret);
    }
    let length = |piece: &Piece<'_>| match piece {
        Piece::Text(text) => text.len(),
        Piece::Reference(_) => 0,
    };
    let resolved = secrets_sent.iter().map(|secret| secret.expose().len());
    let length = pieces.iter().map(length).sum::<usize>() + resolved.sum::<usize>();
    // Room for the whole text at once: a buffer that grows leaves copies behind.
    let mut text = Zeroizing::new(String::with_capacity(length));
    let mut values = secrets_sent.iter().map(|secret| secret.expose().as_str());
    for piece in pieces {
        match piece {
            Piece::Text(literal) => text.push_str(literal),
            Piece::Reference(_) => text.push_str(values.next().unwrap_or_default()),
        }
    }
    Some(Ok(text))
}

/// The error of `reference`, in `field`, that did not resolve for `fault`: a refusal names the
/// reference, which holds no secret.
fn unresolved(field: &str, reference: &SecretReference, fault: SecretFault) -> SecretError {
    let field = field.to_owned();
    match fault {
        SecretFault::Refused => SecretError::Refused {
            field,
            reference: reference.clone(),
        },
        source => SecretError::Unresolved {
            field,
            kind: reference.kind,
            source,
        },
    }
}

/// Every text value of `document`, with the path of keys and indexes that leads to it, shown
/// and bounded as an error names it; `path` is the path so far.
pub(super) fn texts<'a>(
    document: &'a mut serde_json::Value,
    path: &mut String,
    texts: &mut Vec<(String, &'a mut String)>,
) {
    let length = path.len();
    match document {
        serde_json::Value::String(text) => {
            let field = if path.is_empty() { "." } else { path.as_str() };
            texts.push((shown(field, FIELD_BYTES), text));
        }
        serde_json::Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                // Writing to a `String` cannot fail.
                write!(path, "[{index}]").ok();
                self::texts(item, path, texts);
                path.truncate(length);
            }
        }
        serde_json::Value::Object(fields) => {
            for (key, value) in fields.iter_mut() {
                if !path.is_empty() {
                    path.push('.');
                }
                path.push_str(key);
                self::texts(value, path, texts);
                path.truncate(length);
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}
