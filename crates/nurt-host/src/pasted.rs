//! What a refusal may give its reader to type: a value a document named, only where a shell takes
//! it as it is and a terminal shows it as it is.

#[cfg(test)]
mod tests;

use std::path::{Component, Path};

/// Whether `name` is an environment variable's name in its portable form,
/// `[A-Za-z_][A-Za-z0-9_]*`, which a shell takes as it is.
pub(crate) fn variable(name: &str) -> bool {
    let mut characters = name.chars();
    let first = characters
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    first && characters.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Whether `path` is a path from the root of plain characters, letters, digits, `/`, `.`, `_` and
/// `-`, with no `..` step, which a shell takes as it is.
pub(crate) fn path(path: &Path) -> bool {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-');
    let steps = path
        .components()
        .all(|step| matches!(step, Component::RootDir | Component::Normal(_)));
    path.is_absolute() && steps && path.to_str().is_some_and(|text| text.chars().all(plain))
}
