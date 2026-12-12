//! A table's identifiers: each follows the destination's rules, and each column a stored row has is
//! named, as a source column's, one of its variants', or a metadata column.

#[cfg(test)]
mod tests;

use nurt_connector::{IdentifierCase, IdentifierChars, IdentifierRules, NameMap};

/// Whether `name` follows `rules`: within their length, in their case and characters, and not a
/// word they reserve, compared as they fold case.
pub(super) fn fits(rules: &IdentifierRules, name: &str) -> bool {
    name.len() <= usize::from(rules.max_len.get())
        && match rules.case {
            IdentifierCase::Lower => !name.chars().any(char::is_uppercase),
            IdentifierCase::Upper => !name.chars().any(char::is_lowercase),
            IdentifierCase::Preserve => true,
        }
        && match rules.chars {
            IdentifierChars::AsciiWord => {
                name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            }
            IdentifierChars::Any => !name.chars().any(char::is_control),
        }
        && !rules.reserved.iter().any(|word| fold(rules, word) == name)
}

/// `text` folded to the case `rules` keep identifiers in.
fn fold(rules: &IdentifierRules, text: &str) -> String {
    match rules.case {
        IdentifierCase::Lower => text.to_lowercase(),
        IdentifierCase::Upper => text.to_uppercase(),
        IdentifierCase::Preserve => text.to_owned(),
    }
}

/// Whether `name`, a table's, follows `rules` and starts with none of the prefixes they reserve
/// for the destination's own tables, compared as the rules fold case.
pub(super) fn fits_table(rules: &IdentifierRules, name: &str) -> bool {
    fits(rules, name)
        && !rules
            .reserved_table_prefixes
            .iter()
            .any(|prefix| fold(rules, name).starts_with(&fold(rules, prefix)))
}

/// Whether `physical`, the identifier of the table of a stream in `namespace`, begins with the
/// namespace as `rules` clean it, a `__` inside it written `_x5f_`, then the `__` that joins it to
/// the stream's name: past the `_` that set it apart from a prefix the destination reserves.
pub(super) fn namespaced(rules: &IdentifierRules, physical: &str, namespace: &str) -> bool {
    let level = cleaned(rules, &namespace.replace("__", "_x5f_"));
    physical
        .trim_start_matches('_')
        .starts_with(&format!("{}__", level.trim_start_matches('_')))
}

/// `text` as `rules` clean an identifier: folded, each character they do not admit written `_`.
fn cleaned(rules: &IdentifierRules, text: &str) -> String {
    fold(rules, text)
        .chars()
        .map(|c| match rules.chars {
            IdentifierChars::AsciiWord if c.is_ascii_alphanumeric() || c == '_' => c,
            IdentifierChars::Any if !c.is_control() => c,
            _ => '_',
        })
        .collect()
}

/// The columns among `fields`, a stored row's, that `names` does not name, leaving out the last
/// `meta`, its metadata columns: a value in one would escape every check.
pub(super) fn unnamed<'a>(fields: &'a [String], names: &NameMap, meta: usize) -> Vec<&'a str> {
    let is_named = |column: &str| names.iter().any(|(_, physical)| physical == column);
    fields[..fields.len().saturating_sub(meta)]
        .iter()
        .map(String::as_str)
        .filter(|column| !is_named(column))
        .collect()
}
