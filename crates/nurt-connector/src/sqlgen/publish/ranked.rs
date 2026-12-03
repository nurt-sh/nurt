//! Sequences found by ranking rows in sequence order rather than aggregating them: a sequence may
//! be bytes, which not every database takes the greatest or least of, PostgreSQL before 16 among
//! them.

/// Which end of a key's sequences [`ended`] reads.
#[derive(Clone, Copy)]
pub(super) enum End {
    /// The greatest sequence.
    Greatest,
    /// The least sequence.
    Least,
}

/// The query of the sequence `seq` at `end` among the rows of each key of `keys`, which may be
/// none, that `from` reads, a table and what narrows it: the key, under its columns' names, and
/// the sequence as `q`, its row ranked under `rank`.
pub(super) fn ended(
    keys: &[String],
    seq: &str,
    from: &str,
    end: End,
    [q, rank]: [&str; 2],
) -> String {
    let (listed, partition) = if keys.is_empty() {
        (String::new(), String::new())
    } else {
        let keys = keys.join(", ");
        (format!("{keys}, "), format!("PARTITION BY {keys} "))
    };
    let order = match end {
        End::Greatest => " DESC",
        End::Least => "",
    };
    format!(
        "SELECT {listed}{seq} AS {q} FROM (SELECT {listed}{seq}, ROW_NUMBER() OVER ({partition}\
         ORDER BY {seq}{order}) AS {rank} FROM {from}) _nurt_r WHERE {rank} = 1"
    )
}

/// The common table expressions `_nurt_runs` and `name`, which holds of each key's row of
/// `line`, a common table expression of keys' rows and truncates', each of a `kind`, a
/// truncate's 0, at a sequence `q`: its key `keys`, its kind, and as `next` the sequence of the
/// first truncate past it, or none.
///
/// In order of sequence, greatest first, each truncate starts a run of the rows that follow it,
/// numbered by the count of truncates met, `passed`, so a row's run starts with the first
/// truncate past it: a count and a first value, where the least sequence of the truncates before
/// the row would aggregate sequences.
pub(super) fn first_past(
    name: &str,
    line: &str,
    keys: &str,
    [q, kind, passed, next]: [&str; 4],
) -> String {
    let order = format!("ORDER BY {q} DESC, {kind} DESC");
    format!(
        "_nurt_runs AS (SELECT _nurt_l.*, COUNT(CASE WHEN {kind} = 0 THEN 1 END) OVER ({order} \
         ROWS UNBOUNDED PRECEDING) AS {passed} FROM {line} _nurt_l), \
         {name} AS (SELECT {keys}, {kind}, CASE WHEN {passed} > 0 THEN FIRST_VALUE({q}) OVER \
         (PARTITION BY {passed} {order}) END AS {next} FROM _nurt_runs)"
    )
}
