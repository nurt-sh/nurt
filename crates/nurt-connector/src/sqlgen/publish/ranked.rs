//! Sequences found by ranking rows in sequence order rather than aggregating them: a sequence may
//! be bytes, which not every database takes the greatest or least of, PostgreSQL before 16 among
//! them.

/// The query of the greatest sequence `seq` among the rows of each key of `keys`, which may be
/// none, that `from` reads, a table and what narrows it: the key, under its columns' names, and
/// the sequence as `q`, its row ranked under `rank`.
pub(super) fn ended(keys: &[String], seq: &str, from: &str, [q, rank]: [&str; 2]) -> String {
    let (listed, partition) = if keys.is_empty() {
        (String::new(), String::new())
    } else {
        let keys = keys.join(", ");
        (format!("{keys}, "), format!("PARTITION BY {keys} "))
    };
    format!(
        "SELECT {listed}{seq} AS {q} FROM (SELECT {listed}{seq}, ROW_NUMBER() OVER ({partition}\
         ORDER BY {seq} DESC) AS {rank} FROM {from}) _nurt_r WHERE {rank} = 1"
    )
}

/// The common table expressions `_nurt_runs` and `name`, which holds of each row of `line`, a
/// common table expression of keys' rows and truncates', each of a `kind`, a truncate's 0, at a
/// sequence `q`: `kept`, what it selects of the row, and of each of `firsts`, a value and its
/// alias, the value the first truncate past the row has, or none.
///
/// In order of sequence, greatest first, each truncate starts a run of the rows that follow it,
/// numbered by the count of truncates met, `passed`, so a row's run starts with the first
/// truncate past it: a count and a first value, where the least sequence of the truncates before
/// the row would aggregate sequences.
pub(super) fn first_past(
    name: &str,
    line: &str,
    kept: &str,
    [q, kind, passed]: [&str; 3],
    firsts: &[(&str, &str)],
) -> String {
    let order = format!("ORDER BY {q} DESC, {kind} DESC");
    let firsts: Vec<String> = firsts
        .iter()
        .map(|(value, alias)| {
            format!(
                "CASE WHEN {passed} > 0 THEN FIRST_VALUE({value}) OVER (PARTITION BY {passed} \
                 {order}) END AS {alias}"
            )
        })
        .collect();
    format!(
        "_nurt_runs AS (SELECT _nurt_l.*, COUNT(CASE WHEN {kind} = 0 THEN 1 END) OVER ({order} \
         ROWS UNBOUNDED PRECEDING) AS {passed} FROM {line} _nurt_l), \
         {name} AS (SELECT {kept}, {} FROM _nurt_runs)",
        firsts.join(", ")
    )
}
