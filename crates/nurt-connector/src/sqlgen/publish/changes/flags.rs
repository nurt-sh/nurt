//! What a key's upserts leave in each column its rows may flag unchanged, read in passes over the
//! keys' rows: by number ([`Changed::settings`]), or column by column ([`Changed::ordered`]).

use super::super::super::ValueAt;
use super::Changed;

impl Changed<'_> {
    /// The ordinals of the columns a row may flag.
    pub(super) fn flaggable_ordinals(&self) -> Vec<usize> {
        (0..self.columns.len())
            .filter(|&ordinal| self.flaggable(&self.columns[ordinal]))
            .collect()
    }

    /// The common table expressions ending in `_nurt_merged`: each row of `from`, a row of a key
    /// or a row the table holds of it, with each column a row may flag, but those at the ordinals
    /// `raw`, read in a window of its own over the key's rows: as the key's last upsert setting
    /// it, a row `setter` holds of given its alias and the column's ordinal, sets it, or else as
    /// the table's row, a row `held` holds of, holds it; beside the other columns, the op and
    /// `carried`, which `from` holds, as `read`, which `setter` and `held` read beside the op, the
    /// sequence and the flags.
    ///
    /// Each window sorts the key's rows once, and a row holds the table's columns once. A pass
    /// reads as many columns as `Changed::per_pass` says, and each after it reads the next: a
    /// database may form the rows it sorts with the key of each sort of the select beside them,
    /// and refuse a row wider than it takes, as PostgreSQL does.
    pub(super) fn ordered(
        &self,
        from: &str,
        (setter, held): (impl Fn(&str, usize) -> String, &str),
        raw: &[usize],
        (carried, read): (&[&str], &[&str]),
    ) -> String {
        let (keyed, seq) = (self.keyed("_nurt_o"), &self.seq);
        let read_now: Vec<usize> = self
            .flaggable_ordinals()
            .into_iter()
            .filter(|ordinal| !raw.contains(ordinal))
            .collect();
        let mut passes: Vec<&[usize]> = read_now.chunks(self.per_pass).collect();
        if passes.is_empty() {
            passes.push(&[]);
        }
        let mut written = Vec::with_capacity(passes.len());
        let mut previous = from.to_owned();
        for (index, pass) in passes.iter().enumerate() {
            let last = index + 1 == passes.len();
            let mut listed: Vec<String> = self
                .columns
                .iter()
                .enumerate()
                .map(|(ordinal, column)| {
                    if !pass.contains(&ordinal) {
                        return format!("_nurt_o.{column}");
                    }
                    let sets = setter("_nurt_o", ordinal);
                    format!(
                        "FIRST_VALUE(CASE WHEN {sets} OR {held} THEN _nurt_o.{column} END) OVER \
                         (PARTITION BY {keyed} ORDER BY CASE WHEN {sets} THEN 0 WHEN {held} THEN \
                         1 ELSE 2 END, _nurt_o.{seq} DESC) AS {column}"
                    )
                })
                .collect();
            listed.push(format!("_nurt_o.{}", self.op));
            listed.extend(carried.iter().map(|alias| format!("_nurt_o.{alias}")));
            if !last {
                let unchanged = self.unchanged.iter().map(String::as_str);
                let read = unchanged.chain(read.iter().copied());
                listed.extend(read.map(|alias| format!("_nurt_o.{alias}")));
            }
            let name = if last {
                "_nurt_merged".to_owned()
            } else {
                format!("_nurt_merged_{index}")
            };
            written.push(format!(
                "{name} AS (SELECT {} FROM {})",
                listed.join(", "),
                self.flagging(&format!("{previous} _nurt_o"))
            ));
            previous = name;
        }
        written.join(", ")
    }

    /// The common table expressions of what a key's upserts leave in each column a row may flag,
    /// over the rows of `from`, of which those `upsert` holds of, given a row's alias, are its
    /// upserts: `_nurt_numbered`, each key's rows numbered, its upserts first in sequence order;
    /// `_nurt_setting`, each row with the number of its key's last upsert not flagging each column;
    /// and `_nurt_valued`, each with the value that upsert sets, beside the key, the columns no row
    /// flags, the op and `carried`, which `from` holds: the columns a row flags are read no more.
    ///
    /// Each is one pass over the rows of keys, by windows over each key's rows: a column's number
    /// is the greatest of its key, and its value is read at that number as the dialect reads it
    /// (`SqlDialect::value_at`). Nothing the commit computes is joined with anything else it
    /// computes, which a database plans by the rows it expects of each, as PostgreSQL does, and
    /// which it can't expect of rows no statistics describe; and no value is aggregated, as
    /// PostgreSQL has no `MAX` of a boolean.
    pub(super) fn settings(
        &self,
        from: &str,
        upsert: impl Fn(&str) -> String,
        carried: &[&str],
    ) -> String {
        let (seq, pos, upserting) = (&self.seq, &self.pos, &self.upserting);
        let keys = self.keys.join(", ");
        let flaggable = self.flaggable_ordinals();
        // A number, of an upsert, is all a column's greatest is taken of.
        let set: Vec<String> = flaggable
            .iter()
            .map(|&ordinal| {
                format!(
                    "MAX(CASE WHEN _nurt_v.{upserting} = 1 AND NOT {} THEN _nurt_v.{pos} END) \
                     OVER (PARTITION BY {}) AS {}",
                    self.flagged("_nurt_v", ordinal),
                    self.keyed("_nurt_v"),
                    self.set[ordinal],
                )
            })
            .collect();
        let mut valued: Vec<String> = (0..self.columns.len())
            .filter(|ordinal| !flaggable.contains(ordinal))
            .map(|ordinal| format!("_nurt_s.{}", self.columns[ordinal]))
            .collect();
        valued.push(format!("_nurt_s.{}", self.op));
        valued.extend(carried.iter().map(|alias| format!("_nurt_s.{alias}")));
        valued.extend(flaggable.iter().map(|&ordinal| {
            format!(
                "_nurt_s.{}, {} AS {}",
                self.set[ordinal],
                self.value_of(ordinal),
                self.value[ordinal]
            )
        }));
        let upsert = upsert("_nurt_u");
        format!(
            "_nurt_numbered AS (SELECT _nurt_u.*, CASE WHEN {upsert} THEN 1 ELSE 0 END AS \
             {upserting}, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY CASE WHEN {upsert} THEN \
             0 ELSE 1 END, {seq}) AS {pos} FROM {from} _nurt_u), \
             _nurt_setting AS (SELECT _nurt_v.*, {} FROM {}), \
             _nurt_valued AS (SELECT {} FROM _nurt_setting _nurt_s)",
            set.join(", "),
            self.flagging("_nurt_numbered _nurt_v"),
            valued.join(", "),
        )
    }

    /// The value the column at `ordinal` holds in the upsert of each key, among the key's rows
    /// `_nurt_s`, whose number its last upsert not flagging the column has, read over the key's
    /// rows as the dialect reads it.
    fn value_of(&self, ordinal: usize) -> String {
        let (column, set) = (&self.columns[ordinal], &self.set[ordinal]);
        let (keyed, pos) = (self.keyed("_nurt_s"), &self.pos);
        let whole = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
        match self.value_at {
            ValueAt::FirstValue => format!(
                "FIRST_VALUE(_nurt_s.{column}) OVER (PARTITION BY {keyed} ORDER BY CASE WHEN \
                 _nurt_s.{pos} = _nurt_s.{set} THEN 0 ELSE 1 END {whole})"
            ),
            ValueAt::NthValue => {
                // A key whose upserts all flag the column reads its first, which is not used.
                let number = format!("COALESCE(_nurt_s.{set}, 1)");
                let number = match &self.int32 {
                    Some(int32) => format!("CAST({number} AS {int32})"),
                    None => number,
                };
                format!(
                    "NTH_VALUE(_nurt_s.{column}, {number}) OVER (PARTITION BY {keyed} ORDER BY \
                     _nurt_s.{pos} {whole})"
                )
            }
        }
    }
}
