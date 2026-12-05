//! What a key's upserts leave in each column its rows may flag unchanged, read in passes over the
//! keys' rows.

use super::super::super::ValueAt;
use super::Changed;

impl Changed<'_> {
    /// The ordinals of the columns a row may flag.
    pub(super) fn flaggable_ordinals(&self) -> Vec<usize> {
        (0..self.columns.len())
            .filter(|&ordinal| self.flaggable(&self.columns[ordinal]))
            .collect()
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
