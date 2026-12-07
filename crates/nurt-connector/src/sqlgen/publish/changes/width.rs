//! How many columns the statement computing a change stream's merge holds in its widest select
//! list and the widest row it sorts, and how it reads flagged columns so that both fit the
//! dialect's limit.

use super::super::super::{SqlDialect, ValueAt};
use crate::destination::{ChangeColumns, Deletion, MergeKey};
use crate::error::{ConnectorError, LimitExceeded, Result};

/// How a commit reads, where rows may flag columns unchanged, the value each flagged column takes:
/// that of the key's last upsert not flagging it, or else the row the table holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::sqlgen) enum Reading {
    /// By number: each key's upserts numbered in sequence order, each column's number taken
    /// beside the column, and its value read at that number as the dialect reads it
    /// (`SqlDialect::value_at`), one pass for every column where the dialect reads `NTH_VALUE`;
    /// about twice the table's columns in one row, and four times as many sorted where it reads
    /// `FIRST_VALUE`.
    Numbered,
    /// Column by column: each column's value read in a window of its own over the key's rows and
    /// the row the table holds, its upserts setting it first and that row next; a sort for each
    /// column, and about the table's columns in one row, in passes of as many columns as the
    /// rows they sort leave room for, where the dialect's windows allow one for each column.
    Ordered,
}

/// The shape of a change stream's table, as far as the width of its merge goes.
#[derive(Clone, Copy, Debug)]
pub(in crate::sqlgen) struct Shape {
    /// The table's columns.
    pub(super) columns: usize,
    /// Its key's columns.
    pub(super) keys: usize,
    /// Whether its rows carry unchanged flags.
    pub(super) unchanged: bool,
    /// Whether its deletes mark rows rather than remove them.
    pub(super) soft: bool,
}

impl Shape {
    /// The shape of a change stream's table of `columns` columns, merged by `key` as `changes`
    /// says.
    pub(in crate::sqlgen) fn of(columns: usize, key: &MergeKey, changes: &ChangeColumns) -> Self {
        Self {
            columns,
            keys: key.columns.len(),
            unchanged: changes.unchanged.is_some(),
            soft: matches!(changes.deletion, Deletion::Soft { .. }),
        }
    }

    /// The columns a row may flag: every column but the key's and the sequence, where rows carry
    /// flags.
    fn flaggable(self) -> usize {
        if self.unchanged {
            self.columns.saturating_sub(self.keys + 1)
        } else {
            0
        }
    }

    /// Whether rows may flag any column.
    pub(super) fn flags(self) -> bool {
        self.flaggable() > 0
    }

    /// The columns of the row each pass over a key's rows reads once they are ranked: a row of a
    /// key, its op and flags, and, where deletes are hard, its rank, its last delete and the last
    /// truncate; where deletes mark, its key's six facts and four deletes.
    fn row(self) -> usize {
        let unchanged = usize::from(self.unchanged);
        let facts = if self.soft { 10 } else { 3 };
        self.columns + 1 + unchanged + facts
    }

    /// The columns in the widest select list of the statement computing the merge, reading
    /// flagged columns as `reading` says, or with none to read.
    ///
    /// With N the table's columns and F those a row may flag, it is N + 5, the insert into
    /// staging, where deletes are hard; with flags read by number, N + 7 + F, each row with its
    /// flags' marker and number beside a number for each column it may flag. Where deletes mark,
    /// it is N + 21, a key's row with what its passes computed; with flags read by number, at
    /// least N + 14 + F.
    pub(super) fn listed(self, reading: Option<Reading>) -> usize {
        let columns = self.columns;
        // The insert into staging: the staging columns, the table's and the op.
        let inserted = columns + 5;
        let widest = if self.soft {
            // A key's row with nine of its facts, whether the table holds it and its least
            // sequence; then a truncate's time, a sequence and a kind, the count of truncates
            // met, the next truncate and its time, and four of the key's deletions.
            inserted.max(columns + 21)
        } else {
            inserted
        };
        match reading {
            // Then the row's flags' marker and number, and each flaggable column's number.
            Some(Reading::Numbered) => widest.max(self.row() + 2 + self.flaggable()),
            Some(Reading::Ordered) | None => widest,
        }
    }

    /// The columns of the widest row the statement sorts where flagged columns are read in a sort
    /// each, as PostgreSQL forms the rows of a select's windows.
    ///
    /// That is the row the select reads with the key of each of its sorts beside it, and the
    /// value of each window but the last as it is read. By number with `FIRST_VALUE`, it is the
    /// numbered row with a key and a value for each column; column by column, the row a pass reads
    /// with the byte of a set flag, and a key and a value for each column it reads: one, at the
    /// least, with a column to spare, a pass reading as many columns as the dialect's limit leaves
    /// room for ([`Shape::pass`]).
    pub(super) fn sorted(self, reading: Option<Reading>, value_at: ValueAt) -> usize {
        let flaggable = self.flaggable();
        match (reading, value_at) {
            (Some(Reading::Numbered), ValueAt::FirstValue) => {
                self.row() + 2 + flaggable + (2 * flaggable).saturating_sub(1)
            }
            (Some(Reading::Ordered), _) => self.row() + 2 + SPARE,
            (Some(Reading::Numbered), ValueAt::NthValue) | (None, _) => 0,
        }
    }

    /// The fewest columns a dialect's select list and the rows it sorts must hold for the
    /// statement computing the merge, reading flagged columns as `reading` and `value_at` say.
    pub(super) fn widest(self, reading: Option<Reading>, value_at: ValueAt) -> usize {
        self.listed(reading).max(self.sorted(reading, value_at))
    }

    /// The columns each pass reading flagged columns column by column reads, in a dialect whose
    /// select lists and sorted rows hold at most `max_columns`: as many as leave the row the pass
    /// sorts within it with a column to spare, the row it reads with the byte of a set flag and a
    /// key and a value for each, and at least one.
    pub(super) fn pass(self, max_columns: usize) -> usize {
        (max_columns.saturating_sub(self.row() + SPARE) / 2).max(1)
    }

    /// The windows of their own, over each key's rows in an order of their own, the statement
    /// computing the merge reads flagged columns with, as `reading` and `value_at` say: one a
    /// column, but where they are read by number at a number each row states (`NTH_VALUE`), and
    /// but a deletion time, which is read apart.
    pub(super) fn windows(self, reading: Option<Reading>, value_at: ValueAt) -> usize {
        let flaggable = self.flaggable();
        match (reading, value_at) {
            (Some(Reading::Numbered), ValueAt::FirstValue) => flaggable,
            (Some(Reading::Ordered), _) => flaggable - usize::from(self.soft),
            (Some(Reading::Numbered), ValueAt::NthValue) | (None, _) => 0,
        }
    }

    /// How `dialect` reads the flags of the change stream `key` merges into a table of `columns`
    /// columns, as [`Shape::reading`] says, where its commit merges changes: none for a history or
    /// a child table, whose commit plans no change merge and is held to no limit of one.
    pub(in crate::sqlgen) fn merging<D: SqlDialect>(
        dialect: &D,
        columns: usize,
        key: &MergeKey,
        changes: &ChangeColumns,
    ) -> Result<Option<Reading>> {
        if key.history.is_some() || key.root.is_some() {
            return Ok(None);
        }
        Self::of(columns, key, changes).reading(dialect)
    }

    /// How `dialect` merges the table, its statement within the dialect's limits: reading flagged
    /// columns by number where that fits, column by column where only that does, and `None` where
    /// rows flag nothing.
    ///
    /// Where nothing fits, it is a `Data` error coded `limit_exceeded`, the limit of the columns
    /// of a change stream's table: the widest table of the same key and deletes the dialect
    /// merges, and the table's columns. That tells a user what to drop, where the limit the
    /// statement would exceed, of a select list's columns or a statement's windows, would not.
    pub(in crate::sqlgen) fn reading<D: SqlDialect>(self, dialect: &D) -> Result<Option<Reading>> {
        let fitting = |shape: Self| {
            let mut readings = shape.readings().iter().copied();
            readings.find(|reading| shape.fits(dialect, *reading))
        };
        if let Some(reading) = fitting(self) {
            return Ok(reading);
        }
        let narrower = |columns| Self { columns, ..self };
        let widest = (0..self.columns)
            .rev()
            .find(|columns| fitting(narrower(*columns)).is_some())
            .unwrap_or_default();
        Err(ConnectorError::exceeds(LimitExceeded {
            name: COLUMNS,
            limit: u64::try_from(widest).unwrap_or(u64::MAX),
            actual: u64::try_from(self.columns).unwrap_or(u64::MAX),
        }))
    }

    /// The ways of reading the table's flags, in the order they are tried: by number, then
    /// column by column, where rows flag columns, and `None`, where they flag none.
    fn readings(self) -> &'static [Option<Reading>] {
        if self.flags() {
            &[Some(Reading::Numbered), Some(Reading::Ordered)]
        } else {
            &[None]
        }
    }

    /// Whether the statement computing the merge, reading flagged columns as `reading` says, fits
    /// `dialect`'s limits of columns ([`SqlDialect::max_columns`]) and of windows
    /// ([`SqlDialect::max_windows`]).
    fn fits<D: SqlDialect>(self, dialect: &D, reading: Option<Reading>) -> bool {
        let value_at = dialect.value_at();
        self.widest(reading, value_at) <= dialect.max_columns()
            && dialect
                .max_windows()
                .is_none_or(|windows| self.windows(reading, value_at) <= windows)
    }
}

/// The columns a pass reading flagged columns column by column leaves to spare in the rows it
/// sorts, which PostgreSQL 19 forms as [`Shape::sorted`] counts: so that a database forming one
/// column more refuses no commit after its rows are staged.
const SPARE: usize = 1;

/// The name of the limit of the columns of a change stream's table, which the widest table a
/// dialect merges a change stream into sets.
const COLUMNS: &str = "columns of a change stream's table";
