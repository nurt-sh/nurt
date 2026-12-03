//! The statement computing a history table's commit: each key's events in order, which of them
//! change its versions, and the versions and closings those make.
//!
//! A key's events are its current version, then by sequence its admitted upserts and deletes,
//! and a delete for each truncate sequenced past its current version or one of its upserts.
//! Whether an event acts follows from the key's last version or upsert before it and whether a
//! delete came since: after a delete nothing is current, or where deletes are soft, a deleted
//! version of the last one's data; after an upsert, a version of its data, whether it opened one
//! or equalled the current. An upsert acts unless that version is current, not deleted and of
//! its hash; a delete acts where that version is current and, where deletes are soft, not
//! deleted. Each acting event closes the version the acting event before it opened, so a version
//! lasts until the next acting event of its key begins.
//!
//! An acting event begins when it says, or at the latest instant its key held before it where
//! that is later: the latest beginning or end of the key's versions the table holds, and the
//! latest beginning of the acting events before it. So no version ends before it begins,
//! whatever times a source sends.
use super::super::super::tables::STAGING_COLUMNS;
use super::super::super::{Sql, SqlDialect, SqlPlanner};
use super::super::ranked::{End, ended, first_past};
use super::{BOUND, BURIED, CLOSED, OPENED, Versioned};

impl<D: SqlDialect> SqlPlanner<D> {
    /// The statement computing into staging the versions the commit opens, the closings of the
    /// current versions, and where deletes are hard, the keys it buried and the bound it raised.
    pub(super) fn chained<'a>(&'a self, versioned: &Versioned<'_>) -> Sql<'a, D> {
        let mut sql = self.sql();
        let staging_columns: Vec<String> = STAGING_COLUMNS.iter().map(|c| self.quote(c)).collect();
        sql.push(&format!(
            "INSERT INTO {} ({}, {}) WITH ",
            versioned.staging,
            staging_columns.join(", "),
            versioned.names()
        ));
        self.events(&mut sql, versioned);
        sql.push(&chain(versioned));
        outcomes(self, &mut sql, versioned);
        sql
    }

    /// Writes the common table expressions of each key's events into `sql`: `_nurt_admitted`,
    /// the commit's rows that apply, `_nurt_truncates` among them for a change stream, and
    /// `_nurt_events`, with each event's kind.
    fn events(&self, sql: &mut Sql<'_, D>, versioned: &Versioned<'_>) {
        let (names, keys) = (versioned.names(), versioned.keys.join(", "));
        let kind = &versioned.aliases.kind;
        let Some((changed, op)) = versioned.changed.as_ref().zip(versioned.op.as_ref()) else {
            let of = versioned.of;
            sql.push(&format!(
                "_nurt_admitted AS (SELECT {names} FROM {} WHERE ",
                versioned.staging
            ));
            self.rows_of(sql, of.staged, of.pipeline, of.epoch, of.segments);
            sql.push(&format!(
                "), _nurt_keys AS (SELECT DISTINCT {keys} FROM _nurt_admitted), {}, \
                 _nurt_events AS (SELECT {names}, 0 AS {kind} FROM _nurt_anchors UNION ALL SELECT \
                 {names}, 1 FROM _nurt_admitted)",
                anchors(versioned)
            ));
            return;
        };
        self.admitting(sql, changed);
        sql.push(&truncating(versioned, op));
    }
}

/// The common table expressions of a change stream's events: its truncates, the keys the commit
/// touches, their current versions, and each key's events, a truncate among them where it is the
/// first past a version or an upsert of the key.
fn truncating(versioned: &Versioned<'_>, op: &str) -> String {
    let Versioned {
        target,
        seq,
        is_current,
        aliases,
        ..
    } = versioned;
    let (names, keys) = (versioned.names(), versioned.keys.join(", "));
    let kind = &aliases.kind;
    // A truncate's delete of each key takes its sequence, validity and deletion time.
    let truncated: Vec<&str> = [seq, &versioned.valid_from]
        .into_iter()
        .chain(&versioned.at)
        .map(String::as_str)
        .collect();
    let kept_keys: Vec<String> = versioned
        .keys
        .iter()
        .map(|key| format!("_nurt_p.{key}"))
        .collect();
    // Each anchor and upsert of a key meets the truncates in one ordered pass, which finds the
    // first truncate past it: the only one that can act on what it left. The table is read
    // whole only where the commit truncates: `_nurt_latest` then holds a row to join from.
    let (mark, first, q, pos) = (&aliases.gone, &aliases.next, &aliases.q, &aliases.pos);
    format!(
        ", _nurt_truncates AS (SELECT {} FROM _nurt_admitted WHERE {op} = 3), \
         _nurt_latest AS ({}), \
         _nurt_keys AS (SELECT {keys} FROM _nurt_admitted WHERE {op} <> 3 UNION SELECT {} FROM \
         _nurt_latest _nurt_c CROSS JOIN {target} _nurt_p WHERE _nurt_p.{is_current} AND \
         _nurt_p.{seq} < _nurt_c.{q}), {}, \
         _nurt_marks AS (SELECT {keys}, {seq} AS {q}, 1 AS {mark} FROM _nurt_anchors UNION ALL \
         SELECT {keys}, {seq}, 1 FROM _nurt_admitted WHERE {op} IN (0, 1) UNION ALL SELECT \
         {nulls}, {seq}, 0 FROM _nurt_truncates), \
         {after}, \
         _nurt_events AS (SELECT {names}, 0 AS {kind} FROM _nurt_anchors UNION ALL SELECT \
         {names}, CASE WHEN {op} = 2 THEN 2 ELSE 1 END FROM _nurt_admitted WHERE {op} <> 3 \
         UNION ALL SELECT {}, 3 FROM (SELECT DISTINCT {keys}, {first} FROM _nurt_after WHERE \
         {mark} = 1 AND {first} IS NOT NULL) _nurt_k JOIN _nurt_truncates _nurt_t ON \
         _nurt_t.{seq} = _nurt_k.{first})",
        truncated.join(", "),
        ended(&[], seq, "_nurt_truncates", End::Greatest, [q, pos]),
        kept_keys.join(", "),
        anchors(versioned),
        versioned.projected(|column| {
            if truncated.contains(&column) {
                format!("_nurt_t.{column}")
            } else if versioned.keys.iter().any(|key| key == column) {
                format!("_nurt_k.{column}")
            } else {
                versioned.nulls.of(column).to_owned()
            }
        }),
        nulls = versioned.nulls.listed(&versioned.keys),
        after = first_past(
            "_nurt_after",
            "_nurt_marks",
            &keys,
            [q, mark, &aliases.passed, first],
        ),
    )
}

/// Writes the rows the commit computes into `sql`: each version an upsert or a soft delete
/// opens, each current version the table held as the commit closes it, and where deletes are
/// hard, each key's last delete no upsert follows and the commit's last truncate.
fn outcomes<D: SqlDialect>(
    planner: &SqlPlanner<D>,
    sql: &mut Sql<'_, D>,
    versioned: &Versioned<'_>,
) {
    let Versioned {
        seq,
        valid_from,
        aliases,
        ..
    } = versioned;
    let (kind, next, pos, q) = (&aliases.kind, &aliases.next, &aliases.pos, &aliases.q);
    let code = format!("CASE WHEN _nurt_a.{kind} = 0 THEN {CLOSED} ELSE {OPENED} END");
    let staged = planner.computed_by(sql, versioned.of, Some(&code));
    sql.push(&format!(
        " SELECT {staged}, {} FROM _nurt_acting _nurt_a WHERE _nurt_a.{kind} = 1 OR \
         (_nurt_a.{kind} = 0 AND _nurt_a.{next} IS NOT NULL)",
        versioned.version(|column| format!("_nurt_a.{column}"))
    ));
    if let Some(at) = &versioned.at {
        let staged = planner.computed_by(sql, versioned.of, Some(&OPENED.to_string()));
        let deleting = [seq, valid_from, at];
        sql.push(&format!(
            " UNION ALL SELECT {staged}, {} FROM _nurt_acting _nurt_a JOIN _nurt_acting \
             _nurt_o ON {} AND _nurt_o.{pos} = _nurt_a.{} WHERE _nurt_a.{kind} IN (2, 3)",
            versioned.version(|column| {
                let taken = deleting.iter().any(|name| *name == column);
                format!("{}.{column}", if taken { "_nurt_a" } else { "_nurt_o" })
            }),
            versioned.on("_nurt_o", "_nurt_a"),
            aliases.from,
        ));
    }
    let Some(op) = versioned.op.as_ref().filter(|_| versioned.hard) else {
        return;
    };
    // Each key's last delete no upsert follows, at or past the commit's last truncate.
    let buried = ended(
        &versioned.keys,
        seq,
        &format!(
            "_nurt_admitted _nurt_x WHERE _nurt_x.{op} = 2 AND NOT EXISTS (SELECT 1 FROM \
             _nurt_admitted _nurt_u WHERE {} AND _nurt_u.{op} IN (0, 1) AND _nurt_u.{seq} > \
             _nurt_x.{seq}) AND NOT EXISTS (SELECT 1 FROM _nurt_latest _nurt_c WHERE \
             _nurt_x.{seq} < _nurt_c.{q})",
            versioned.on("_nurt_u", "_nurt_x"),
        ),
        End::Greatest,
        [q, pos],
    );
    let staged = planner.computed_by(sql, versioned.of, Some(&BURIED.to_string()));
    sql.push(&format!(
        " UNION ALL SELECT {staged}, {} FROM ({buried}) _nurt_d",
        versioned.removal(Some("_nurt_d")),
    ));
    let staged = planner.computed_by(sql, versioned.of, Some(&BOUND.to_string()));
    sql.push(&format!(
        " UNION ALL SELECT {staged}, {} FROM _nurt_latest _nurt_d",
        versioned.removal(None),
    ));
}

/// The common table expression of each key's current version the table holds, `_nurt_anchors`,
/// found by its key: the cross join reads the keys first, where SQLite would otherwise read the
/// table whole.
fn anchors(versioned: &Versioned<'_>) -> String {
    format!(
        "_nurt_anchors AS (SELECT {} FROM _nurt_keys _nurt_k CROSS JOIN {} _nurt_p WHERE {} AND \
         _nurt_p.{})",
        versioned.projected(|column| format!("_nurt_p.{column}")),
        versioned.target,
        versioned.on("_nurt_p", "_nurt_k"),
        versioned.is_current,
    )
}

/// The common table expressions deciding each event: `_nurt_ordered` numbers a key's events,
/// its current version first; `_nurt_prior` finds the last version or upsert and the last delete
/// before each; `_nurt_decided` says whether it acts; `_nurt_floors` holds the latest instant of
/// each key's versions, and `_nurt_begun` and `_nurt_floored` when each acting event begins;
/// `_nurt_acting`, of those that act, when the next begins and which version or upsert a soft
/// delete keeps.
fn chain(versioned: &Versioned<'_>) -> String {
    let Versioned {
        seq,
        valid_from,
        valid_to,
        row_hash,
        aliases,
        target,
        ..
    } = versioned;
    let keys = versioned.keys.join(", ");
    let kept_keys: Vec<String> = versioned
        .keys
        .iter()
        .map(|key| format!("_nurt_k.{key}"))
        .collect();
    let kept_keys = kept_keys.join(", ");
    let (kind, pos, last, gone) = (&aliases.kind, &aliases.pos, &aliases.last, &aliases.gone);
    let (run, floor, began) = (&aliases.run, &aliases.floor, &aliases.began);
    let before = format!(
        "PARTITION BY {keys} ORDER BY {pos} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING"
    );
    // A soft delete's version is deleted, and so may be the current version the table holds.
    let deleted = versioned
        .at
        .as_ref()
        .map_or(String::new(), |at| format!(" OR _nurt_l.{at} IS NOT NULL"));
    format!(
        ", _nurt_ordered AS (SELECT _nurt_e.*, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY \
         CASE WHEN {kind} = 0 THEN 0 ELSE 1 END, {seq}, CASE WHEN {kind} = 3 THEN 0 ELSE 1 \
         END, {kind}) AS {pos} FROM _nurt_events \
         _nurt_e), \
         _nurt_prior AS (SELECT _nurt_o.*, MAX(CASE WHEN {kind} IN (0, 1) THEN {pos} END) OVER \
         ({before}) AS {last}, MAX(CASE WHEN {kind} IN (2, 3) THEN {pos} END) OVER ({before}) AS \
         {gone} FROM _nurt_ordered _nurt_o), \
         _nurt_decided AS (SELECT _nurt_w.*, CASE WHEN _nurt_w.{kind} = 0 THEN 1 WHEN \
         _nurt_l.{pos} IS NULL OR COALESCE(_nurt_w.{gone}, 0) > _nurt_w.{last}{deleted} THEN \
         CASE WHEN _nurt_w.{kind} = 1 THEN 1 ELSE 0 END WHEN _nurt_w.{kind} = 1 AND \
         _nurt_w.{row_hash} = _nurt_l.{row_hash} THEN 0 ELSE 1 END AS {acts} FROM _nurt_prior \
         _nurt_w LEFT JOIN _nurt_prior _nurt_l ON {on_lw} AND _nurt_l.{pos} = _nurt_w.{last}), \
         _nurt_floors AS (SELECT {kept_keys}, MAX(COALESCE(_nurt_p.{valid_to}, \
         _nurt_p.{valid_from})) AS {floor} FROM _nurt_keys _nurt_k CROSS JOIN {target} _nurt_p \
         WHERE {on_pk} GROUP BY {kept_keys}), \
         _nurt_begun AS (SELECT _nurt_d.*, MAX({valid_from}) OVER (PARTITION BY {keys} ORDER BY \
         {pos} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS {run} FROM _nurt_decided \
         _nurt_d WHERE {acts} = 1), \
         _nurt_floored AS (SELECT _nurt_b.*, CASE WHEN _nurt_f.{floor} > _nurt_b.{run} THEN \
         _nurt_f.{floor} ELSE _nurt_b.{run} END AS {began} FROM _nurt_begun _nurt_b LEFT JOIN \
         _nurt_floors _nurt_f ON {on_fb}), \
         _nurt_acting AS (SELECT _nurt_g.*, LEAD({began}) OVER (PARTITION BY {keys} ORDER BY \
         {pos}) AS {next}, MAX(CASE WHEN {kind} IN (0, 1) THEN {pos} END) OVER ({before}) AS \
         {from} FROM _nurt_floored _nurt_g)",
        acts = aliases.acts,
        next = aliases.next,
        from = aliases.from,
        on_lw = versioned.on("_nurt_l", "_nurt_w"),
        on_pk = versioned.on("_nurt_p", "_nurt_k"),
        on_fb = versioned.on("_nurt_f", "_nurt_b"),
    )
}

impl Versioned<'_> {
    /// Each of the table's columns as `value` gives it.
    fn projected(&self, value: impl Fn(&str) -> String) -> String {
        let values: Vec<String> = self.columns.iter().map(|column| value(column)).collect();
        values.join(", ")
    }

    /// The columns of a version the commit computes: each as `value` gives it but its validity,
    /// which begins when the acting event that opened it, `_nurt_a`, began and ends where the next
    /// acting event of its key begins.
    fn version(&self, value: impl Fn(&str) -> String) -> String {
        let (next, began) = (&self.aliases.next, &self.aliases.began);
        self.projected(|column| {
            if *column == self.valid_from {
                format!("_nurt_a.{began}")
            } else if *column == self.valid_to {
                format!("_nurt_a.{next}")
            } else if *column == self.is_current {
                format!("(_nurt_a.{next} IS NULL)")
            } else {
                value(column)
            }
        })
    }

    /// The columns of a removal: the key of `removed` with its computed sequence, or for the
    /// bound, no key and the sequence `_nurt_d` computed; every other column null.
    fn removal(&self, removed: Option<&str>) -> String {
        self.projected(|column| match removed {
            _ if *column == self.seq => format!("_nurt_d.{}", self.aliases.q),
            Some(alias) if self.keys.iter().any(|key| key == column) => {
                format!("{alias}.{column}")
            }
            _ => self.nulls.of(column).to_owned(),
        })
    }
}
