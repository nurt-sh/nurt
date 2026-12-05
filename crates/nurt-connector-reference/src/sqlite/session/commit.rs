//! What a commit's transaction does: reading the fence row, then publishing, clearing staging,
//! swapping generations in, and dropping tables, each table checked against its owner record
//! first.

use std::collections::BTreeMap;

use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{self, Clear, Owned, Publish, SqlPlanner, Sqlite, Staged};
use nurt_connector::{Epoch, Fence, GenerationId, PipelineId, SegmentSet};
use nurt_wire::limits::count;
use rusqlite::Transaction;
use rusqlite::types::Value;

use super::super::database::{columns, integer, query, run, run_all, text};
use super::Columns;
use super::owners::{owned, standing};

/// `pipeline`'s fence row: its epoch and the receipt of its last commit that landed, read
/// under the transaction's write lock.
pub(super) fn fence(
    transaction: &Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    pipeline: &PipelineId,
) -> Result<Fence> {
    let rows = query(transaction, &planner.fence(pipeline))?;
    let Some(row) = rows.first() else {
        return Err(ConnectorError::internal(format!(
            "pipeline {pipeline} has no fence row"
        )));
    };
    let [epoch, landed @ ..] = &row[..] else {
        return Err(ConnectorError::internal("a fence row has no epoch"));
    };
    let epoch = Epoch(sqlgen::unsigned(integer(epoch)?));
    let landed = match landed {
        [
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ] => None,
        [key, seq, at, rows, bytes] => Some(sqlgen::receipt(
            integer(key)?,
            integer(seq)?,
            integer(at)?,
            integer(rows)?,
            integer(bytes)?,
        )),
        _ => {
            return Err(ConnectorError::internal("a fence row has missing fields"));
        }
    };
    Ok(Fence { epoch, landed })
}

/// Publishes what this session staged in `meta`'s segments into each table its pipeline owns,
/// the child tables that follow a staged root included, its rows of each table with the columns
/// `noted` holds for it, then clears what it published and abandoned from staging; returns the
/// rows and bytes published.
pub(super) fn publish(
    transaction: &Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    noted: &Columns,
) -> Result<(u64, u64)> {
    let staged = staged_in(transaction, planner, (pipeline, epoch), &meta.segments)?;
    let abandoned = staged_in(transaction, planner, (pipeline, epoch), &meta.abandoned)?;
    let (mut rows, mut bytes) = (0, 0);
    for (table, size) in &staged {
        rows += table.rows;
        bytes += size;
    }
    let mut cleared: BTreeMap<String, Vec<Staged>> = BTreeMap::new();
    for (table, _) in staged.iter().chain(&abandoned) {
        let of_table = cleared.entry(table.name.clone()).or_default();
        of_table.push(table.clone());
    }
    let staged = staged.into_iter().map(|(table, _)| table).collect();
    let mut owners = publish_tables(transaction, planner, (pipeline, epoch), meta, noted, staged)?;
    for (name, staged) in &cleared {
        let table = match owners.remove(name) {
            Some(table) => table,
            None => owned(transaction, planner, pipeline, name)?,
        };
        let sets = [&meta.segments, &meta.abandoned];
        clear(transaction, &planner.clear(&table, staged, epoch, sets)?)?;
    }
    for segments in [&meta.segments, &meta.abandoned] {
        if !segments.is_empty() {
            run(transaction, &planner.forget(pipeline, epoch, segments)?)?;
        }
    }
    Ok((rows, bytes))
}

/// Publishes `staged`, what the commit staged, into each table, the child tables that follow a
/// staged root included; returns the owner check of each table it published.
fn publish_tables<'t>(
    transaction: &'t Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    noted: &Columns,
    staged: Vec<Staged>,
) -> Result<BTreeMap<String, Owned<'t>>> {
    let mut owners = BTreeMap::new();
    let written: Vec<String> = staged.iter().map(|staged| staged.name.clone()).collect();
    for staged in planner.publishing(staged, &meta.child_tables)? {
        let target = match staged.generation {
            Some(generation) => planner.generation_table(&staged.name, generation),
            None => staged.name.clone(),
        };
        let standing = standing(transaction, planner, &staged.name)?;
        let stage = planner.staging_table(&staged.name);
        let staged_columns = columns(transaction, planner.dialect(), &stage)?;
        let columns = columns(transaction, planner.dialect(), &target)?;
        // A child table the commit names that no row has reached is not created yet: it holds
        // no children to replace.
        let unreached = columns.is_empty() && standing.unowned();
        if unreached && !written.contains(&staged.name) {
            continue;
        }
        let table = standing.owned(pipeline)?;
        let staging = (staged.name.clone(), staged.generation);
        let names = noted.get(&staging).into_iter().flatten();
        let names: Vec<&str> = names.map(String::as_str).collect();
        let tables = [columns.as_slice(), staged_columns.as_slice()];
        let plan = planner.publish(&table, &staged, tables, &names, epoch, &meta.segments)?;
        published(transaction, &staged.name, &plan)?;
        owners.insert(staged.name, table);
    }
    Ok(owners)
}

/// What this session staged in `segments`, a table and generation a row, with its bytes; none
/// where `segments` is empty.
fn staged_in(
    transaction: &Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    (pipeline, epoch): (&PipelineId, Epoch),
    segments: &SegmentSet,
) -> Result<Vec<(Staged, u64)>> {
    if segments.is_empty() {
        return Ok(Vec::new());
    }
    let rows = query(transaction, &planner.staged(pipeline, epoch, segments)?)?;
    rows.iter().map(|row| staged_segment(row)).collect()
}

/// Runs `clear` on one staging: empties it where `deciding` allows, and otherwise deletes the
/// commit's and its abandoned segments' rows, each deletion checked against its records.
///
/// The immediate transaction holds the database, so no session stages while it reads: SQLite's
/// dialect takes no lock, and `deciding`, read alone, decides.
fn clear(transaction: &Transaction<'_>, clear: &Clear) -> Result<()> {
    if let Some(empty) = &clear.empty
        && clear.empties(answer(transaction, &clear.deciding)?)?
    {
        run(transaction, empty)?;
        return Ok(());
    }
    for removal in &clear.delete {
        let removed = count(run(transaction, &removal.statement)?);
        clear.removed(removal, removed)?;
    }
    Ok(())
}

/// The integer `deciding` answers, its only value.
fn answer(transaction: &Transaction<'_>, deciding: &sqlgen::Statement) -> Result<i64> {
    match &query(transaction, deciding)?[..] {
        [row] => match &row[..] {
            [answer] => integer(answer),
            _ => Err(ConnectorError::internal(
                "the query deciding a staging's clear answered no single value",
            )),
        },
        _ => Err(ConnectorError::internal(
            "the query deciding a staging's clear answered no single row",
        )),
    }
}

/// Runs `plan`, which publishes the table `name`; an append that inserts another count than
/// its segments staged is refused as `Internal`, the commit landing nothing: no retry of the
/// commit in place finds the row its staging lost, and a new attempt stages it again.
///
/// It reads no trigger: an insert trigger a user puts on a target, which drops or adds rows, fails
/// every commit of the table that appends.
fn published(transaction: &Transaction<'_>, name: &str, plan: &Publish) -> Result<()> {
    let Some((first, rest)) = plan.statements.split_first() else {
        return Ok(());
    };
    let inserted = count(run(transaction, first)?);
    if let Some(staged) = plan.appends
        && inserted != staged
    {
        return Err(ConnectorError::internal(format!(
            "table {name}: the commit inserted {inserted} rows where its segments staged \
             {staged}, as where a staged row was changed outside the destination"
        )));
    }
    run_all(transaction, rest)
}

/// A row of [`SqlPlanner::staged`]: what a table staged, with its rows and bytes.
fn staged_segment(row: &[Value]) -> Result<(Staged, u64)> {
    let [name, generation, key, seq, count, size] = row else {
        return Err(ConnectorError::internal(
            "a staged segment has missing fields",
        ));
    };
    let generation = match generation {
        Value::Null => None,
        other => Some(GenerationId(sqlgen::unsigned(integer(other)?))),
    };
    let merge = match (key, seq) {
        (Value::Text(key), Value::Text(seq)) => Some(sqlgen::merge_key(key, seq)?),
        _ => None,
    };
    let staged = Staged {
        name: text(name)?,
        generation,
        merge,
        rows: sqlgen::unsigned(integer(count)?),
    };
    Ok((staged, sqlgen::unsigned(integer(size)?)))
}

/// Swaps in each generation `meta` finishes as the table its pipeline registered for the path.
///
/// A path the pipeline registered no table for names a table it never created, which has no
/// generation to swap in.
pub(super) fn finish(
    transaction: &Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) -> Result<()> {
    for (path, generation) in &meta.finish_generations {
        let found = query(transaction, &planner.table_name(pipeline, path))?;
        let Some(name) = found.first().and_then(|row| row.first()) else {
            continue;
        };
        let table = owned(transaction, planner, pipeline, &text(name)?)?;
        swap(transaction, planner, &table, *generation)?;
    }
    Ok(())
}

/// Drops each table `meta` drops; one that no pipeline owns and that does not exist was dropped
/// by an earlier try of the commit.
pub(super) fn drop_tables(
    transaction: &Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) -> Result<()> {
    for dropped in &meta.drop_tables {
        let Some(table) = standing(transaction, planner, dropped)?.dropped(pipeline)? else {
            continue;
        };
        let generations = generation_tables(transaction, planner, table.name())?
            .into_iter()
            .map(|(generation, _)| generation)
            .collect::<Vec<_>>();
        run_all(transaction, &planner.drop_table(&table, &generations)?)?;
    }
    Ok(())
}

/// The generation tables of the table `name`, with their generations.
fn generation_tables(
    transaction: &Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    name: &str,
) -> Result<Vec<(String, GenerationId)>> {
    query(transaction, &planner.generations(name))?
        .iter()
        .map(|row| match &row[..] {
            [table, found] => Ok((
                text(table)?,
                GenerationId(sqlgen::unsigned(integer(found)?)),
            )),
            _ => Err(ConnectorError::internal("a generation has missing fields")),
        })
        .collect()
}

/// Swaps `generation` in as `table`.
fn swap(
    transaction: &Transaction<'_>,
    planner: &SqlPlanner<Sqlite>,
    table: &Owned<'_>,
    generation: GenerationId,
) -> Result<()> {
    let generations = generation_tables(transaction, planner, table.name())?;
    let exists = !columns(transaction, planner.dialect(), table.name())?.is_empty();
    run_all(
        transaction,
        &planner.swap(table, exists, generation, &generations)?,
    )?;
    // The rows a change stream removed from the table swapped out never come back to its successor.
    let tombstones = planner.tombstone_table(table.name());
    if !columns(transaction, planner.dialect(), &tombstones)?.is_empty() {
        run(transaction, &planner.forget_tombstones(table)?)?;
    }
    Ok(())
}
