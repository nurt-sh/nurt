# ADR 0027: SQL change merges and tombstones

Status: accepted, 2026-09-29.

## Context

Change streams merge into the memory and files destinations through the Arrow merge, and into
SQL destinations through what `sqlgen` plans. A destination that does not know
`MergeKey::changes` would upsert change rows as data, and its delete modes cannot tell the engine
otherwise: "no delete mode" does not mean "cannot merge changes".

The Arrow merge applies a change only past the sequence of the row its key holds. After a hard
delete or a hard truncate no row holds the key, so without a record of the removal a change
sequenced before it, sent again by a source delivering at least once, would bring the row back.
Soft deletes keep their rows, whose sequences guard them.

Certification must check deletes, partial updates and truncates, and the seq guard across
commits, beside merges by key.

## Decision

- **A destination declares that it merges change streams**, `Capabilities::merge_changes`, carried
  on the wire (`merge_changes`, field 11 of the capabilities message; absent reads false). The
  engine refuses a change stream's merge into a destination that does not, as
  `change_merge_unsupported`, whatever its delete modes: ignoring every delete and truncate still
  needs the seq guard and the change columns. A destination that merges changes needs no delete
  mode for a stream that removes nothing.
  - `partial_updates_unsupported` is a configuration error rather than an unsupported one: the
    plan asks for something the destination cannot do, which the operator fixes.
- **Tombstones.** A change stream's table remembers each key a hard delete removed, with the
  delete's sequence, and the latest hard truncate's sequence, the bound. A change sequenced at or
  before its key's tombstone, or before the bound, never applies. A later change of the key lifts
  its tombstone; raising the bound drops the tombstones before it.
  - Every destination keeps them: the Arrow merge (memory, files and the simulation's
    destination), the SQL destinations, and certification's vault. The memory and files
    destinations store them beside the table's rows, the files destination in its manifest, which
    its garbage collection keeps; a SQL destination in the table `_nurt_tombstones__{name}`, whose
    bound is a row naming no key.
  - Tombstones are kept for as long as the table is merged, one per key a hard delete removed:
    that is the cost of hard deletes, and a hard truncate prunes them. No rule prunes them by
    age or count, and a delete of a key the table never held leaves one too (ADR 0049), since a
    source sends a change before a delete again whenever it resumes past it. A table replaced
    whole, by a generation, forgets them.
  - Changes the snapshot holds are never sent again: a source resumes past its position, so
    tombstones start with the changes, not the snapshot.
- **SQL change merges** (`sqlgen`, and the SQLite destination through it).
  - A change table's staging has the op column and the unchanged flags, which the table writer stores
    as bytes, one per target column, set where it is flagged, which a commit reads at a position
    (ADR 0049). It resolves them when it stages, in the transaction that stages the rows; a flag
    naming a column the table lacks, or its key or sequence column, is a `Data` error. The
    staging columns and the tombstones table are created where rows are staged, so a commit
    changes no table's columns.
  - One statement reads the table by key, its tombstones and the commit's staged rows, and
    computes into staging each changed key's row, each key removed, and the bound; where deletes
    mark, a second computes the rows of the table the commit's truncates mark whose key the first
    left no row of; the statements after them only move those rows. Staged duplicates of one key
    and sequence land once. The SQL uses common table expressions, window functions and
    correlated subqueries: no `ON CONFLICT`, no row values, no `LIMIT`, no DDL, no literal of
    bytes, no aggregate of a sequence or of a row's data, and no placeholder or null a union
    selects without its type (ADR 0028), so it runs on any SQL database the planner targets.
  - The statement joins nothing it computes with anything else it computes: each key's rows are
    ranked and read by windows over them, a pass after another, the table is joined to each
    key's row by its key, and the last truncate is read apart from any row. A database plans a
    join by the rows it expects of each side, and nothing describes a common table expression's
    rows: PostgreSQL, taking them for few, plans such a join as a nested loop reading one side
    whole for each row of the other, which a commit of a few thousand changes does not live
    through. Counted in SQLite with its automatic indexes off, as PostgreSQL builds none on a
    common table expression, four times the changes, a truncate among them, take about four times
    the steps, flagged columns read either way below.
  - The statement computing each key's row reads the table only by its key. A database plans a
    statement by the rows it expects each read to give, and expects a read of the table before
    the commit's last truncate to give a share of the table, whether the commit truncates or not:
    PostgreSQL, costing a statement holding one so, compiles each of its expressions before
    running it, which for the statement computing each key's row takes longer than the rest of a
    commit of a thousand changes into a table of a million rows. Those rows are the second
    statement's, which holds a quarter of the expressions, and reads none of the table's rows
    where the commit truncates nothing. SQLite's plan of the first statement reads the table only
    by key, and a commit of twenty changes takes as many steps into a table of ten thousand rows
    as into one of a thousand, deletes removing or marking, flagged columns read either way.
  - Every merged change stream whose table has a column beside its key and its sequence reads
    flagged columns, since the engine gives every one unchanged flags. It reads them by number
    where the statement then fits the dialect's limit of columns (`SqlDialect::max_columns`):
    each key's rows numbered, a column's number taken beside the column in one pass, and its value
    read at that number, in one more pass where the dialect reads `NTH_VALUE`, in a sort a column
    with `FIRST_VALUE`. Past that, where the dialect's windows allow, it reads column by column:
    the table's rows of the commit's keys, found by key, are rows of their keys too, and each
    column is read in a window of its own, its upserts setting it first and the table's row next,
    a sort for each column, in passes of as many columns as the limit leaves room for, with a
    column to spare.
  - The limit counts a select list's columns, and those of a row a select sorts where it sorts
    one for each column: PostgreSQL forms the rows of a select's windows with the key of each of
    its sorts and the value of each window beside the row it reads, and refuses one of more than
    1,664 columns, as it refuses such a select list. PostgreSQL 19 forms exactly the row a pass
    of hard deletes is planned to; the spare column keeps a database forming one more from
    refusing a commit after its rows are staged. With N the table's columns, K its key's, and
    F = N − K − 1 the columns a row may flag, a merge takes a limit of at least:

    | | By number, `NTH_VALUE` | By number, `FIRST_VALUE` | Column by column | Nothing flagged |
    |---|---|---|---|---|
    | Deletes remove | 2N + 6 − K | 4N + 3 − 3K | N + 8 | N + 5 |
    | Deletes mark | max(N + 21, 2N + 13 − K) | max(N + 21, 4N + 10 − 3K) | N + 21 | N + 21 |

    With a one-column key, PostgreSQL's dialect declares 1,664 (`POSTGRESQL_MAX_COLUMNS`) and
    reads `NTH_VALUE`: it reads by number a table of up to 829 columns, 826 where deletes mark.
    SQLite, in its 2,000, reads by number one of up to 997, 994 where deletes mark.
  - A dialect says how many windows of their own a statement reads (`SqlDialect::max_windows`):
    64 by default, which SQLite declares too, for it refuses a select of about 85 as deeper than
    its 1,000 levels of an expression. Reading column by column reads one for each column, as
    reading by number with `FIRST_VALUE` does, and each sorts the rows apart: a database holds
    those sorts at once, so the statement's memory and time grow as its columns times its rows.
    On PostgreSQL 19, through the destination, ten thousand changes into a table of 829 columns
    read by number took 10.3 s and 0.29 GiB of the server's memory; into one of 830 read column
    by column, in two passes, 167 to 177 s and 1.25 GiB; into one of 1,594, in passes of 28,
    about five minutes and 5.5 GiB; and three changes into one of 992, in 989 passes of a
    column, were killed past 22 minutes in 11 GiB, not measured (the times under a load of 0.5 to
    5.4). So a merge reads column by column only where that takes at most the dialect's windows:
    in the default's 1,000 columns and 64 windows, by `FIRST_VALUE`, a table of up to 66 columns
    is read by number, and where deletes mark, one of 67 column by column.
  - A change stream fitting by number nowhere, and needing more windows column by column, is
    refused where its rows are staged. So PostgreSQL merges a change stream into a table of at
    most 829 columns, or 826 where deletes mark, and SQLite into one of at most 997 or 994;
    PostgreSQL stages wider tables, of up to about 1,594 columns, and before, merging one past
    about 833 columns failed at the commit, untyped, by the planner's reading, not run.
  - That is the one exception to every table that merged before still merging: SQLite stages a
    table of about 1,995 columns, and a change stream that wide, 1,979 where deletes mark, was
    planned to merge before. It stands because SQLite is the reference destination, not one a
    pipeline lands its widest tables in; because a change stream of a thousand columns is
    improbable; because such a table is refused before anything is staged, as wider than the
    widest the destination merges, not failed at a commit; and because reading it would take a
    join of the commit's computed rows, which only a dialect whose database indexes such a join
    could plan, against the decision above that the statement joins nothing it computes.
  - A PostgreSQL destination runs its change merges without JIT compilation. PostgreSQL 15 to
    18 compile a statement past a cost into machine code, and compiled the wide merge into
    hundreds of functions: at 829 columns and ten thousand rows, the backend passed 4.5 GiB of
    memory, against 263 MiB without it. The Postgres connector turns it off for its sessions.
  - Reading wider tables would take no window a column: the commit could compute groups of a
    table's columns by number into staging tables of their own, analyzed and indexed, and join
    those by the key, a join of tables whose rows a database has statistics of, which the
    decision above, of rows the statement computes, does not forbid. It is not built.
  - A change stream's table whose merge fits the dialect's limits no way is refused where its
    rows are staged (`SqlPlanner::merges`, which a table writer runs) and at its commit, not by
    the database at the commit: `limit_exceeded`, the limit of the columns of a change stream's
    table, at the widest table of its key and deletes the dialect merges, with the table's
    columns. A refusal naming the limit the statement would pass, of a select list's columns or
    of windows, would tell a user who added one column little; one naming the table's widest
    tells them what to drop. A history of changes or a child table plans no change merge, and is
    held to no limit of one. Tests run each reading on SQLite at the select list it says, which
    SQLite takes, and one column short, which it refuses; check each limit's figures above, each
    refusal one column past them naming that figure, and the default's 64 windows, refusing a
    merge that needs 65; read columns one by one in passes as wide as the limit leaves room for;
    commit a history wider than a change merge takes; and commit random
    changes read each way, by number with `NTH_VALUE` and with `FIRST_VALUE`, and column by
    column in passes of one column and of several, checking that they leave the same rows and
    tombstones.
  - A change table, its staging and its tombstones are indexed by the key, where rows are
    staged, and a commit finds every row its changes touch by the key: it reads the table whole
    only to apply a truncate. That holds where deletes are soft too, and a commit meets its
    truncates in one ordered pass, not once a row (ADR 0049). A commit of a thousand changes to a
    table of a million rows takes about 50 ms in SQLite, as it does at a hundred thousand rows;
    without the indexes, 28 s at a hundred thousand.
  - A staged row whose op is none of a change stream's is refused where it is staged: the codes
    past a truncate's are those the commit computes its rows under.
  - A change stream merges into its table, never a generation, and a generation swapped in clears
    the base's tombstones.
  - A differential property test commits the same random written batches to SQLite and to the
    Arrow merge, comparing rows and tombstones after each commit, with soft and hard deletes.
  - Two rows of one key and one sequence with different values, which no source sends, land as
    either in SQL; the reference takes the first written.
  - A soft delete of a key no row holds marks nothing, and leaves nothing a change sequenced before
    it would meet: soft deletes keep no tombstones.
- **Certification** has `D-DELETE`, `D-PARTIAL` and `D-TRUNCATE`, each sending changes again from
  before the removal they check and making each commit in a session of its own, as a restarted load
  does, and `D-MERGE` checks the seq guard across commits where the destination merges changes.
  `D-DELETE` also checks that a table replaced whole forgets its tombstones, where the destination
  replaces. Each is skipped where the destination declares it does not do what it checks.
  `D-PARTIAL` and `D-MERGE` merge into a table whose deletes would remove rows, which a destination
  merging changes takes whatever its delete modes: a stream ignoring its deletes and truncates
  writes one.
- **The simulation's change source sends a window of earlier changes again** whenever it resumes
  past them, for merged streams; the model expects the table unchanged. Without tombstones the
  simulation fails.
- **Portable planning** is ADR 0028's, and `S-ACK`, a source advancing its position only in
  `committed`, ADR 0030's.

## Consequences

- The SQLite destination loads change streams with every delete mode, partial updates and
  truncates.
- A connector that does not declare `merge_changes` reads as merging no change stream, so the
  engine refuses change merges into it.
- Destinations store tombstones: a hard delete costs a row that stays until a later change of the
  key or a hard truncate.
- A change sent again cannot bring back a removed row, in any destination.
