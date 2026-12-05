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
    rows: PostgreSQL planned the joins of the commit's computed rows as nested loops reading one
    side whole for each row of the other, so that a commit of 2,000 changes to a change stream
    whose rows flag columns did not finish in two minutes, nor one of 20,000 with its staged
    rows analyzed. Counted in SQLite with its automatic indexes off, as PostgreSQL builds none on
    a common table expression, four times the changes take about four times the steps.
  - The statement computing each key's row reads the table only by its key. A database plans a
    statement by the rows it expects each read to give, and expects a read of the table before
    the commit's last truncate to give a share of the table, whether the commit truncates or not:
    PostgreSQL, costing a statement holding one so, compiles each of its expressions before
    running it, which for the statement computing each key's row takes longer than the rest of a
    commit of a thousand changes into a table of a million rows. Those rows are the second
    statement's, which holds a quarter of the expressions, and reads none of the table's rows
    where the commit truncates nothing. SQLite's plan of the first statement reads the table only
    by key, and a commit of twenty changes takes as many steps into a table of ten thousand rows
    as into one of a thousand, deletes removing or marking.
  - Where rows flag columns, each key's row is carried through those passes with the number and
    the value of each column it flags beside it: about twice the table's columns in one row,
    where PostgreSQL takes at most 1,664 in a select list, so such a stream merges into a table
    of at most about 800 columns there.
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
