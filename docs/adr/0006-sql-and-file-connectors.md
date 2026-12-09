# ADR 0006: SQL and file reference connectors

Status: accepted, 2026-09-24.

## Context

`sqlgen` is the planner every SQL destination shares, and the transactional `sqlite` reference
destination is built on it; the `files` reference source and destination publish with
manifests. These destinations keep data outside the process, so publishing, fencing and the
landed key must hold across a database's transactions and a file system's operations.

## Decision

- **`sqlgen` plans; destinations run.** A dialect gives quoting, placeholders, column types, when
  a declared type holds a logical type, an optional in-place widen, its catalog query and the
  identity a table it creates takes (ADR 0028);
  `SqlPlanner` turns them into parameterized statements for the catalog (each pipeline's fence
  row of its epoch and landed key, state, registered tables and generations, staged segments),
  schema changes, staging, publishing and generation swaps. The destination runs them in its own
  transactions. The SQLite dialect ships with `sqlgen`, so its tests run every statement against
  SQLite through a development dependency on `rusqlite`; Postgres brings its own dialect in
  `nurt-connectors`.
- **Staged rows carry who staged them.** Every table has a staging table beside it whose rows
  record the pipeline, epoch, segment and generation. A commit publishes only its own epoch's
  rows, so a fenced table writer's late rows are never published, and `discard_staged` removes only
  what older sessions staged, so a discard that waits behind a newer session and lands late
  never removes its staging (the memory destination keys its staging by epoch for the same
  reason). While a table writer of the table appends, its staging is indexed by epoch and segment,
  and the catalog of staged segments by pipeline, epoch and segment, so an append commit finds its
  own rows, and every commit its tables, rows and bytes, without scanning what is staged for later
  commits or by older sessions. A staging has one owner, so the pipeline tells none of its rows
  apart; led by the epoch rather than the pipeline's text, the index costs less to stage into, a
  million rows' flush taking 1.07 s against 1.20 s on SQLite (nurt-sh/nurt#9). A keyed table
  writer drops the index (ADR 0028): a keyed commit scans its staging and finds each key's rows by
  its key index, a lookup an index by when a row was staged would take.
- **A commit clears its staging once every table is published.** It removes what it published
  and what its abandoned segments staged (`SqlPlanner::clear`). It empties the staging where the
  catalog records no segment of the table but its own and those it abandons, whatever their
  pipeline, epoch or generation, and the dialect empties a table within a transaction
  (`SqlDialect::empty_table`, ADR 0028); otherwise it deletes those rows by who staged them, a
  generation at a time. Whether the catalog records such a segment is a read of the catalog
  alone (`SqlPlanner::alone`, `Clear::others`), which needs no owner check of the table.
  Emptying rests on a duty every destination keeps: each staged row is recorded in the
  transaction that stages it. With no other record, the staging holds only the
  commit's rows and rows nothing publishes, a fenced session's late rows or an older epoch's.
  - A destination whose database lets a flush stage while the commit reads takes a lock that
    fails rather than waits (`SqlDialect::lock_alone`), in a savepoint opened before it where a
    failed statement ends the transaction. A refused lock, a deciding read that does not allow
    emptying, or a refused emptying rolls back to that savepoint, then deletes. The deciding
    read sees every transaction committed before the lock was granted, as a statement of its
    own does at `READ COMMITTED`; a destination whose commit reads one snapshot for the whole
    transaction does not empty. SQLite's immediate transaction holds the database, so it needs
    no lock.
  - The checks count the rows a writer staged, which its records name, never the rows a
    commit's publish computes into its staging, a change stream's ops 4 to 7, which it deletes
    apart; a history's publish removes what it computes before the clear. Each deletion is
    checked against the records of its generation. Where a staging holds a keyed table's rows,
    the deciding read also counts it under the lock, as a whole and in the commit's segments,
    in one scan: fewer of the commit's rows than recorded refuse the commit as `Internal`, more,
    or any row outside them, delete instead. An appending table's staging is not counted, since
    its append's count covers the rows the commit read; the deciding read reads the records of
    the commit's and abandoned segments again under the lock, from the catalog alone, and
    deletes where they name other rows than the commit read, as where a flush of one of those
    segments landed after the commit read them, which the deletion's check then refuses. In a
    keyed staging, a row staged without its record is caught by that count on the snapshot that
    empties; in an appending one it is emptied, and nothing is lost, since no record names it
    for a commit to publish. A stale snapshot, or a destination that empties despite another
    record, removes a later commit's rows, whose records survive, so that commit's own checks
    refuse it before it lands, as they refuse a commit whose row's record came after the row
    was emptied.
  - A deletion runs in the commit's transaction, or only once the commit is known to have
    landed: a commit sent again publishes from staging.
  - A commit whose segments staged one table and generation under two merge keys is refused as
    `Internal`, since one predicate reads both; a table's merge key is fixed within a load.
- **An append's publish states its count.** It states the rows its statement inserts, the rows
  its segments staged, and a destination refuses a commit whose database inserted another count
  before it lands, as `Internal`: a staged row deleted outside the destination fails the commit
  rather than landing without it. No retry of the commit in place finds the row; a new attempt
  discards the epoch's staging and stages it again. A destination that does not check the
  count, as where a user's insert trigger or rule on the target changes it, deletes the table's
  staging rather than emptying it.
- **A destination that copies rows in asks the planner where.** A destination that stages with
  the database's bulk statement, as PostgreSQL's `COPY`, asks the planner for the staging table,
  its columns in order and who staged them, and gets the refusals of a one-row stage: another
  table's witness and a column named as a staging column.
- **A publish keeps every column its rows were written with, or publishes nothing.** A column
  the rows a commit publishes were written with that the table lacks, as one dropped outside the
  pipeline, fails the commit with a `Data` error coded `column_missing` that names it, rather
  than publishing the rows without it, as Confluent's JDBC sink fails a task with the missing
  columns; a generation is checked as a table is. The destination says what the rows were
  written with: the SQLite session notes the columns its table writers stage each segment's rows with,
  since a commit publishes only its own session's rows and the catalog records no columns of
  them, and forgets a segment once a commit publishes or abandons it. A publish of staged rows
  told none of the columns they were written with fails as `Internal`, since it could check
  nothing. A column the staging holds
  that the rows were not written with, as a change stream's flags after the table is appended
  to, or a column an abandoned generation added, holds none of their values and stops nothing;
  a change stream's op and unchanged flags direct its merge, and no table holds them. A column
  the table holds that its staging lacks, as one added outside the pipeline, keeps its default
  in the rows an append publishes, as a JDBC sink inserts a record's fields alone; a merge
  deletes the rows it replaces and would empty it, so its commit fails with a `Data` error
  coded `column_unstaged` that names it. The destination reads the staging's columns, as it
  reads the table's, at each commit.
- **Merges delete and insert.** A commit ranks its staged rows per key by sequence, deletes the
  published rows of those keys and inserts the first of each. The table writer's `TableRef` decides:
  each staged segment records its merge key, so a table that switches between append and merge
  follows its table writer. A merge needs no unique key, which a table that appended repeated keys
  could not take: the key indexes a table writer creates are not unique (ADR 0028). SQLite and
  Postgres share the form; `sqlgen` plans no `MERGE`, which no dialect needs.
- **Generations are tables.** Rows of a replace generation fill their own table, created with the
  table's columns if the generation was never declared; the finishing commit drops the table and
  renames the generation over it, and drops older generations. A generation with no table leaves
  the table empty. A swap that renames a generation in keeps the table's name and nothing else
  of it: a grant, an index, a trigger or a row policy made on the table by hand is dropped with
  it. Where the database refuses to drop a table another object depends on, as PostgreSQL
  refuses for a view or a foreign key, the swap fails, and so does every commit that ends a
  cycle of the stream until that object goes. Keeping them would take copying the generation's
  rows into the table, or a dialect's statements for each kind of object; the rename takes
  neither.
- **Ids keep every bit.** SQL integers are signed, so ids are stored with the same bits and read
  back unsigned; the engine's generation ids use the full range, and `D-REPLACE` uses one
  beyond the signed range, so a destination that narrows ids fails certification.
- **SQLite stores storage classes.** Columns are declared `BOOLEAN`, `INTEGER`, `REAL`, `TEXT` or
  `BLOB`, so widening within the integer or float family changes nothing, and the engine lowers
  every other type to text. A flush refuses a column of values its table's column is not declared
  for, before any row is bound, since SQLite's affinity would store text as a number or keep it as
  text in a number's column; a read gives a value of another class than its column's as an internal
  error, never as a null. Identifiers fold to lower case, since SQLite compares them without case.
  `IdentifierRules` has `reserved_table_prefixes`, and the engine prefixes a table identifier with
  `_` until it starts with none of them: SQLite reserves `_nurt_`, which every `sqlgen` table starts
  with, and `sqlite_`, which SQLite keeps for itself, and reserves the staging columns' names as
  words. Calls run on the blocking pool, each in an immediate transaction.
- **Manifests are created exclusively.** The files destination publishes a commit by creating
  the pipeline's next manifest version with a hard link, which fails if another session created
  it first: the conditional put on a local filesystem. Opening creates a version with the next
  epoch. Each pipeline's directory is `_nurt/pipelines/<id>-<hash>`, so ids that differ only in
  case never share one, and a manifest names its files by their paths beneath it. Directories
  are created 0700 and files 0600, the destination's user's alone (ADR 0047). A segment's files
  are staged at `staging/<epoch>/<segment>/<table>/<generation>/<part>.<ext>` beneath the
  pipeline's directory. A commit's own files, a merge table's rewrite, its tombstones and a
  compaction, are staged there too, with `merged`, `tombstones` or `compacted` and a name unique
  to the commit's try (`<epoch>-<seq>-<random>`, its key) in place of the segment. Files are
  published where they are. A commit, once its manifest is durable, removes the files that
  manifest no longer lists, and opening removes what older epochs staged or wrote that the latest
  manifest does not list. A merge table's commit rewrites the whole table: JSON lines as one
  file, Arrow as a file for each set of columns its rows hold, the smallest sets joined where
  there are more than 16. The manifest keeps the receipt of the last commit that landed, its key
  answering that commit sent again, and the 8 versions before the latest stay on disk.
- **Formats decide types.** Arrow IPC files keep every type; JSON lines keep scalars, structs and
  lists, and the engine stores the rest as text. A table's columns live in a catalog under the
  root, which schema changes update with the rules the memory destination follows; each change
  creates the table's next catalog version exclusively and works itself out again when another
  change lands first, so none is lost, and the 8 versions before the latest stay on disk.
- **The files source discovers streams from names.** `<stream>.jsonl` (or `.ndjson`) or
  `<stream>.arrow` is a stream of one partition and a directory is a stream of its files; a
  partition is read only if it is listed, never by joining its id to a path. An entry that
  would be a stream, a file of a format or a directory holding one, is refused where no stream
  takes its name (`stream_name_invalid`), and a file that would be a partition where no
  partition takes its name (`partition_id_invalid`), rather than left unread; a hidden entry, a
  link, a file of no format and a directory holding none are no streams, and are skipped. A JSON lines file's
  records are pushed as JSON, as they are written, `batch_rows` records a push, for the engine to
  type; an Arrow file's batches are pushed as written. Its streams are read in full: every push
  but a file's last is followed by a checkpoint, and the last is not, so the partition ends done
  without a cursor and the next run reads the file from its start.
- **The engine's integration suite runs against every destination** where the destination
  matters: exactly-once loads, resumes, append and replace, stopped replaces, merges, lost
  responses, fencing, schema changes and nested values run against memory, SQLite and both file
  formats; tests of the engine's internals keep the memory destination.
- **The simulation draws destinations without JSON**, which store JSON and nested values as text;
  the oracle parses them back through the committed schema's types.

## Consequences

SQL destinations inherit publishing, fencing and the landed key from `sqlgen` and test them
against SQLite. The files destination runs on local filesystems; object storage replaces the hard
link with its conditional put. Readers of the files destination follow the latest manifest; a
consumer-facing layout is the connector's business and can be built from the manifest.
