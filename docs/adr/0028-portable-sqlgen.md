# ADR 0028: Portable SQL planning

Status: accepted, 2026-09-29.

## Context

`sqlgen` plans a SQL destination's statements once for every database, through a dialect, so
what it plans must not lean on what only some databases have, nor on names that may collide:
- `INSERT … ON CONFLICT`, for catalog rows whose key a row may hold, which SQLite and PostgreSQL
  know and SQL Server, Oracle, Snowflake and MySQL do not;
- row values (`(a, b) IN (SELECT …)`), which SQL Server and older databases lack, for a merge's
  delete of its staged keys' published rows and a child table's children of each root's winning
  row;
- schema changes inside a commit's transaction, as a child table's root index created by the
  commit that publishes it, or the renames and drops that finish a replace generation, which not
  every database commits with its transaction;
- derived names that meet a user table's, as `{target}__nurt_root` would, or each other's once cut
  to the dialect's longest identifier, as two long table names cut under a 32-bit hash may;
- a literal of bytes, `X'01'`, which PostgreSQL reads as a string of bits;
- a placeholder or a null a union selects, which a database typing a union's columns from its
  branches, as PostgreSQL does, types as text where no branch states a type;
- the greatest or least of a value, which not every database has for every type: PostgreSQL has
  no `MAX` of bytes before 16, which sequences are, and none of a boolean, a `json` or a `uuid`;
- a table with no key, whose rows PostgreSQL refuses to update or delete (SQLSTATE 55000) while a
  publication of those changes covers it, as one `FOR ALL TABLES` does, unless the table has a
  replica identity: a primary key, an index named for it, or `REPLICA IDENTITY FULL`.

## Decision

- **A dialect says how it writes a row whose key a row may hold** (`SqlDialect::upserts`):
  `OnConflict`, which SQLite declares, or by default `Guarded`, standard SQL: an update of the row
  holding the key, then an insert where none holds it (`INSERT … SELECT … WHERE NOT EXISTS`). A
  transaction that writes a key another writes at the same time may then fail on the key's
  constraint, which the destination reports as it reports any write that failed; the catalog's
  keys are written by one pipeline's latest session, so the race is rare. A parameter selected without a table has no
  column to take its type from, which a database inferring parameter types may read as text; a
  dialect whose database has `ON CONFLICT`, PostgreSQL's too, declares it. Both styles write the
  catalog alike, which a test checks by running each against SQLite. A dialect whose database
  selects nothing without a table names the one it reads, as Oracle's `DUAL`
  (`SqlDialect::values_table`).
  A commit's state changes are written as one path for every dialect: each key a change names is
  deleted, in lists of keys as long as `SqlDialect::max_params` allows, then the keys whose last
  change puts a record are inserted, as many rows a statement as that allows; the commit is
  fenced and the state keyed by pipeline and key, so this writes what the changes in order would.
  The state insert writes several rows a statement, so a dialect must accept multi-row `VALUES`.
  A plan binding more values a statement than `SqlDialect::max_params` is refused as the
  `statement parameters` limit before anything runs.
- **A statement states the type of every value it computes rows from.**
  - No statement holds a literal of bytes: a change merge compares a row's unchanged flags with
    the byte of a set flag, bound once into a common table expression of one row, cast to the
    dialect's type of bytes, and joined to the rows whose flags are read, so that the byte is a
    column: SQL Server aggregates no expression that holds a subquery.
  - Each placeholder and null a union selects is cast to its column's type, as the dialect
    renders it (`CAST(? AS …)`, `CAST(NULL AS …)`): the staging columns a computed row holds, and
    the nulls of the columns a removal or a truncate leaves empty. A column of a type the dialect
    does not declare fails the commit as `schema_conflict` (ADR 0049).
  - No aggregate takes a sequence or a row's data. A key's greatest or least sequence is its
    first row ranked by sequence (`ROW_NUMBER() … = 1`); the first truncate past a row is the
    first of the run of rows its truncate starts, counted in sequence order (`COUNT … OVER`,
    `FIRST_VALUE`); a flagged column's last value is the value in the upsert that last set it,
    found by its number among the key's upserts, an aggregate of integers. What is aggregated is
    integers and a history's validity times, whose types every database orders.
  - A dialect says how it reads that value (`SqlDialect::value_at`): by default in standard SQL,
    `FIRST_VALUE` over the key's rows, its upserts numbered first, ordered with that one first, a
    sort for each column a row may flag; or `NTH_VALUE` at the number, one pass for every column,
    where the database reads the number from each row, as SQLite, which declares it, and
    PostgreSQL do. Standard SQL takes only a constant there, MySQL a literal, and SQL Server has
    no `NTH_VALUE`.
  - A dialect says how many columns one select list, or a row a select sorts, holds
    (`SqlDialect::max_columns`, by default 1,000, Oracle's; PostgreSQL's is
    `POSTGRESQL_MAX_COLUMNS`, 1,664; SQLite's 2,000), and how many windows of their own one
    statement reads (`SqlDialect::max_windows`, 64 by default, as SQLite's), each sorting the
    rows apart. Reading by number holds about twice a table's columns in a row, and with
    `FIRST_VALUE` sorts about four times as many, so a change stream's merge past that reads
    column by column, a `FIRST_VALUE` a column in passes as wide as the limit leaves room for,
    where the windows allow, and is refused where neither fits (ADR 0027).
  - SQLite takes each of these forms. The planner's tests run every plan on a SQLite whose `MAX`
    and `MIN` refuse bytes, as PostgreSQL 15's do, run change merges in both ways of reading a
    flagged value, and check that no plan holds a literal of bytes, that each placeholder and
    null a union selects is cast to its column's type, and that no `MAX` or `MIN` reads a row's
    data or holds a subquery.
- **Keys are compared a column at a time**, in correlated `EXISTS`: a merge's delete of the
  published rows its staged keys replace, and a child table's children of each root's winning row.
  The merge's delete also takes the rows whose first key column is among the staged rows', which
  lets the database find them by the key's index rather than test every row of the table; a test
  checks SQLite's plan for it. Derived tables take their alias without `AS`, which Oracle refuses.
- **No commit changes a table's indexes.** Where a table's rows are staged, its table writer indexes
  what a commit finds rows in (the SQLite table writer runs each, and a test checks that a commit then
  changes no table or index):
  - the staging of a table its table writer appends to, by epoch and segment
    (`SqlPlanner::staged_index`, `_nurt_segment__{staging}`), which a keyed table writer drops: a
    keyed commit finds each key's staged rows by the key index, a lookup this index would take. A
    staging has one owner, so the pipeline does not tell its rows apart, and the epoch does, since
    segment ids restart every attempt;
  - every merge table, its staging and, for a change stream, its tombstones, by the key
    (`SqlPlanner::key_indexes`, `_nurt_key__{table}`);
  - a child table by its root id (`SqlPlanner::root_index`, `_nurt_root__{target}`).

  The prefix is one no user table takes, each index is created through the dialect's
  `create_index`, whose default is `CREATE INDEX IF NOT EXISTS`, and the staged index is dropped
  through its `drop_index`.

  The catalog's own index, by which a commit finds its segments, `_nurt_segments_staged`, is
  created where a pipeline opens or a destination is checked, and only where it is missing:
  PostgreSQL's `CREATE INDEX IF NOT EXISTS` locks its table against writes before it finds the
  index, so one run at every open and check would queue every flush and commit behind it.
  `bootstrap` is told what of the catalog stands, its tables and its index
  (`SqlPlanner::catalog_objects`), each read as what the database takes its name for
  (`SqlPlanner::resolves`), and plans nothing for what does.

  A database may hold a staging's index by pipeline, epoch and segment, `_nurt_staged__{staging}`,
  which the planner does not make and `IF NOT EXISTS` keeps beside the index it makes under its
  own name: each staged row pays for it, and no statement reads by it. A destination drops it where
  a pipeline opens, as it gives tables their identity, never in a commit or a table writer's open.
  It reads the indexes the dialect finds led by `_nurt_pipeline`, each with its table
  (`SqlDialect::indexes_and_tables_led_by`, none by default; SQLite's reads
  `pragma_index_info`), which waits for no lock. None of the indexes the planner makes leads with
  that column, so the read answers no rows once no index where the destination keeps its tables
  does: while another pipeline's staging keeps the index, or a user's index leads with a column
  of that name, it answers rows none of which may be this pipeline's. The index is found by its
  column rather than its name, since a name cut to the dialect's identifiers keeps no prefix (ADR
  0049), and is retired only on the staging the planner names, each row's index and table
  compared as the database compares names: an index of the retired name on a user's copy of a
  staging, kept under another name, is the user's. `SqlPlanner::retiring` names the tables the
  pipeline owns whose staging the answer lists the index on, and the destination takes the owner
  check of those alone; `SqlPlanner::retirements` then plans, for each, the staging's lock
  without waiting (`lock_alone`) and the index's `drop_index`, as a `Retirement`. The
  destination runs them as it runs `identities`, and may read both queries at once and run both
  plans in one
  transaction that does nothing else, each table in a savepoint opened before its lock, so a
  refused lock rolls back to it; a table it could not lock keeps both indexes until a later open,
  which slows its staging and changes no row a commit reads. Without a lock, the destination's
  transaction must hold off every session that stages: SQLite's open drops the index in the
  open's own transaction, which holds the database.

  A commit empties a staging table only through the dialect's `empty_table`, which a dialect
  declares only where emptying commits and rolls back with the transaction, as a swap is gated
  by `transactional_ddl`: PostgreSQL's `TRUNCATE` changes no index and rolls back, but some
  databases commit an emptying on its own, which would lose the staging of a commit that then
  fails. `empty_table` and `lock_alone`, the lock a destination takes without waiting before it
  empties, are none by default; SQLite's `empty_table` is its whole-table `DELETE`, under the
  immediate transaction that holds the database, and it takes no lock.
- **A replace generation swaps in only where schema changes commit with their transaction.**
  Every dialect declares `transactional_ddl`, which has no default. The planner refuses a swap
  that renames or drops a generation table for one that does not, as `Unsupported`; a generation
  that wrote no table swaps in by emptying the base, which changes no schema, and is planned.
  `SqlPlanner::swaps_atomically` says which, so a destination leaves replace out of what it
  declares rather than fail at the commit. Renaming within the commit is what makes the swap
  atomic, and a copy instead would change the table's columns inside the commit too.
  - The renamed generation keeps its indexes' names, which derive from the generation table's;
    the swap drops them (the dialect's `drop_index`), and the next table writer indexes the table under
    its own name, so a table never holds two indexes on one key.
- **A change stream's tombstones widen with its key.** A widen applies to the table, its staging
  and its tombstones, each that has the column; a dialect widening in place would otherwise fail
  the commit that buries a widened key.
- **Tables whose derived tables would share a name are refused** when the second is created, as
  `table_name_clash`, a configuration error renaming either resolves (`SqlPlanner::distinct`):
  their staging, tombstones, root index or key indexes, and a generation table with its
  indexes, cut to the dialect's identifiers. A cut name is a SHA-256 of the whole name under a
  prefix no table may take (ADR 0049).
- **A table is refused where its staging would be wider than the database's tables.** A dialect
  says how many columns one table holds (`SqlDialect::max_table_columns`, none by default; the
  SQLite dialect declares SQLite's 2,000, and PostgreSQL holds 1,600). A staging holds a table's
  columns and four of its own, and a change stream's its op and its flags too, so the planner
  refuses a table whose staging would hold more where it is created or a column is added
  (`SqlPlanner::change`), and where a change stream's tables are readied
  (`SqlPlanner::change_tables`), before anything is written: `limit_exceeded`, the limit of the
  columns of a table, at the most the table may hold beside its staging's own, as SQLite's
  1,996, with the columns it would hold. The width is counted from what the plan adds, as it
  adds it; without the limit, the database refuses the staging's `CREATE TABLE` or
  `ADD COLUMN`, untyped, after the table may have been created.
- **Every table the planner creates carries the identity its dialect asks for.** None of them has
  a key: no key fits a staging table, tombstones or `_nurt_segments`, and a target's key index is
  not unique, so a merge takes a table that appended repeated keys (ADR 0006). A dialect says how
  a table takes an identity (`SqlDialect::identify(table) -> Option<String>`, the table named as
  a statement names it, none by default; PostgreSQL's is `ALTER TABLE … REPLICA IDENTITY FULL`),
  and the planner plans it right after each table it creates, in the plan that creates it:
  - a staging table, wherever a create or an added column makes it, and tombstones, where a
    change stream's tables are readied;
  - every target a create makes, whatever its write mode: appended, merged, a history, a change
    stream's or a child table; and a replace's generation table, which the swap renames into the
    table with its identity;
  - `_nurt_segments`, where `bootstrap`, told what of the catalog stands, creates it. The
    catalog's other tables have primary keys.

  It is never planned for a table that stands but by the migration below: PostgreSQL's statement
  locks the table out of every other session even where it changes nothing, and every flush
  writes `_nurt_segments`. So `bootstrap` and `generation` are told what stands, as a create and
  a change stream's tables are by their columns, each read in the plan's own transaction while
  no other session can create the same tables, as the PostgreSQL destination's advisory lock of
  its schema holds them off; two sessions that both found a table missing would have the second
  lock the table the first created.
  - A database holds tables without one where their dialect gave none as they were created.
    A destination gives them theirs where a pipeline opens, before its discard deletes from
    them. A dialect says how to find the tables with neither a key nor its identity
    (`SqlDialect::unidentified() -> Option<Statement>`, none by default; PostgreSQL's reads
    `pg_class.relreplident` and `pg_index` alone), which waits for no lock and finds none of
    the destination's tables once each has its identity. `SqlPlanner::identities` reads its
    answer and plans `identify` for each table it names that the pipeline keeps, as an
    `Identity` of the table and its statement: `_nurt_segments`, each table the pipeline owns,
    whatever its write mode, its staging, its tombstones and its generation tables.
    `SqlPlanner::identity` plans the same for one table by its name, naming a catalog table as
    `bootstrap` creates it, unquoted, and quoting any other. A target is covered as its staging
    is: the planner created both, and one created before differs from one created after only in
    when. The answer only selects among the tables the planner
    keeps, each named as the planner derives it: a generation table is taken where the
    catalog's row of it, which `SqlPlanner::generation_tables` reads with its generation, names
    for its base the table the planner derives for that generation. A table a user made keeps
    its identity, and so does a table the planner keeps that a user gave a key or an identity
    other than the default.
  - Each statement of `identities` takes a lock a running load may hold. The destination runs
    them in a transaction that does nothing else and commits at once, each in a savepoint after
    taking the table's lock without waiting, which each `Identity` carries as a `Retirement`
    does (`lock_alone`, PostgreSQL's `LOCK TABLE … NOWAIT`), skips a table it could not lock,
    and gives it its identity at a later open. A lock a savepoint took is held until
    its transaction commits, so that transaction is never the open's, which discards staged rows
    while it holds its locks. Under a publication of a skipped table's deletes, that open's
    deletes from the table would fail, so the destination refuses the open as retryable before
    it deletes, rather than meet the database's refusal.
  - `FULL` rather than a key the planner adds. At `wal_level = replica` it costs nothing. At
    `logical`, PostgreSQL logs the whole old row of each row deleted from or updated in a table
    whose identity is `FULL`, whether or not a publication covers the table. A commit that
    does not empty its staging deletes the rows it publishes and abandons from it, as a discard
    deletes its rows, in every write mode, an append's too: each such staged row is logged
    about once more, its bytes with toasted values inline, beside each row of a target a merge
    replaces or a history closes. On rows of about 100 bytes, deleting a million logged about
    62 MB and took 0.2–0.3 s more at `logical` (PostgreSQL 18). A key the planner added would
    cost every load at every `wal_level`: a million such rows inserted with `INSERT … SELECT`
    logged about 74 MB and took 0.6–0.8 s more with a primary key on an identity column.

## Consequences

- A dialect for a database without `ON CONFLICT` or row values plans the writes, merges and
  change merges `sqlgen` makes; one without transactional schema changes loads every write mode
  but replace. The Postgres destination's tests in `nurt-connectors` run the planner's plans on
  PostgreSQL 15 and 18: appends, merges, child tables, change merges with hard and soft deletes,
  truncates and partial updates of boolean, JSON, UUID and bytes columns, histories plain and of
  hard and soft changes with truncates, generations, discards, drops and state. Statements still
  written in one form for every dialect, as a swap's `ALTER TABLE … RENAME TO` and
  `DROP TABLE IF EXISTS`, are standard SQL that some databases spell otherwise; a dialect for
  one of those needs a hook for them.
- A dialect that reads `NTH_VALUE`'s number from each row declares it (`ValueAt::NthValue`); one
  that does not pays a sort for each column a change stream's rows may flag, wherever a commit
  holds partial updates.
- A dialect declares its database's limits of the columns of a select list and of a row it
  sorts, where they are below the default, or a change stream's merge may be planned past them;
  one whose database holds more sorts at once may lift the windows' default. A change stream's
  table too wide for both ways of reading flagged columns is refused before its rows are staged,
  as wider than the widest table of its key and deletes the dialect merges: on PostgreSQL, past
  829 columns, or 826 where deletes mark.
- A dialect declares its database's limit of a table's columns, or a table too wide for its
  staging is refused by the database, untyped, where its staging is created or grows. One that
  declares a limit below its database's refuses tables the database would hold.
- Implementing `SqlDialect` requires `transactional_ddl`.
- A PostgreSQL destination whose dialect gives this identity loads every write mode under a
  publication of every table's updates and deletes; a table it did not create needs an identity
  of its own. The subscribers of a publication covering its tables receive each deleted or
  updated row whole, and also every staged row, inserted then deleted, the catalog's rows as
  they change, and each new staging and generation table.
- At `wal_level = logical`, each row a commit deletes from staging is logged whole. A commit
  whose staging holds its own rows alone empties it where the dialect offers `empty_table`, as
  PostgreSQL's `TRUNCATE`, which logs no row and needs no identity.
- The planner gives `FULL` to a table it keeps where the table has no key and the default
  identity. An explicit `REPLICA IDENTITY DEFAULT` on such a table reads as none, and the next
  open makes it `FULL`. A replace swaps its `FULL` generation table in for its table, so an
  identity a user gave a replace target does not outlive the next replace.
- A claim is no call of its own: creating a table plans it (ADR 0049).
- A second table whose derived tables would take a first's name fails its first load, where it
  would have mixed rows with the first.
