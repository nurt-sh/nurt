# The SQLite destination's performance

How fast the reference SQLite destination loads rows through the engine, and where its time goes.
Every figure names the commit it was measured at.

## Abstract

The cases load rows of ten mixed columns through the engine into a SQLite database on disk, every
commit synced (`synchronous=FULL`). A million rows are appended at one commit, and at a commit
every 10 000 rows, as are 200 000 and 500 000 to show how a run grows; a million are appended at
that cadence from a source that cannot read them again; and a million are merged by key into a
table of a million, a tenth of them updates.

The appends were measured at `3e9408f80` and the merge at `904bc8195`, commits of a branch outside
main: `904bc8195`'s code is `48f716480`'s, and `3e9408f80` runs an append's statements as
`48f716480` does. The median of three rounds for each append, one round for the merge, on
2026-12-06.

| Case | Time a run | Rows a second | What it means |
|---|---|---|---|
| `append/1000000/once` | 1.74 s | 575 k | The flush stages the million rows a row at a time, 1.07 s; the commit publishes them and empties the staging, 0.51 s |
| `append/1000000/10000` | 2.92 s | 343 k | A hundred cycles of a flush and a commit, about 27 ms each; 98 of the 100 commits find a later segment staged and delete their own rows rather than empty the staging |
| `merge/1000000` | 8.48 s | 118 k | One commit merges a million rows into a million and empties the staging; one round, the machine's load rising before a second |

An append grows linearly with its rows at a commit every 10 000. An append from a source that
cannot read its rows again syncs nothing but SQLite's own files and their directory: 2.839 s for a
million rows at a commit every 10 000, measured in October, on code whose staging and clear
differ from main's ([A source that cannot read again](#a-source-that-cannot-read-again)). No case
has a bare baseline or a profile; [Limits and open questions](#limits-and-open-questions) says
what is open.

## The system under test

What the destination does at main, as far as it bears on time. The decisions are in ADRs
[0006](../adr/0006-sql-and-file-connectors.md), [0028](../adr/0028-portable-sqlgen.md) and
[0049](../adr/0049-sql-destinations-merges-and-sources-that-check-what-they-are-given.md); the
code is in
[`nurt-connector-reference/src/sqlite`](../../crates/nurt-connector-reference/src/sqlite) and the
planner `sqlgen` it runs.

- **One connection, one transaction at a time.** A session opens one connection to the database,
  which its table writers share. Each open, schema change, table writer's open, flush and commit
  is one immediate transaction, run on tokio's blocking pool, which holds the database's write lock
  from its start, so no two run at once. The connection is opened hardened (ADR 0049):
  `cell_size_check` on, so every page read is checked, no memory map, and the write-ahead log cut
  back to 64 MiB once its content is in the database. Every transaction's commit syncs the log
  (`synchronous=FULL`). No page cache size is set. SQLite is rusqlite 0.41.1's bundled SQLite
  3.54.1.
- **Staging a row at a time.** A table writer buffers its batches and stages them at its flush, in
  one transaction: it reads the table's owner record and columns, checks each batch's values
  against the table's columns, inserts each row into the staging table beside the table by one
  prepared `INSERT`, led by who staged it (pipeline, epoch, segment and generation), and records
  each segment's rows in the catalog of staged segments, in the transaction that stages them.
- **The staging's index.** While a table writer appends, its table's staging is indexed by
  `(_nurt_epoch, _nurt_segment)`, as `_nurt_segment__{staging}`: every staged row is inserted
  into it, and an append's commit finds its own rows by it. A merge table and its staging are
  indexed by the key instead, and its staging has no index by segment. A table writer's open
  makes the indexes, and no commit changes one (ADR 0028). The catalog of staged segments is
  indexed by pipeline, epoch and segment ([catalog.md](catalog.md)).
- **A commit's statements.** A commit is one transaction. It reads the fence row, then what the
  session staged in the commit's segments and in those it abandons, then, for each table, its
  owner record and the columns of the table and of its staging, and publishes it:
  - an append inserts the commit's staged rows into the table by one `INSERT … SELECT`, which
    finds them by the staging's index; the commit is refused, landing nothing, where the rows it
    inserted are not those its segments recorded;
  - a merge deletes the table's rows of each key the commit staged, found by the key's index,
    then inserts each key's staged row of the greatest sequence, ranked by `ROW_NUMBER()`.

  Once every table is published it clears each staging (ADR 0006). It empties the staging, by
  SQLite's `DELETE` of every row, which SQLite runs as a truncate, where the catalog records no
  segment of the table but the commit's own and those it abandons, and, for a merge's staging,
  where a count of the staging under the transaction finds the commit's rows and nothing else.
  Otherwise it deletes the commit's rows by who staged them, checking each deletion's count
  against the records. It then forgets the commit's segments in the catalog, writes the
  pipeline's state, and writes its receipt into the fence row.
- **What a commit finds staged.** Before it commits, the engine has each of its writers flush
  every write queued to it, rows of segments after the commit's among them
  ([`writer.rs`](../../crates/nurt-engine/src/writer.rs)), and their records then stand in the
  catalog. So a commit whose flush staged a later segment deletes its own rows rather than empty
  the staging.
- **A source that cannot read again.** Each of its streams is told its cursor once the commit
  holding the rows before it has landed, as every stream is
  ([ADR 0030](../adr/0030-acknowledged-positions.md),
  [ADR 0034](../adr/0034-unreplayable-change-streams.md)). The engine keeps no log of its rows:
  the destination's own commit is what makes them durable.

## Method

- **Code.** `3e9408f80` and `904bc8195` are commits of nurt-sh/nurt#9's branch, outside main,
  which landed with `48f716480` at its head. The appends of [Results](#results) are of
  `3e9408f80`, which runs an append's statements as `48f716480` does: an appending staging's clear
  decides by the catalog's read alone at both, and empties or deletes by the same statements;
  `48f716480` also checks the count each deletion removed, in Rust. The merge is of `904bc8195`,
  whose code is `48f716480`'s: the two differ in `docs/perf/sqlite.md` alone. `3e9408f80`'s merge
  differs from `48f716480`'s, which counts its staging under the transaction before it empties it,
  so the merge is measured at `904bc8195` alone. The rounds of
  [A source that cannot read again](#a-source-that-cannot-read-again) are of October's code, as
  that section says. The comparisons the December rounds were taken for are in
  [nurt-sh/nurt#9](https://github.com/nurt-sh/nurt/pull/9).
- **Rows.** The engine's ten mixed columns, as its fixtures make them for the passthrough bench:
  three 64-bit integers, two floats, two short strings, a timestamp, a boolean and a 32-bit
  integer, ids from zero. One stream of one partition, in batches of 10 000 rows for the appends
  and 50 000 for the merge, a checkpoint after each batch, so each batch is a segment.
- **Cases.**

  | Case | What a run loads |
  |---|---|
  | `append/1000000/once` | A million rows, one commit at the end |
  | `append/{200000,500000,1000000}/10000` | 200 000, 500 000 or a million rows, a commit every 10 000 |
  | `append/1000000/10000/unreplayable` | A million rows, a commit every 10 000, from a source that cannot read them again |
  | `merge/1000000` | A million rows merged by `id` into a table a merge of a million rows made: ids 0 to 99 999 again with every value changed, and 900 000 new ids, every batch holding both. The table is written once a process; each run merges into a copy of its file |

- **Destination.** `SqliteDestination`, a database of its own a run, in a directory of its own
  beside the build, on btrfs on an NVMe disk.
- **Engine.** `Engine::run` within the four cores the bench is held to: two runtime workers and a
  compute thread a core, a memory budget of 1 GiB. A load that commits once commits at its end.
- **Timing.** A run is timed from the making of its source to the engine's report, which holds
  the session's open, the table's creation, the table writer's open, every flush and every
  commit. The destination connects before the timer starts.
- **Checks.** Every run reads the table back for its rows, 1 000 000 after an append and 1 900 000
  after the merge, checks that its staging is empty, and that an append committing every 10 000
  rows committed at least once every 10 000 rows. None of it is timed.
- **Readings.** `just bench` runs criterion, ten samples of one run each, then each case under
  `perf stat` for its instructions a cycle and the CPUs it keeps busy, once in criterion's test
  mode under `strace -f -c` for its syscalls, its setup included, and once more under
  `strace -f -y` for the files it syncs. The merge's setup writes the table it merges into, so its
  syscalls hold that merge too. The bench prints each append's commit phases, a commit's mean over
  its last run: the flush, the commit and the acknowledgement.
- **Clears.** Whether each commit emptied its staging or deleted its rows was counted in one run of
  each append in criterion's test mode, on a build of `3e9408f80` that printed each clear's
  outcome.
- **Machine.** An Intel Core Ultra X7 358H on mains power, the bench held to its four performance
  cores, CPUs 0–3, governor `powersave` with energy preference `balance_performance`; release
  profile.
- **Running.** `just bench sqlite 0-3`, four rounds, each run started once the one-minute load
  average had held under 1.0 for 30 s, which a wait outside the recipe held: the recipe records
  the load and does not wait for it. Each round also ran another commit's build of the bench. The
  figures are the last three rounds': the first round's run started at a load of 1.50. The
  one-minute load average was 0.57–0.73 before the runs. The merge at `904bc8195` ran in
  `just bench sqlite 0-3 merge`, the same day, interleaved with two other builds' runs, each
  started as above. Other work raised the load to 2–2.7 during its second round, whose run of
  this code never found a quiet start, so the merge has one round.
- **Reading.** A case's figure is the median of its rounds' figures, with their range; the merge's
  is its one round's, with the spread its record gives within that round. Rows a second are the
  rows a run loads over that figure.

## Results

The appends at `3e9408f80` and the merge at `904bc8195`, the machine above, 2026-12-06.

| Case | Time a run | Rows a second | `pread64` | `pwrite64` | `fsync` | Clears that emptied |
|---|---|---|---|---|---|---|
| `append/1000000/once` | 1.74 s (1.72–1.77 s) | 575 k | 207 811 | 238 389 | 16 | 1 of 1 |
| `append/200000/10000` | 0.58 s (0.57–0.61 s) | 345 k | 42 121 | 62 387 | 64 | 2 of 20 |
| `append/500000/10000` | 1.44 s (1.44–1.45 s) | 347 k | 112 226 | 164 754 | 143 | 2 of 50 |
| `append/1000000/10000` | 2.92 s (2.91–3.05 s) | 343 k | 227 591 | 333 873 | 273 | 2 of 100 |
| `merge/1000000` | 8.48 s (8.43–8.53 s), one round | 118 k | 3 521 690 | 1 915 939 | not counted | not counted |

- **Appends that commit every 10 000 rows grow linearly.** A million rows take as long a row as
  200 000, 1.01 times, near 345 k rows a second.
- **They empty at their first and last commits and delete at the others.** Each commit between
  finds rows of a later segment staged, which its own flush staged
  ([What a commit finds staged](#the-system-under-test)), and deletes its 10 000 rows by the
  staging's index.
- **One commit moves 1.68 times the rows a second of a hundred.** The hundred commits of a million
  rows take 1.18 s more than one.
- **Syncs.** The one-commit append syncs 16 times; the append committing every 10 000 rows syncs
  273 times, about 2.7 a commit, its flushes' transactions and its commits' each syncing the log.
- **The merge empties its staging.** Its staging holds the commit's million rows and nothing else,
  which the read that decides its clear finds, by the catalog's records and a count of the
  staging, so its commit empties it.
- **The CPU.** The appends keep 0.67–0.88 CPUs busy at 4.6–4.9 instructions a cycle
  (`perf stat`). A run of the merge outlasts what the recipe's `perf stat` can difference.

### A source that cannot read again

`append/1000000/10000/unreplayable` appends the same million rows, a commit every 10 000, from a
source that cannot read them again, every stream told its cursor once its commit lands.

- **Code.** The engine of `a5cb0617` with a change applied that loads such a source without a
  log, measured 2026-10-26: it kept no log and told each stream its cursor once its commit
  landed, as main does. Its destination staged under an index by pipeline, epoch and segment and
  deleted a commit's rows from staging within each publish, where main's stages under
  `(epoch, segment)` and clears its staging apart. SQLite was rusqlite 0.40.2's bundled SQLite
  3.53.2.
- **Syncs by file.** `strace -f -y -e trace=fsync,fdatasync` over one run in test mode, each sync
  named by the file it syncs: SQLite runs in the engine's process, so `strace -c` alone cannot
  tell SQLite's syncs from another file's.
- **Running.** `just bench sqlite 0-3 unreplayable`, three rounds under one hold of the timed
  lock, each round started at a one-minute load average of 1.3 to 1.5 and running another tree's
  build of the case before this one; release profile, CPUs 0–3 of the machine above.

| Time a run | Rows a second | `fsync` | Syncs by file | A commit's phases |
|---|---|---|---|---|
| 2.839 s (2.830–2.957 s) | 352 k | 272 | 285 SQLite's, 2 the directory's | flush 12.9 ms, commit 15.0 ms, ack 0.01 ms |

- **Nothing outside SQLite's files is synced** but their directory, twice a run. SQLite syncs
  2.8 times a commit over 101 commits.
- **Telling the stream its cursor** took 0.01 ms a commit.

## Where the time goes

No profile has been taken. What follows rests on the bench's commit phases, its syscalls and the
statements the code runs.

### An append at one commit

**`append/1000000/once`, 1.74 s a run at `3e9408f80`**: the flush 1.07 s and the commit 0.51 s
of its last run.

- **The flush, 1.07 s, about 1.1 µs a row,** stages the million rows in one transaction: each
  value checked against its column, each row bound and inserted by one prepared `INSERT` into the
  staging table and its index by epoch and segment, and each segment's record written into the
  catalog.
- **The commit, 0.51 s,** inserts the million rows into the table by one `INSERT … SELECT` that
  finds them by the index, then empties the staging by SQLite's `DELETE` of every row, which
  SQLite runs as a truncate rather than a row at a time.
- **The rest of the run** opens the session, creates the table and its staging, readies the table
  writer, and moves the batches through the engine.
- **About one CPU.** A session's statements run one at a time on its one connection, and the
  appends keep 0.67–0.88 CPUs busy.

### Appends that commit every 10 000 rows

**`append/1000000/10000`, 2.92 s a run at `3e9408f80`**: a hundred cycles of a flush and a commit,
each a transaction of its own that syncs the log as it commits. In the three appends at this
cadence a cycle's flush took 10.0–10.9 ms and its commit about 16 ms: about 27 ms a cycle, and
2.6–2.7 s of a run of a million rows.

- **Staging costs a row as much at either cadence:** 1.0–1.1 µs a row in a flush of 10 000, as in
  the flush of a million.
- **A commit of 10 000 rows costs about 1.6 µs a row,** against 0.51 µs a row in the one commit of
  a million. Each pays its transaction's sync and its reads of the fence row, the catalog and
  the table's owner record and columns, and deletes its rows from staging by the index rather
  than empty it. What its 16 ms holds of each is not measured.

### A merge

**`merge/1000000`, 8.48 s a run at `904bc8195`**, one round. The bench prints no phases for the
merge. Its commit deletes the table's rows of the 100 000 keys it updates, found by the key's
index; ranks the million staged rows by key to insert each key's newest; counts the staging under
the transaction; and empties it. Its syscalls, 3.5 million reads and 1.9 million writes, hold the
setup's merge of a million rows into an empty table too. Where its time goes among these is not
measured.

## Limits and open questions

- **No append was timed on `48f716480`'s code.** The appends are of `3e9408f80`, which runs an
  append's statements as `48f716480` does; `48f716480` adds a check of each deletion's count, in
  Rust.
- **The merge has one round:** other work raised the machine's load before a second could start
  quiet. Its syncs and its clears were not counted, and the bench prints no phase of it.
- **No profile.** Where a flush's microsecond a row goes, between SQLite's insert into the staging
  and its index and the checks of each value, and where the merge's 8.48 s goes, are not measured.
- **No bare baseline.** No case loads the same rows into SQLite by hand, with no staging, so this
  paper cannot say what share of SQLite's own speed the destination reaches.
- **A load that commits often deletes rather than empties.** At a commit every 10 000 rows, 98 of
  100 commits found a later segment staged and deleted their rows by the index. What emptying
  would save such a load is not measured.
- **A source that cannot read again is measured on October's code,** which staged under the index
  by pipeline, epoch and segment and deleted a commit's rows within its publish; the case has not
  been timed on main's staging. No round has run it beside the append from a source that can read
  again: the nearest, the ground-truth campaign's rounds at `6365cc13`
  ([campaign.md](campaign.md)), timed that append at 2.836 s (2.805–2.851 s).
- **Clears are counted by a print main lacks.** The column of clears that emptied came from a
  build of `3e9408f80` that printed each clear's outcome; `just bench` does not count them.

## Reproducing

Every case, timed, on CPUs 0–3:

```sh
just bench sqlite 0-3
```

Run it four times, each run started once the one-minute load average has held under 1.0 for 30 s;
the recipe records the load before and after and each CPU's governor, and does not wait. The
record of each run, with its commit, criterion's figures, `perf stat`'s, the syscalls, the syncs
by file and the allocation counts, is written to `target/bench/sqlite-<commit>.txt`, and each
append prints its commit phases.

A filter runs some of the cases, as criterion matches it:

```sh
just bench sqlite 0-3 merge
just bench sqlite 0-3 unreplayable
```

`just test` runs each case once as a test, in a debug build that loads a tenth of the rows.
SQLite's C is built optimised in dev builds too (`[profile.dev.package.libsqlite3-sys]`), so that
takes seconds rather than minutes.
