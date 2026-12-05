# SQLite destination

The reference SQLite destination stages a commit's rows, then publishes them and clears its
staging: it empties a staging the catalog records nothing else staged in, and otherwise deletes
the commit's rows by the staging predicate of ADR 0006. This record keeps what an append costs at
one commit and at many, what it costs when its source cannot read the rows again, so the engine
logs them ahead, and what a merge into a table of a million rows costs.

## Method

- **Rows.** The passthrough bench's ten mixed columns, ids from zero, in batches of 10 000 rows for
  appends and 50 000 for the merge, a checkpoint after each batch. The sizes are the review's
  ablation's, fixed so the figures compare with it and with each other.
- **Cases.**
  - `append/1000000/once`: a million rows, one commit at the end.
  - `append/{200000,500000,1000000}/10000`: a commit every 10 000 rows.
  - `merge/1000000`: a million rows merged by `id` into a table a merge of a million rows made,
    a tenth of them updates of its first rows, their values changed, the rest new, every batch
    holding both. The table is written once a process; each run merges into a copy of it.
- **Destination.** `SqliteDestination`, a database of its own a run in a directory beside the
  build, on btrfs on an NVMe disk, with `synchronous=FULL` and no page cache set. A table's
  staging is indexed by the epoch and segment its rows were staged in while its writer appends.
- **Checks.** Every run reads the table back for its rows (1 900 000 after the merge), checks its
  staging is empty, and that it committed at least once every 10 000 rows where it commits so.
- **Engine.** Within the four cores (2 runtime workers and 2 compute threads), a budget of 1 GiB.
- **Syscalls.** One run of each case in criterion's test mode under `strace -f -c`, its setup
  included; the merge's setup writes the table it merges into.
- **Clears.** Whether each commit emptied its staging or deleted its rows, counted in one run of
  each case in criterion's test mode, on a build that printed each clear's outcome.
- **Running.** `just bench sqlite 0-3`, four rounds, each the parent commit's run (`3d41d961c`)
  then this change's, each run started once the one-minute load average had held under 1.0 for
  30 s; release profile. The figures are the last three rounds': the first round's run of this
  change started at a load of 1.50. SQLite's C builds optimised in dev builds too
  (`[profile.dev.package.libsqlite3-sys]`), so the bench's smoke run under `just test` takes
  seconds rather than minutes.

## Results

Intel Core Ultra X7 358H, mains power, 2026-12-06, governor `powersave` with energy preference
`balance_performance`, one-minute load average 0.57–0.73 before the runs; the median of three
rounds and their range, the parent's beside it. The table ran this change's index and emptying
before its clear counted a keyed staging (`3e9408f80`'s code): the appends run alike at the
final code, which adds a comparison of changed rows and nothing else to an append's clear. The
merge at the final code is below the table.

| Case | Time a run | Parent | Rows a second | `pread64` | `pwrite64` | `fsync` | Clears that emptied |
|---|---|---|---|---|---|---|---|
| `append/1000000/once` | 1.74 s (1.72–1.77 s) | 2.53 s (2.48–2.56 s) | 575 k | 207 811 | 238 389 | 16 | 1 of 1 |
| `append/200000/10000` | 0.58 s (0.57–0.61 s) | 0.64 s (0.52–0.78 s) | 345 k | 42 121 | 62 387 | 64 | 2 of 20 |
| `append/500000/10000` | 1.44 s (1.44–1.45 s) | 1.54 s (1.27–1.54 s) | 347 k | 112 226 | 164 754 | 143 | 2 of 50 |
| `append/1000000/10000` | 2.92 s (2.91–3.05 s) | 3.05 s (2.51–3.06 s) | 343 k | 227 591 | 333 873 | 273 | 2 of 100 |
| `merge/1000000` | 8.60 s (8.53–9.41 s) | 12.05 s (11.71–12.05 s) | 116 k | 3 443 035 | 1 915 939 | 26 | 1 of 1 |

- The one-commit append takes 0.79 s less, its ranges apart from the parent's. Its commit takes
  0.51 s against 1.19 s: it empties the staging with SQLite's whole-table delete, where the parent
  deleted a million staged rows by the staging predicate. Its flush takes 1.07 s against 1.20 s:
  the index's entries carry the epoch and segment, not the pipeline's text. It makes 30 % fewer
  reads and 42 % fewer writes.
- Appends that commit every 10 000 rows empty at their first and last commits and delete at the
  others: a commit's flush stages the later segments queued before it, so each commit between
  finds them staged and deletes its own rows. Their flush takes 10.0–10.9 ms a commit against
  11.5–12.8 ms, by the narrower index; their commit is unchanged, about 16 ms. Their times sit
  inside the parent's ranges, which one round of the parent at about 18 % below its others
  widens.
- They grow linearly: a million rows take as long a row as 200 000, 1.01 times, near 345 k rows a
  second.
- The merge takes 3.45 s less, its ranges apart: its commit empties its staging, where the parent
  deleted a million staged rows, and it makes 1.0 million fewer reads and 1.2 million fewer
  writes.
- Syncs are unchanged: 16 for the one-commit append, about 2.7 a commit at 10 000 rows.

**The merge at the final code** (`904bc8195`), whose clear counts a keyed staging under the lock
before it empties it, was measured again the same day, `just bench sqlite 0-3 merge`, interleaved
with `3e9408f80` and the parent, each run started once the load had held under 1.0 for 30 s:

| Code | Round 1 | Round 2 |
|---|---|---|
| this change, final | 8.48 s (8.43–8.53 s) | not run |
| `3e9408f80`, before the count | 9.60 s (9.01–10.26 s) | 10.54 s (8.94–12.18 s) |
| parent | 13.78 s (12.50–15.23 s) | 13.79 s (12.60–15.08 s) |

- The owner's work kept the load up: round 2's runs rose to a load of 2 to 2.7, and the final
  code's round 2 never found a quiet start. These figures are noisier than the table's, and the
  final code has one round.
- In it, the count's scan did not make the merge slower than `3e9408f80`'s code: it adds 78 655
  reads (3 521 690 against 3 443 035) and writes the same 1 915 939 pages, so the merge still
  empties its staging rather than deleting a million rows.

`perf stat` cannot difference runs of several seconds; the appends keep 0.67–0.88 CPUs busy at
4.6–4.9 instructions a cycle.

## A source that cannot read again

`append/1000000/10000/unreplayable` appends the same million rows, a commit every 10 000, from a
source that cannot read them again, every stream told its cursor once its commit lands. Its
baseline is `main` at `a5cb0617`, where such a source made each load keep a write-ahead log in a
directory beside the database, on the same disk, and was told its cursor once the log held a
commit.

- **Syncs by file.** `strace -f -y -e trace=fsync,fdatasync` over one run in test mode, each sync
  named by the file it syncs: SQLite runs in the engine's process, so `strace -c` alone cannot
  tell its syncs from the log's.
- **Running.** `just bench sqlite 0-3 unreplayable`, three rounds on 2026-10-26, each the base's
  run then this change's, under one hold of the timed lock, each round started at a one-minute
  load average of 1.3 to 1.5; release profile, the machine above.

| Case | Time a run | `fsync` | Syncs by file | A commit's phases |
|---|---|---|---|---|
| `main` at `a5cb0617`, logged | 3.057 s (3.029–3.067 s) | 585 | 285 SQLite's, 313 the log's, 3 the directory's | flush 13.6 ms, horizon 0.15 ms, log 1.8 ms, commit 14.1 ms |
| this change | 2.839 s (2.830–2.957 s) | 272 | 285 SQLite's, 2 the directory's | flush 12.9 ms, commit 15.0 ms, ack 0.01 ms |

- The base's row is the earlier design's: its commit timed a horizon and a log between its flush
  and its commit, phases today's commit does not have.
- Every round of this change ran faster than every round of the base, 7 % at the medians: the
  log's 313 syncs and 7 300 file opens a run are gone, and nothing outside SQLite's own files is
  synced.
- SQLite syncs as often as before, 2.8 times a commit over 101 commits.
- In the ground-truth campaign's rounds on `6365cc13` ([campaign.md](campaign.md)) the same append
  from a source that can read again took 2.836 s (2.805–2.851), and the logged one 3.068 s
  (3.007–3.086): the append from a source that cannot read again now costs what the other does.
