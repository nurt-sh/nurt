# Normalized writes

A normalized stream's flush is shredded into a unit a chunk of JSON, and each unit split into its
table and child tables before it is lowered. A flush of several units is judged across all of
them before any is written. This record keeps the write path's cost for flushes of one unit and of
several, from one partition and from many, and of a merge of hot keys. Every figure names the
commit it was measured at.

## Abstract

A hundred thousand keyless orders normalize into 550 000 rows of three tables. At `6365cc13`,
four cores load them in 26.2 ms where a flush holds nine units, 2.04 times one core's rate, and in
71.0 ms where it holds one, 0.83 times one core's; that tree builds every row's id as main does,
but differs from main in what it rebuilds and charges a batch (below). Two hundred thousand orders
merged by key, their ids drawn from a hundred thousand by a Zipf distribution, take 94.2 ms a run
in process and 109.3 ms with both connectors spawned, at `1ea1e3c5` with each key's last row of a
flush staged as main stages it. [Limits and open questions](#limits-and-open-questions) says what
is open.

## The system under test

What the engine does at main with a normalized stream's flush, as far as it bears on time. The
decisions are in [ADR 0009](../adr/0009-normalize.md); the code is in
[`nurt-engine`](../../crates/nurt-engine), its `normalize` module and its partition's normalized
writes.

- **Units and pieces.** A flush is shredded a chunk of 1 MiB at a time, each chunk a unit. Each
  unit is cut into pieces, each split on the compute pool into its table and child tables; their
  tables and plans are found in order, parents first, and each part is lowered into its own table.
- **Ids by role.** A merge stream's root row is identified by the BLAKE3 hash of a canonical
  encoding of its merge key. Every other row, a merge stream's child rows and every row of a
  stream that does not merge, is identified by its position, with no hash: the session's epoch,
  the segment, its piece's first root row's position among the rows the segment received, its
  part's ordinal, and its place in the part, each a variable-length integer. Normalizing builds the
  root keys' ids and every row's positions; lowering builds the lineage columns from them, after
  the schema policy and the merge dropped rows. A piece's keys are hashed in its own job on the
  pool, not spread across the pool's threads.
- **Part schemas kept.** For the batches of one Arrow schema, a partition keeps the schemas of the
  parts they split into, by each part's path, and uses a part's again where its columns' paths and
  types are the batch's.
- **Each key's last row of a flush.** Every piece of a flush is written to one segment, which a
  commit publishes whole, so a root row that a later row of its flush shares a key with never
  publishes, nor do its children. Where a merge stream's policy drops no row, the flush's root rows'
  key columns are compared on the compute pool before any of its pieces is split, within what the
  budget grants at once, and every table of the stream stages only the rows descending from the
  root rows no later row of the flush shares a key with. Every row still meets its table's policy,
  counts among the discards and makes its table's columns. A stream whose policy drops rows, a
  flush the budget has no room for at once, and the pieces not yet split when a piece must wait for
  its room each stage what their own piece's merge keeps: each key's last row of the piece, and
  every row's children.

## Method

- **Rows.** The first 100 000 rows of the `orders` corpus: keyless nested JSON, an object and as
  many items as the row's id modulo four, each item with two tags, 18.7 MB in all. Normalized,
  they load 550 000 rows into three tables, a number that follows from the roots alone, so every
  run checks it.
- **Pushes.** 2 000, 10 000 or 50 000 rows a push, a checkpoint after each, so each push is one
  flush: 2 000 rows fit one chunk of 1 MiB, one unit a flush; 10 000 rows make two units a flush
  and 50 000 rows nine. The bench prints the units it counts with the shredder's own cut.
- **Engine.** `Engine::run` from the replay source into a sink that counts rows and drops them,
  within the cores the bench may use (2 runtime workers and a compute thread a core on four
  cores; one of each on one), a budget of 1 GiB and one commit at the end.
- **Throughput.** Rows a second of the three tables.
- **Running.** `just bench normalized 0-3`, five rounds on the performance cores, and
  `just bench normalized 0 keyless` on one, each under the measurement lock; release profile.

## Results

`main` at `6365cc13` with the served bench's readings (`d2fc0f95`; the engine's code is `main`'s),
2026-10-25 and -26: five rounds on the performance cores, interleaved with the other benches'
rounds ([campaign.md](campaign.md)), each started once no other build ran, the one-minute load
average 1.15 to 2.33 at their starts; then the same cases on core `0` alone (one runtime worker
and one compute thread) in the same holds. The median of the five rounds and their range. That
tree identifies rows by role as main does. It rebuilt each part's schemas for every batch, kept a
set of the allocations each unit's batches hold beside the unit while it was cut, and charged a
piece what its split made, measured before planning; main does none of these.

| Rows a push | Units a flush | Four cores (`0-3`) | Rows a second | JSON | One core (`0`) | Four cores against one |
|---|---|---|---|---|---|---|
| 2 000 | 1 | 71.0 ms (70.7–73.2) | 7.74 M | 263 MB/s | 58.8 ms (58.4–60.5) | 0.83× |
| 10 000 | 2 | 38.5 ms (38.2–39.7) | 14.3 M | 485 MB/s | 54.8 ms (54.6–55.8) | 1.42× |
| 50 000 | 9 | 26.2 ms (25.9–28.6) | 21.0 M | 713 MB/s | 53.4 ms (53.3–54.3) | 2.04× |

The more units a flush holds, the more four cores gain: none at one unit, where the run on four
is slower than on one, and twice one core's rate at nine.

The `allocations` bench's counts of one run of each, on the same tree and cores:

| Rows a push | Allocations a row | Bytes a row | Allocations a flush |
|---|---|---|---|
| 2 000 | 0.089 | 74 | 978 |
| 10 000 | 0.036 | 74 | 1 973 |
| 50 000 | 0.032 | 76 | 8 687 |

### From many partitions

200 000 orders in pushes of 10 000 rows read from 4 or 16 partitions, an even share each, within
256 MiB and within 1 GiB, in the same five rounds: the median and range, and the last run's
readings' medians, the waits summed over the run's tasks.

| Partitions | Budget | Time a run | Rows a second | Intake waits | Work waits | Pressure flushes | Peak memory |
|---|---|---|---|---|---|---|---|
| 4 | 256 MiB | 68.0 ms (66.5–74.9) | 16.2 M | 154 % | 153 % | 110 | 147 MiB |
| 4 | 1 GiB | 45.0 ms (43.5–48.9) | 24.5 M | 94 % | 155 % | 111 | 590 MiB |
| 16 | 256 MiB | 49.8 ms (48.5–51.5) | 22.1 M | 504 % | 465 % | 111 | 147 MiB |
| 16 | 1 GiB | 45.3 ms (44.5–52.2) | 24.3 M | 378 % | 435 % | 111 | 590 MiB |

Within the default budget four partitions take 51 % longer than within 1 GiB, and sixteen 9.9 %
longer.

### A merge of hot keys

`normalized/merge/zipf`: 200 000 orders merged by `id`, their ids drawn from 100 000 keys by a Zipf
distribution of θ = 0.99, YCSB's default constant, 50 000 rows a push, a checkpoint after each,
into the IPC sink, within 1 GiB, one commit at the end; in process on the performance cores, and
served with both connectors spawned on CPUs 4–11
(`served/process/socket/both/normalized/merge/zipf`, [served.md](served.md)). Rows a second count
the orders.

`1ea1e3c5` with a change applied that stages each key's last row of a flush, as `08e35e9f2` stages
it, and a line printing the run's peak memory, 2026-11-03: three rounds in one hold of the
measurement lock, each running both cells of this tree and of another, the one-minute load average
0.61 at its start and 2.69 at its highest. A figure is criterion's point estimate, or the served
bench's median CPU seconds a GB of JSON over its samples; the median of the three rounds and their
range.

| Placement | Time a run | Rows a second | CPU s a GB of JSON |
|---|---|---|---|
| In process | 94.2 ms (91.6–96.0) | 2.12 M | |
| Spawned | 109.3 ms (109.2–109.7) | 1.83 M | 6.98 (6.94–7.00): host 5.89, source 0.29, destination 0.80 |

Each run's commit staged 61 844 root rows and 279 486 child rows for 39 099 distinct keys, the same
in every round. Of the root rows, 22 745 (36.8 %) have a later staged row of their key, each in a
later push, whose flush is a segment of its own.

## Where the time goes

- **Four cores, nine units a flush.** A 15-second profile of `normalized/keyless/50000` at
  `6365cc13` (`just profiling normalized`, `perf record -e cycles:u -F 999 --call-graph fp`, 30 229
  samples): the four compute threads hold 28.1 %, 24.1 %, 23.7 % and 20.0 % of the samples and the
  runtime's workers 3.7 %. The split jobs, each unit's concatenation, merge-key check and
  normalizing, hold 3.7 % of the samples; lowering the parts holds most of the rest.
- **One unit a flush** gains nothing from four cores and runs slower on them than on one; no
  profile of that cell was taken.
- **A merge of hot keys, spawned,** takes most of its CPU in the host's process, 5.89 of 6.98 CPU
  seconds a GB, which shreds, normalizes, lowers and encodes the rows; the destination, which
  decodes and merges the rows staged, takes 0.80 and the source 0.29. Comparing a flush's keys runs
  on each flush's serial path, before its first piece is split.

## Limits and open questions

- **No figure of the keyless loads is of main's normalizing.** They ran at `6365cc13`, whose
  differences from main are named under [Results](#results). At `10669fa9`, whose normalizing keeps
  part schemas, keeps no set beside a unit and charges a piece's planned parts as main's does, three
  rounds on four cores on 2026-11-01, on a machine a virtual machine shared, took 66.74, 36.55 and
  24.87 ms at 2 000, 10 000 and 50 000 rows a push: 8.24, 15.0 and 22.1 M rows a second. No round
  on one core ran on that tree, so how main's normalizing gains from cores is not measured.
- **No figure is of main's head.** Main has since freed a unit's batches as the pieces cut from
  them go (`980f9b89e`), had the pieces not yet split give up what was found for them where a piece
  must wait for its room (`3bf34c882`), and given each array a table path of its own under each
  parent, naming the same tables as before (`9be98443d`); none of it was timed here. Whether a
  piece of the merge of hot keys waits for its room within 1 GiB was not read.
- **The hot-key merge's own load is one hold of three rounds,** whose load rose to 2.69.
- **One unit a flush does not gain from cores.** Where a flush fits one chunk, a run on four cores
  is slower than on one, and why is not measured. Splitting several flushes' units together in a
  window is not done.

## Reproducing

The keyless loads and the partitioned ones on CPUs 0–3, and the keyless loads on CPU 0:

```sh
just bench normalized 0-3
just bench normalized 0 keyless
```

The merge of hot keys, in process and with both connectors spawned on CPUs 4–11:

```sh
just bench normalized 0-3 zipf
just bench served 0-3 zipf 4-11
```

Run each three to five times, each run started once the one-minute load average has held under
1.0; the recipe records the load before and after and each CPU's governor, and does not wait.
`just profiling normalized` builds the bench with line tables and frame pointers for a profile
([profiling.md](profiling.md)).
