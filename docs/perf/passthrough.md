# Arrow passthrough

How fast the engine moves Arrow batches in process, from a source to a destination, and what it
takes beyond a bare loop writing the same batches to the same destination. Every figure names the
commit it was measured at.

## Abstract

The cells move 5 120 000 rows of ten mixed columns, 442 MB, from a replay source through
`Engine::run` to a sink that encodes each batch as Arrow IPC, the least a real destination does
with a batch, on four performance cores. The last rounds ran on 2026-11-01 at `10669fa9`, on a
machine a virtual machine shared: five rounds, the median.

| Cell | MB/s |
|---|---|
| 64 batches of 80 000 rows, one partition | 14 754 |
| The same from sixteen partitions | 18 677 |
| 640 batches of 8 000 rows, one partition | 13 129 |
| 5 120 batches of 1 000 rows, one partition | 5 376 |

This record holds the engine to a bound on its overhead over the bare loop, the paired cell of 64
batches of 80 000 rows from one partition, within 1 GiB, through one writer: at most 19 % on the
performance cores, of which the part each batch pays is at most 13 %, and at most 10 % on the
efficient cores. At `10669fa9`, on a machine a virtual machine shared, the paired cell read
20.1 % [18.1–21.5] on the performance cores: its median above the bound, its range across it.
Neither the part each batch pays nor the efficient cores were measured on code main runs. Whether
main holds the bound is open ([Limits and open questions](#limits-and-open-questions)).

## The system under test

What main does in process, as far as it bears on time. The decisions are in ADRs
[0004](../adr/0004-engine-core.md), [0008](../adr/0008-lowering-plans.md) and
[0039](../adr/0039-a-budget-that-charges-what-is-held.md); the code is in
[`nurt-engine`](../../crates/nurt-engine).

- **Cores.** A process that builds its own runtime takes the cores it may run on
  (`Cores::try_from_host`): half of them, and two at least, for its tokio workers, and a compute
  thread for every core (`SystemEnv::try_new`). On four cores, two workers and four compute
  threads.
- **A partition's task.** Each partition is read on a task of its own, which coalesces its pushes
  into units, cuts each unit into pieces by what lowering each holds at once, and lowers them. A
  cut that reads no value (every column a scalar, or strings and bytes measured by their offsets)
  and a window of pieces whose lowering copies none (each column handed to its table as it
  arrives, the load's constant columns already built) run on the partition's task; every other
  cut and lowering, and all of JSON's, runs on the compute pool. A plain Arrow load reaches the
  pool once, for its first lowering, which builds the constant columns.
- **Measured once.** A batch that fits its piece is measured once, not in doubling stretches.
- **The rounding scan.** Before a unit is lowered, the partition reads each of its 64-bit integer
  columns, on its own task, for a value a 64-bit float would round (`table::exact`): a column of
  64-bit floats takes a unit's integers only where none would. Nothing is decoded or held a row.
- **The metadata columns.** Every table stores `_nurt_load_epoch` and `_nurt_loaded_at`, which
  lowering adds to each batch as dictionaries of one value with 8-bit keys, built once a session
  and sliced for each batch.
- **Writers.** The engine runs a writer a core, up to the writers the destination allows; a
  partition writes a table through writer `(place + table) mod writers`, the place being its index
  in the attempt, so as many partitions as writers take a writer each (ADR 0004). A writer is a
  task of its own, which a partition hands its writes to through a queue of four
  (`writer_window`); the writer calls the destination's `write` for each.
- **The budget.** The default budget is 256 MiB; pushes take their share of it and wait for room
  where it is full, and a writer flushes its table writers for pressure where the budget asks
  (ADR 0039). The budget sends its pressure only when it changes, through one receiver each loop
  keeps, and a partition that seals on its own sends no message for each batch it writes; one that
  seals when a barrier asks tells the coordinator its writes.
- **Cursors.** Every stream, whether its source can read it again or not, is told its cursor once
  the commit holding its rows lands ([ADR 0030](../adr/0030-acknowledged-positions.md),
  [ADR 0034](../adr/0034-unreplayable-change-streams.md)); the engine keeps no log of its rows.
- **Many tables.** A followed unbounded read keeps what it keeps beside its events in the parts of
  the reads' share no other read holds, so a run's memory bounds what its followed reads keep, not
  how many it follows (ADR 0039).

## Method

- **Matrix.** Every cell moves the same 5 120 000 rows of ten columns, about 442 MB of logical
  bytes (the bytes their rows reference, which the throughput counts): three 64-bit integers, two
  floats, two short strings, a timestamp, a boolean and a 32-bit integer. A cell takes one value
  of each axis: batches of 1 000, 8 000 or 80 000 rows (5 120, 640 or 64 batches, 86 kB, 690 kB
  or 6.9 MB each); 1, 4 or 16 partitions of each stream; 1 or 4 streams; and a commit at the end
  or every sixteenth of the rows. Its id is
  `passthrough/matrix/<rows>x<batches>/<P>p/<S>s/<end|16th>`, `/null` after it for the null
  sink and `/k<n>` for a source that checkpoints each partition after every n-th push and after
  its last. By default the bench runs the chosen cells: the paired cell, each axis moved alone
  from it, 8 000 and 1 000 rows at 16 partitions, 1 000 rows at 16 partitions committed every
  sixteenth, 1 000 and 8 000 rows into the null sink, and 1 000 rows from 1 and 16 partitions
  checkpointed every 6th and every 97th push. With `full` as the filter
  (`just bench passthrough 0-3 full`) it runs every cell, 36 into the IPC sink, the two null ones
  and the four checkpointed ones, under `passthrough/full/`.
- **Destination.** `Sinking::Ipc` from the `bench` feature, which encodes each staged batch as an
  Arrow IPC stream into a buffer it reuses. The engine's sink declares sixteen writers, so a run
  has a writer a core up to sixteen. The two `/null` cells drop each batch instead.
- **Bare loop.** The paired cell's batches written to the sink's writer one after another, on one
  thread.
- **Engine.** `Engine::run` with the `Replay` source pushing each partition of each stream an even
  share of the batches in order, a checkpoint after each push, so each push is a flush of its own,
  but in the `/k<n>` cells. The replay hands a run the batches it pushes shared, not copied. The
  budget is the engine's default, 256 MiB. A cell committed at the `end` sets no threshold, so
  only the end of the read, or the budget, makes a commit due; one committed every `16th` commits
  every 320 000 rows. The bench takes the cores it is pinned to as a process that builds its own
  runtime does.
- **Pairs.** `passthrough/paired/<W>+<C>`, named by its tokio workers and compute threads, moves
  the paired cell, 64 batches of 80 000 rows from one partition of one stream committed at the
  end, within a 1 GiB budget and through a sink declaring one writer, as the bound is stated,
  and runs blocks of bare loop, engine, engine, bare loop in each of its 30 samples, so each
  side runs first as often as last, and takes the ratio of the engine's time to the bare loop's
  in each sample. The overhead is the median of the ratios, less one, with a 95 % percentile
  bootstrap interval: a machine that slows down or speeds up during a run moves both sides of
  every ratio alike. Criterion's time is one engine run.
- **JSON.** `passthrough/json/<corpus>/<P>p`: the shred bench's `nested` corpus (rows of about
  180 bytes) and `wide_200` (200 columns, integers and short strings by turns), sixteen pushes of
  whole lines of about 8 MiB each, 134 MB a run, a checkpoint after each push, read from one
  partition or from sixteen, an even share each, within the default budget, one commit at the end,
  into a sink that drops each batch and declares sixteen writers. Every run checks it loads the
  pushes' lines: 739 058 rows of `nested` and 50 175 of `wide_200`.
- **Both stream kinds.** `passthrough/mixed/mixed/8000x640/1p/2s/16th`: the matrix's 640 batches
  of 8 000 rows from one partition of each of two streams, 320 each, committed every sixteenth of
  the rows, into the IPC sink, within the default budget. The replay source reads the first stream
  in full and can read it again; it declares the second one it cannot read again
  (`replayable: false`), read incrementally. Beside it, `passthrough/mixed/replayable/...` moves
  the same pipeline with both streams readable again.
- **Many tables.** `passthrough/tables/followed/{16,64,192,256}`: as many streams, each one
  unbounded partition followed for ten seconds, pushing five batches of 1 000 rows a second apart,
  committed every two seconds; and `passthrough/tables/snapshot/256`, 256 streams of one bounded
  partition each, read once at the engine's defaults. Each prints the commit phases, the idle CPU
  while the streams are quiet, the resident peak and what the reads kept.
- **Readings.** After each cell, one line from its last run's report: commits by what made each
  due; the time pushes, requests for lowering and served frames waiting to be decoded waited for
  room, each summed over the run's tasks, over the run's wall time; the compute pool's idle
  share, one less its jobs' running time over its threads times the wall time; its jobs' waits
  to start and ways back to their callers, summed, over the wall time; the writers that wrote;
  the writers' flushes of their table writers, by what asked for each: pressure, a commit or a
  table writer's retirement; and the budget's signals a batch. The waits and the queue and way
  back are summed over every task or job, so where several wait at once they read past 100 %: a
  reading of 900 % is nine tasks waiting the whole run, on average.
- **Allocations.** The `allocations` bench, whose global allocator is `stats_alloc`'s counting
  system allocator, runs each side once on the same cores and prints its allocations,
  reallocations and bytes requested, a row and a batch. The timed bench keeps the system
  allocator.
- **Build.** The release profile: fat LTO and one codegen unit.
- **Running.** On 2026-11-01, the bench's executable built beforehand with
  `cargo bench --no-run`, its criterion pass run as `just bench passthrough 0-3` runs it, under
  `taskset -c 0-3`: five rounds, each one hold of the measurement lock beside another tree's run
  of the same bench, the tree run first alternating from round to round. Each hold waited for a
  one-minute load average under 1.0: the starts read 0.92 to 0.99 over one minute and 1.18 to 2.81
  over five, and the holds ended at 1.14 to 4.24, the benches' own threads among it. A virtual
  machine and other work ran on the laptop throughout.
- **Machine.** An Intel Core Ultra X7 358H on mains power, its four performance cores (0–3, up to
  4.7 GHz), governor `powersave` with energy preference `performance`; Linux 7.2.8, Rust 1.98.1.
- **Reading.** A cell's figure is the median of its rounds, with their range.

## Results

`10669fa9`, 2026-11-01, five rounds, the median and the range:

| Cell | MB/s |
|---|---|
| `paired/2+4` | 14 887 [14 246–15 347] |
| `matrix/80000x64/1p/1s/end` | 14 754 [13 810–14 981] |
| `matrix/80000x64/4p/1s/end` | 18 105 [17 479–19 135] |
| `matrix/80000x64/16p/1s/end` | 18 677 [18 425–19 550] |
| `matrix/80000x64/1p/4s/end` | 18 255 [18 176–18 847] |
| `matrix/80000x64/1p/1s/16th` | 14 334 [13 921–14 585] |
| `matrix/8000x640/1p/1s/end` | 13 129 [12 270–13 250] |
| `matrix/8000x640/16p/1s/end` | 16 838 [16 478–17 550] |
| `matrix/8000x640/1p/1s/end/null` | 18 233 [17 738–18 347] |
| `matrix/1000x5120/1p/1s/end` | 5 376 [5 264–5 616] |
| `matrix/1000x5120/16p/1s/end` | 5 354 [5 280–5 510] |
| `matrix/1000x5120/16p/1s/16th` | 5 355 [5 251–5 539] |
| `matrix/1000x5120/1p/1s/end/null` | 5 498 [5 361–5 684] |

- **The paired cell's overhead** over its bare loop is 20.1 % [18.1–21.5]: the median above the
  19 % bound, the range across it.
- **More partitions or streams move more in large batches.** Four partitions move 1.23 times what
  one moves in batches of 80 000 rows, sixteen 1.27 times, and four streams 1.24 times: on four
  cores they write through four writers, and four streams through two. Committing every sixteenth
  of the rows moves 0.97 times what one commit at the end does.
- **Batches of 1 000 rows move about 5 400 MB/s whatever their partitions or sink**: 5 376 from
  one partition into the IPC sink, 5 354 from sixteen, 5 498 into the null sink. In batches of
  8 000 rows sixteen partitions move 1.28 times what one does, and the null sink 1.39 times the
  IPC sink.

### JSON through the engine

`10669fa9`, 2026-11-01, five rounds, on `0-3`: two runtime workers and four compute threads.

| Cell | Time a run | Rows a second | MB a second |
|---|---|---|---|
| `nested/1p` | 119.82 ms [116.79–124.70] | 6.17 M | 1 120 |
| `nested/16p` | 90.57 ms [87.30–92.37] | 8.16 M | 1 482 |
| `wide_200/1p` | 145.92 ms [142.00–153.60] | 0.34 M | 920 |
| `wide_200/16p` | 99.11 ms [97.78–101.24] | 0.51 M | 1 354 |

Sixteen partitions load 1.32 times what one loads of `nested` and 1.47 times of `wide_200`: one
partition's flush offers its 8 MiB to the compute pool as eight jobs of 1 MiB, sixteen
partitions' flushes keep it busier.

### A pipeline of both stream kinds

`10669fa9`, 2026-11-01, five rounds:

| Cell | Time a run |
|---|---|
| `mixed/mixed` | 24.92 ms [24.48–26.12] |
| `mixed/replayable` | 24.84 ms [23.83–25.28] |

The pipeline holding a stream its source cannot read again takes 1.003 times the time of the one
whose streams can both be read again. Both make 17 commits; the IPC sink syncs no file.

### Counts

`passthrough/null_sink`, the counted case that moves 8 batches of 8 192 rows to the null sink on
two cores ([instructions.md](instructions.md)), took 3 489 053 instructions and 2 435
allocations an iteration at `10669fa9`.

## Where the time goes

No profile has been taken of main's in-process path. What the figures above show of it:

- **Small batches are bound by what each batch costs the engine, not the sink.** Batches of
  1 000 rows move about the same into the null sink as into the IPC sink, and from sixteen
  partitions as from one, where batches of 8 000 rows move 1.39 times as much into the null sink.
- **Large batches from one partition are bound by the one writer.** Every batch of one partition
  crosses to its writer's task through the queue of four, and the writer encodes it as the sink's
  write; four partitions, on four writers, move 1.23 times as much.
- **The part each batch pays and the part a run pays once** were last split on code that cut and
  lowered on the compute pool, measured each batch in doubling stretches, and copied the replay's
  batches as each source connected; no split here is of main.

## Limits and open questions

- **No figure is of main's head.** Since `10669fa9` main frees a unit's batches with its pieces
  (`980f9b89e`), traces runs, reads, commits and calls (`6c27ccb71`), runs a stream's include and
  transforms at each write where it has them (`031c9ff9f`), charges each checkpoint its seal
  (`055c0e407`), numbers a run's events, and builds on Arrow 59.3.2. In process the replay holds
  every batch it pushes for the run, so freeing a unit's batches sooner frees no memory here; the
  rest is not timed.
- **The bound is not shown to hold.** The paired cell read 20.1 % [18.1–21.5] at `10669fa9`, on
  a machine a virtual machine shared; the part each batch pays, the efficient cores' figure and a
  quiet machine's rounds are not measured on code main runs.
- **Unmeasured on main's code**: the checkpointed cells (`/k6`, `/k97`), the many-table cells,
  the cells the `full` filter adds, the efficient cores, and the readings of every cell; each was
  last measured on code that copied the replay's batches as each source connected and measured
  each batch in doubling stretches, or that logged a stream ahead of its commit.
- **The split of the four cores** between runtime workers and compute threads at main is not
  measured: two workers and four compute threads is what a process that builds its own runtime
  takes.
- **The rounds shared the machine.** A virtual machine and other work ran throughout, so the
  figures give direction more than an absolute rate.
- **Designs measured and not taken.** Each was measured against the main of its day; the
  measurements are in this record at
  [`48f716480`](https://github.com/nurt-sh/nurt/blob/48f716480661ca770b3518cb24734286aad13a2b/docs/perf/passthrough.md).
  - Two flushes in flight a partition: the partition's own waits on the pool, its writer's queue
    and the budget came to under 1 % of a run, all a second flush could overlap (`933048baf`).
  - Releasing a writer's held writes at a watermark did not halve the pushes' waits for room
    (`b0f322dd`).
  - Shrinking a normalized piece's hold after its split left its waits as they were
    (`933048baf`).
  - Staging a write on its partition's task, the writer's state behind a lock, lost the overlap of
    the partition's work and the destination's encode (`6714f8ca`).

## Reproducing

The chosen cells, the JSON cells, the mixed pipeline and the many-table cells, on CPUs 0–3:

```sh
just bench passthrough 0-3
```

A filter runs some of them: `paired` the pairs alone, `json`, `mixed` and `tables` those cells,
and `full` every cell of the matrix:

```sh
just bench passthrough 0-3 paired
just bench passthrough 0-3 full
```

The recipe pins the cores with `taskset` and records the commit, the load average, each core's
governor and energy preference, the thread counts, the allocations, and for each id `perf stat`'s
instructions a cycle and CPUs busy. `just profiling passthrough` builds the bench with line tables
and frame pointers; [profiling.md](profiling.md) holds the recipes.
