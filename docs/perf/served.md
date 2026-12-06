# Served connectors

How fast the engine moves batches between connectors served over the wire protocol, each in a
process of its own as production places an untrusted connector, and where the host's time goes.
Every figure names the commit it was measured at.

## Abstract

The cases move the passthrough bench's 441 MB of ten mixed columns from a replay source to an IPC
sink, both spawned by the host and served over a socket pair: in frames of 80 000, 10 000 and
1 000 rows, from 1, 4, 8 or 16 partitions, through a sink declaring one writer, within the
default 256 MiB, one commit. The last rounds ran on 2026-11-01, on `10669fa9` with a change
applied that frees a unit's batches with its pieces, as main does, and which landed as
`980f9b89e`: five rounds, the median.

| Frames | 1 partition | 16 partitions | The host's CPU s a GB, 1 and 16 partitions |
|---|---|---|---|
| 64 × 80 000 rows, 6.9 MB | 1 731 MB/s | 1 640 MB/s | 0.850, 0.800 |
| 512 × 10 000 rows, 0.86 MB | 3 535 MB/s | 2 665 MB/s | 0.451, 0.553 |
| 5 120 × 1 000 rows, 86 kB | 2 071 MB/s | 1 686 MB/s | 0.897, 1.087 |

In frames of 10 000 and 1 000 rows, throughput falls as partitions are added. In large frames
from one partition the host's CPU rests on the kernel's huge pages: at `1ea1e3c5` it took 0.709–0.719 CPU
seconds a GB while the kernel had free 2 MiB blocks, and 1.072 once it fell back to 4 KiB pages.
No figure here measures main's head, mutual TLS, connectors served in the host's own process, one
connector served alone, a sink declaring a writer a core, or many tables;
[Limits and open questions](#limits-and-open-questions) says what is open.

## The system under test

What main does on the served path, as far as it bears on time. The decisions are in ADRs
[0015](../adr/0015-wire-protocol.md), [0016](../adr/0016-serving-and-hosting.md),
[0017](../adr/0017-process-placement.md), [0018](../adr/0018-remote-placement.md),
[0038](../adr/0038-frames-bounded-as-a-whole.md) and
[0039](../adr/0039-a-budget-that-charges-what-is-held.md); the code is in
[`nurt-wire`](../../crates/nurt-wire), [`nurt-host`](../../crates/nurt-host) and the connector
SDK's [`serve`](../../crates/nurt-connector/src/serve).

- **Placement.** The host spawns an untrusted connector through `Local`, a process of its own in a
  process group of its own, its socket on file descriptor 3, or dials one listening over mutual
  TLS through `Remote`, rustls on aws-lc-rs. It starts each connector it spawns with glibc's
  malloc tunables, `glibc.malloc.trim_threshold=268435456:glibc.malloc.mmap_threshold=33554432` in
  `GLIBC_TUNABLES`, keeping any the operator passes, so the connector keeps what it frees for its
  next frames. The host's own process, and a listening connector it does not spawn, run at glibc's
  defaults.
- **One connection a connector.** Every call of a connector, its control calls and its data
  calls, rides one HTTP/2 connection of at most 200 calls at once (`MAX_CALLS`), its heartbeat
  among them; the connection's task frames HTTP/2 and, over mutual TLS, encrypts. A followed
  unbounded read holds a call for its run, so the engine refuses a plan whose followed reads of a
  served source leave no room for its other calls (`source_calls_exceeded`, ADR 0042).
- **Credit.** A receiver grants a call's sender a window of bytes that opens at 4 MiB
  (`CREDIT_FLOOR`) and grows to two of the largest frames it has taken, within its data wire
  limit; it gives each frame's bytes back as credit, one message a frame, as it takes the frame.
  A sender sends while any credit is left. Below the credit, each call's HTTP/2 stream window is
  the 4 MiB floor, and transport frames carry 1 MiB. A host's read may hold its window at the floor
  instead (`ReadWindow::Fixed`), as certification reads; the engine's reads let it grow.
- **A frame's arrival.** A receiver gathers each message from the transport's frames into one
  allocation at a 64-byte address, whose room doubles as the message arrives and goes to its end
  once that is no more than twice as far, and passes each message on in an allocation of its own
  length. Where the body is charged, as the host's reads are, a message is passed on once what its
  scan counts it holds decoded is charged to the budget, and that charge goes once it is decoded.
- **Decoded where it lies.** The decoder reads every buffer of a frame where it arrived and copies
  none, refusing a frame whose buffers are off the alignment their types need; what it decodes
  keeps the frame's allocation alive, whole. Arrow validates what it reads: UTF-8, offsets and a
  dictionary's keys.
- **The host's write.** A writer's table writer encodes each piece into frames, Arrow IPC's
  encoder copying each buffer of the batch into the frame, sends them within the credit the
  connector grants, and yields to the runtime after each piece. A write stages at most four
  frames' bytes between two flushes (`STAGED_FRAMES`), and sends a flush before a frame that would
  pass them.
- **A served write in two stages.** On the destination's side one task receives and decodes a
  table writer's frames, and another has the destination's table writer stage each batch, joined
  by a channel of one: a frame decodes once the table writer has taken the one before it, and its
  bytes go back as credit as the table writer takes it.
- **A served read.** The source reads a partition into a channel whose pushes are admitted within
  a window of the host's frame limit, and each event becomes frames sent within the host's credit.
  The host decodes each frame into a push, lets go of the frame's charge, waits for the push's
  room in the budget, then grants the frame's credit.
- **The codec on the workers.** Every encode and decode of a frame, the host's and the
  connector's, runs inline on a tokio worker, never on the compute pool.
- **A unit's batches.** The cutter owns a unit's batches and each piece's slices keep alive what
  they cut, so a batch goes once the pieces cut from it are written; the pieces share only the
  unit's charge, which holds until its last piece is flushed (ADR 0039). A host's read therefore
  frees each frame it decoded as the pieces cut from its batch go.
- **Writers.** The engine runs a writer a core of the host, up to the writers the destination
  allows (`max_parallel_writers`), and a partition writes a table through one writer (ADR 0004).
  The sink of the cases here allows one writer, so every write goes through one writer whatever
  the partitions.

## Method

- **Batches.** The passthrough bench's ten mixed columns, as its fixtures make them: three 64-bit
  integers, two floats, two short strings, a timestamp, a boolean and a 32-bit integer; 5 120 000
  rows a run, 441 MB of the bytes their rows reference, in 64 batches of 80 000 rows (6.9 MB each,
  as the default coalescing target makes them), 512 of 10 000 (0.86 MB) or 5 120 of 1 000
  (86 kB), a checkpoint after each, so each batch is one frame. A run of several partitions reads
  each an even share, in order (`nurt_engine::bench::split_replay_config`).
- **Connectors.** The bench's own binary serves the replay source and the IPC sink of the `bench`
  feature when started as a connector, through `Served::serve`, as a connector binary's `main`
  does. The host spawns each, a process a connector a run, through `Local`; a source process
  makes the replay's batches when the host first connects to it, before the run is timed.
- **Cases.** `served/process/socket/both/<batches>x<rows>`, and `/<n>-partitions` after it where
  the source reads from several: from 1, 4, 8 and 16 partitions in 80 000-row frames, and from 1,
  4 and 16 in 10 000- and 1 000-row frames. The bench's other cases are named in its source,
  `crates/nurt-host/tests/it/bench.rs`.
- **Engine.** Within the four cores the bench is held to, two runtime workers and a compute thread
  a core, the default budget of 256 MiB, one commit, at the end. Only the run is timed, not the
  connectors' start; every run checks that every row arrives.
- **CPU.** For each run, the bench's process's user and system time (`getrusage`) and each
  connector process's CPU clock, read just before and just after the run; the host's CPU seconds a
  GB is the bench's process's over the bytes moved.
- **Running.** On 2026-11-01, the bench built as `just bench served` builds it, criterion's pass
  over the ten cells, ten samples of one run each, the host on CPUs 0–3 and the connectors on
  4–11 (`NURT_BENCH_CONNECTOR_CORES`); five rounds, each one hold of the measurement lock started
  at a one-minute load under 1.0, each running this tree and another in turn, the order
  alternating. The loads at the runs' starts were 0.83 to 2.55, the benches' own threads after a
  round's first tree among them. A virtual machine and other work ran on the laptop throughout.
- **Counts.** On the same day and tree, a patch of the bench applied outside the tree had
  `perf stat` count only while each run ran (`--control` over a fifo) and logged each run's
  `getrusage` of the bench's process, minor faults among it; the system's huge-page faults were
  read from `thp_fault_alloc` in `/proc/vmstat` over each run. Each session ran the cells in one
  process, `64x80000` first, each for 15 seconds of criterion's profiling mode; a figure is the
  median over a cell's runs from the fourth on. The same counts were taken of `1ea1e3c5`, main on
  2026-11-02, whose served path is `980f9b89e`'s, on 2026-11-03.
- **Machine.** An Intel Core Ultra X7 358H on mains power: the host on its four performance cores
  (0–3), the connectors on eight efficient cores (4–11), the four low-power cores, which have no
  L3, idle; governor `powersave` with energy preference `performance`; transparent huge pages
  `always`, defragmentation `madvise`; Rust 1.98.1, the release profile.
- **Reading.** A cell's figure is the median of its rounds, with their range; MB is a million
  bytes of what the rows reference.

## Results

The ten cells at `10669fa9` with `980f9b89e`'s change applied, 2026-11-01, five rounds, the median
and the range:

| Frames | Partitions | MB/s | The host's CPU s a GB |
|---|---|---|---|
| 64 × 80 000 | 1 | 1 731 [1 671–2 029] | 0.850 [0.710–0.901] |
| 64 × 80 000 | 4 | 1 893 [1 512–1 938] | 0.747 [0.731–0.964] |
| 64 × 80 000 | 8 | 1 868 [1 617–1 905] | 0.731 [0.707–0.878] |
| 64 × 80 000 | 16 | 1 640 [1 484–1 723] | 0.800 [0.738–0.883] |
| 512 × 10 000 | 1 | 3 535 [3 326–3 654] | 0.451 [0.447–0.452] |
| 512 × 10 000 | 4 | 3 012 [2 741–3 044] | 0.486 [0.477–0.534] |
| 512 × 10 000 | 16 | 2 665 [2 575–2 785] | 0.553 [0.546–0.578] |
| 5 120 × 1 000 | 1 | 2 071 [2 025–2 101] | 0.897 [0.886–0.917] |
| 5 120 × 1 000 | 4 | 1 847 [1 791–1 881] | 1.011 [0.985–1.037] |
| 5 120 × 1 000 | 16 | 1 686 [1 657–1 756] | 1.087 [1.050–1.106] |

- **Frames of 10 000 rows move most**, 3 535 MB/s from one partition: 1.7 times as much as
  frames of 1 000 rows and twice as much as frames of 80 000.
- **Throughput falls as partitions are added in small frames.** From one partition to sixteen,
  frames of 10 000 rows move a quarter less and frames of 1 000 rows a fifth less, the host taking
  more CPU a GB as they fall: 0.451 to 0.553 and 0.897 to 1.087 CPU seconds. Frames of 80 000 rows
  move most from four and eight partitions, and from sixteen 0.95 times what one moves.
- **Large frames from one partition depend on the order they ran in.** Run first in a hold of the
  lock, they moved 2 026 and 2 029 MB/s; after another tree's run, 1 671 to 1 731. Run alone, a
  fresh process each, four runs moved 1 839 to 1 960 MB/s at 0.730 to 0.755 of the host's CPU
  seconds a GB.

### Resident memory

The served line of `just resident` ([resident.md](resident.md)): 64 frames of 80 000 rows from
16 partitions through both connectors spawned, within 256 MiB, on `980f9b89e`'s code, 2026-11-01,
five runs a line, the host's resident growth in MiB, the median and the range:

| Cores | glibc's defaults | With the connectors' tunables | Limit |
|---|---|---|---|
| 2 | 174 [155–205] | 202 [180–248] | 522 |
| 4 | 191 [174–199] | 204 [201–219] | 526 |
| 16 | 247 [202–350] | 342 [332–378] | 562 |

- **Every run is within its limit**, the largest growth 378 of 562 MiB. The budget's meter peaked
  at 100 to 115 MiB (`peak_memory`).
- **A line moves by tens of MiB from run to run**: five runs of a line spread over 18 to 148 MiB.

## Where the time goes

No profile has been taken of main's served path. What follows rests on the counts of the host's
process on `980f9b89e`'s code and on `1ea1e3c5`, and on two profiles of trees whose copies and
decoding are main's.

### Page faults and huge pages

Minor faults and the host's CPU seconds a GB a run, two sessions of `980f9b89e`'s code:

| Cell | Minor faults a run | The host's CPU s a GB |
|---|---|---|
| `64x80000` | 10 090, 18 896 | 0.721, 0.761 |
| `64x80000`, 4 partitions | 10 309, 15 314 | 0.756, 0.767 |
| `64x80000`, 8 partitions | 8 782, 12 265 | 0.749, 0.752 |
| `64x80000`, 16 partitions | 12 362, 18 101 | 0.746, 0.761 |
| `512x10000` | 4 530, 4 347 | 0.468, 0.470 |
| `512x10000`, 4 partitions | 5 468, 4 928 | 0.505, 0.505 |
| `512x10000`, 16 partitions | 8 644, 8 187 | 0.569, 0.568 |
| `5120x1000` | 2 982, 2 884 | 0.899, 0.899 |
| `5120x1000`, 4 partitions | 8 034, 7 932 | 1.007, 1.007 |
| `5120x1000`, 16 partitions | 27 960, 28 061 | 1.088, 1.087 |

- **One partition's large frames go back to the kernel.** Freed as the pieces cut from them go,
  one partition's 6.9 MB frames leave memory that glibc, at its default dynamic thresholds, gives
  back to the kernel, and the next frames fault it in again. Three sessions of `64x80000` took
  8 513 to 15 454 faults of 4 KiB pages and 196 to 306 of huge pages a run, each of which zeroes
  2 MiB, at 0.690 to 0.740 of the host's CPU seconds a GB.
- **Huge pages decide the cost.** In three sessions of `1ea1e3c5`, the kernel ran out of free
  2 MiB blocks during the second, and with defragmentation at `madvise` fell back to 4 KiB pages
  (`thp_fault_fallback` rose 13 267 over the third). `64x80000` took 0.709 and 0.719 of the
  host's CPU seconds a GB, 10 812 and 11 296 minor faults and 194 and 320 huge-page faults a run,
  and moved 2 056 and 2 002 MB/s in the first two; 1.072, 116 883 minor faults and 64 huge-page
  faults, at 1 384 MB/s, in the third.
- **With the connectors' tunables set for the host too,** as an operator may set them, two
  sessions of `980f9b89e`'s code took 40 and 42 huge-page faults a run of `64x80000`, and the host
  0.633 and 0.666 CPU seconds a GB; from four partitions 0.675 and 0.701, and in 10 000-row frames
  0.463 and 0.476.

### The boundary's copies

A profile of `both/64x80000` at `6365cc13`, 2026-10-25, whose host kept a unit's batches until its
writer's next flush where main frees them with their pieces; the copies it counts are main's:
each receiver gathering a frame into one allocation that doubles as it fills (`Bounded::arrive`),
and each sender copying every buffer of a batch to encode it (`Encoder::encoded`, Arrow IPC's
`write_array_data`). `perf record -e cycles:u -F 999 --call-graph fp` on the profiling build over
the bench's process and every process it spawned, 30 seconds, the samples outside the runs left
out (hashing the connector's binary as each run spawns it, and making the batches). A sample in
libc's `memmove` keeps no frame, so the gather's are recognised by their return address in
`Incoming::arrived`. Each process's share is weighted by its user share of CPU time and its CPU
seconds a GB, both from three rounds of the case on the same tree.

| Process | Samples kept | Gather | Encode copies | User share | CPU s a GB | Copies, CPU s a GB |
|---|---|---|---|---|---|---|
| Host | 8 563 | 33.0 % | 39.5 % | 0.375 (0.352–0.398) | 0.915 (0.849–0.930) | 0.231–0.268 |
| Source | 5 700 | 0.0 % | 71.0 % | 0.400 (0.385–0.409) | 0.559 (0.498–0.575) | 0.145–0.159 |
| Destination | 7 307 | 39.4 % | – | 0.577 (0.571–0.593) | 0.619 (0.591–0.651) | 0.135–0.147 |

- **The two copies take a quarter of the pipeline's CPU**: 26.3 % of its CPU seconds a GB
  (25.7–26.5 % over the three rounds), the gathers 12.4 % and the encode copies 14.0 %.
- **Every thread that copies is a runtime worker**: 99.6 % of the host's samples are its workers',
  the partition's read and the writer's writes among them.
- Kernel time is not sampled: 38 % of the host's kept samples are taken at a kernel entry, a page
  fault or a system call, and counted with the user frames that made it.

### The destination's receive stage

A profile of `both/64x80000` on 2026-10-16, at `c990b7d1` with a change applied that decodes a
frame where it arrived, as main does (`6f1d26b85`): `perf record -e task-clock -c 1000000
--call-graph fp`, 15 seconds, the connectors apart. A sample is a millisecond of a thread's
user-mode CPU.

- **The spawned destination** spends 56.1 % of its samples receiving frames: `Bounded`'s
  gathering copy 58 % of that, and the decode 41 %, Arrow's UTF-8 validation 84.8 % of the
  decode. No sample relocates a buffer, and the libc samples under the decode are the allocator's,
  under Arrow's building of an array's data, not a copy of a body.
- **The host** decodes what the source reads in 6.9 % of its samples.

## Limits and open questions

- **No figure is of main's head.** Since `1ea1e3c5` main sends a trace context with every call and
  traces runs, reads, commits and calls (`e28c1c044`, `6c27ccb71`), charges each checkpoint its
  seal (`055c0e407`), numbers a run's events, and builds on Arrow 59.3.2; no figure here times any
  of them.
- **One layout is timed.** Mutual TLS, connectors served in the host's own process, a destination
  or a source served alone, a sink declaring a writer a core, the budget of 1 GiB and the
  many-table cells are in the bench, and were last timed on code that kept a unit's batches until
  its writer's flush, or that logged a stream ahead of its commit; no figure here measures them on
  main's code.
- **The rounds shared the machine.** A virtual machine and other work ran throughout; the counts,
  which load moves less, back the times.
- **Large frames from one partition** cost the host what glibc and the kernel make of the frames it
  frees: the host's own process runs at glibc's defaults, and whether the kernel has free huge
  pages moves its CPU by half again. What to do about it is open; an operator may set the
  connectors' tunables for the host.
- **Why throughput falls with partitions** on main's code is open: these rounds read the host's
  CPU alone, and the source's and the destination's were not recorded.
- **The profiles are of earlier trees.** The copies' share is of `6365cc13`, whose host's CPU a GB
  held the cost of keeping each unit's batches until a flush, and the receive stage of the tree of
  2026-10-16.
- **Designs measured and not taken.** Each was measured against the main of its day; the
  measurements are in this record at
  [`48f716480`](https://github.com/nurt-sh/nurt/blob/48f716480661ca770b3518cb24734286aad13a2b/docs/perf/served.md).
  - A receiver reserving a message's whole length once it is known, in place of room that
    doubles, gained no more than its rounds' spread for the served source (`799c06f3`).
  - mimalloc and jemalloc in place of glibc's allocator each moved less with both connectors served
    over mutual TLS (`39ee5153`).
  - Several connections a connector would spread a task that held at most 0.68 of a core over
    mutual TLS (`dff5d4be`).
  - The codec on a pool of its own: a codec call of a 56 MB frame held a worker 25 to 36 ms, and
    heartbeats were answered within 29.4 ms (`d2bcc6e4`).
  - Credit granted a quarter window at a time slowed the spawned destination (`8daeb40b`).
  - A framed byte stream of its own for each data call cut every process's CPU a GB and slowed
    1 000-row frames through one writer (`bb4d460c`).
  - A served frame charged once, as its push, left its decode waits as they were (`01cd996b`).
  - A spare frame allocation kept for the host's next frame cost 10 000-row frames from four
    partitions more of the host's CPU (`1ea1e3c5`).

## Reproducing

The ten cells, the host on CPUs 0–3 and each spawned connector on 4–11:

```sh
just bench served 0-3 'process/socket/both/[0-9]+x[0-9]+(/[0-9]+-partitions)?$' 4-11
```

Every case of the bench:

```sh
just bench served 0-3 "" 4-11
```

Each process case prints its CPU seconds a GB, the bench's process's and each connector's, each
process's share of CPU time in user mode, and its last run's readings, as
[passthrough.md](passthrough.md) defines them. `just profiling served` builds the bench with line
tables and frame pointers; [profiling.md](profiling.md) holds the recipes. `just test` runs each
case once as a test, in a debug build that moves a tenth of the rows a batch.
