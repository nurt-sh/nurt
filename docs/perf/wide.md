# Wide tables

A table of thousands of columns costs the engine work for every column of every flush: its
schema checked and converted, and each column looked up among those converted. This record keeps
what loading tables of 1 000 and 5 000 columns costs, a table kept to 100 of 5 000 columns, and a
sparse one whose rows each hold 100 of 5 000. Every figure names the commit it was measured at.

## Abstract

The cases push about 61 MB of Arrow or 67 MB of JSON a run, in eight pushes of about 8 MiB, as
rows of 1 000 or 5 000 columns, through the engine into a sink that drops them, within four cores.
At `10669fa9`, on 2026-11-01, a run of 1 000 Arrow columns took 12.96 ms (524 k rows a second) and
one of 5 000 took 62.19 ms; as JSON, 159.85 ms and 700.30 ms. The same bytes take 4.8 times as
long at 5 000 columns as at 1 000 pushed as Arrow, and 4.4 times as JSON: the engine's work
grows with the columns a flush holds. A table of 5 000 columns kept to 100 by excluding the rest
loads 403 k rows a second at `d14726a0`, 42 % of what a table of 100 columns loads. The sparse
table has no figure on main's code, and no case has a profile on it;
[Limits and open questions](#limits-and-open-questions) says what is open.

## The system under test

What the engine does at main with a wide table's batches, as far as it bears on time. The code is
in [`nurt-engine`](../../crates/nurt-engine), its partition's writes and its table registry, and
the connector SDK's cost meter and exclusion.

- **A schema converted once.** A partition keeps the table schema and column paths of the last
  Arrow schema its units had, and hands each unit of that schema, the same `Arc` or an equal one,
  shared handles to them rather than copies.
- **A plan found by pointer.** A table's lowering plan is kept for its table's view and the
  incoming columns, which compare by pointer first, so a unit of a known schema finds its plan
  without comparing its columns. A schema a plan misses has the table fitted to it, its new
  columns created, and a plan made.
- **A fitting batch measured once.** A batch is measured whole first, no further than the piece's
  limit, and is one piece where it fits; only a batch beyond the limit is cut by measuring
  stretches of doubling length.
- **One array of nulls a type.** The columns of one stored type that a batch lacks share one array
  of nulls, and a row is charged a null of each type once.
- **A normalized stream's part schemas.** For the batches of one Arrow schema, a partition keeps
  the schemas of the parts they split into, by each part's path, and uses a part's again where its
  columns' paths and types are the batch's.
- **Excluded columns dropped at the source.** A stream that excludes columns
  (`StreamPlan::exclude`) has the read's start carry them, and the connector SDK projects every
  Arrow push without them as the source pushes it, before the engine holds it. The projection
  matches a push's schema to the last one's by pointer first.
- **No set beside a unit.** Nothing is kept a column beside a unit while it is cut: a piece's
  growth is counted beyond the parts it was lowered from as it is lowered, and a plan works out
  once how its table stores each column, which every unit it cuts shares.

## Method

- **Rows.** Pushes of about 8 MiB each, the default coalescing target, a checkpoint after each:
  - `arrow/<columns>`: eight batches of the passthrough bench's ten mixed kinds of column, again
    and again to the width, 849 rows a batch at 1 000 columns and 166 at 5 000, 61 MB a run.
  - `json/<columns>`: eight pushes of the shred bench's `wide_<columns>` corpus, flat rows of
    integers and short strings by turns, 606 rows a push at 1 000 columns and 114 at 5 000, 67 MB a
    run.
  - `arrow/100`: nine batches of 166 rows of 100 such columns.
  - `arrow/5000_keep_100`: nine batches of 166 rows of 5 000 columns; the stream keeps the first
    100 by excluding the other 4 900. The replay source hands each batch whole to the connector
    SDK's `Emitter::batch`, which drops the 4 900 columns in the source, so the cell times a
    source that honours the exclusion, not the engine dropping the columns of a source that pushes
    them.
  - `sparse/arrow` and `sparse/json`: 100 pushes of 166 rows of a table of 5 000 columns whose rows
    each hold 100, every row of a push the same window of 100 columns, the pushes taking the 50
    windows in turn, twice; as Arrow batches and as JSON lines.
- **Source.** The replay source hands a run its batches shared, not copied, and a case's batches
  of one schema hold one schema `Arc`, as a source that keeps its schema sends them; each push is
  copied as the source hands it to `Emitter::batch`.
- **Engine.** `Engine::run` from the replay source into a sink that counts rows and drops them,
  within the four cores (2 runtime workers and a compute thread a core), a budget of 1 GiB, one
  commit. Every run checks every row arrives and no value is discarded.
- **Throughput.** Rows a second; the bench prints the bytes a run pushes, Arrow's logical bytes or
  JSON's text.
- **Machine.** An Intel Core Ultra X7 358H, the bench held to its four performance cores, CPUs
  0–3, governor `powersave` with energy preference `performance`; release profile.
- **Rounds.** Each figure is the median of three rounds' criterion point estimates, with their
  range, each round in a hold of the measurement lock, beside another tree's rounds of the same
  cases:
  - the four cases of 1 000 and 5 000 columns at `10669fa9`, on 2026-11-01, while a virtual
    machine and other work ran on the machine, each hold started once the one-minute load average
    was under 1.0: 0.92 to 0.99 over one minute and 1.18 to 2.81 over five;
  - `arrow/100` and `arrow/5000_keep_100` at `d14726a0` with the replay's batches handed over
    shared on one schema, as `fc25156ab` and `696381494` made the bench do, on 2026-11-01, the
    one-minute load average 0.72 to 1.01 at the runs' starts.

## Results

| Case | Commit | Rows a run | Time a run | Rows a second | MB a second |
|---|---|---|---|---|---|
| `arrow/1000` | `10669fa9` | 6 792 | 12.96 ms (12.79–13.23) | 524 k | 4 710 |
| `arrow/5000` | `10669fa9` | 1 328 | 62.19 ms (60.81–64.39) | 21.4 k | 980 |
| `json/1000` | `10669fa9` | 4 848 | 159.85 ms (159.13–165.69) | 30.3 k | 419 |
| `json/5000` | `10669fa9` | 912 | 700.30 ms (680.87–721.02) | 1.30 k | 96 |
| `arrow/100` | `d14726a0` | 1 494 | 1.556 ms (1.550–1.573) | 960 k | 844 |
| `arrow/5000_keep_100` | `d14726a0` | 1 494 | 3.710 ms (3.685–3.753) | 403 k | |

- **Columns, not bytes.** The same bytes take 4.8 times as long at 5 000 columns as at 1 000
  pushed as Arrow, and 4.4 times pushed as JSON.
- **The kept table** loads 41.9 % (41.3–42.7) of the 100-column table's rows a second: its run
  takes 2.4 times as long for the same rows.
- **Allocations.** `wide/arrow_1000`, the instruction gate's count of one run of `arrow/1000`
  ([instructions.md](instructions.md)), made 138 733 allocations at `10669fa9`, 20.4 a row, and
  129 976 849 instructions.

## Where the time goes

No profile has been taken of a run on code that does what main does. What follows rests on the
figures above and on what the engine does a column.

- **A flush's work grows with its columns.** Five times the columns in about the same bytes take
  4.4 to 4.8 times as long: each flush checks and converts its batches' schema, finds or makes its
  table's plan, measures its pieces, and lowers each column; each of these walks the columns.
- **Pushed as JSON**, rows are shredded first: a run of 67 MB of JSON text takes 12 times as long
  as a run of 61 MB of Arrow at 1 000 columns, and 11 times at 5 000.
- **The kept table** pays for its 5 000 columns in the source, where each push is copied as it is
  handed to `Emitter::batch` and projected to its 100 kept columns; what share of its 3.710 ms that
  is, against the engine's work on the 100 it keeps, is not measured.

## Limits and open questions

- **No figure is of main's head.** The cases of 1 000 and 5 000 columns ran at `10669fa9`, and the
  kept and 100-column tables at `d14726a0`, which do on this path what main does: every change
  above is in both. Main has since freed a unit's batches as the pieces cut from them go
  (`980f9b89e`), traced runs, attempts, reads, commits and calls, and run a stage at each write of
  a stream that includes or transforms columns, which these streams do not; none of it was timed
  here.
- **The cases of 1 000 and 5 000 columns ran on a shared machine,** a virtual machine and other
  work beside them, so their times carry more of the machine's noise than the quiet rounds of the
  kept and 100-column tables.
- **The sparse table has no figure on main's code.** Its last rounds ran before nothing was kept a
  column beside a unit (`257004c8b`), through a harness that copied each batch twice more a run
  than the bench does now and gave each batch a schema of its own.
- **No profile** of any case at main's code: how a run's time divides between converting schemas,
  finding plans, measuring pieces, filling nulls, lowering and shredding is not measured.
- **Allocations a row** are counted at main's code for `arrow/1000` alone.
- **Served.** `arrow/5000` also runs with both connectors spawned
  (`served/process/socket/both/wide/arrow/5000`); no round of it ran on code that does what main
  does on this path ([served.md](served.md)).

## Reproducing

Every case, timed, on CPUs 0–3:

```sh
just bench wide 0-3
```

Run it three times, each run started once the one-minute load average has held under 1.0; the
recipe records the load before and after and each CPU's governor, and does not wait. A filter runs
some of the cases, as criterion matches it:

```sh
just bench wide 0-3 keep
```

`just profiling wide` builds the bench with line tables and frame pointers for a profile
([profiling.md](profiling.md)); `just instructions` counts `wide/arrow_1000`.
