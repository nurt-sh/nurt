# JSON shredding throughput

How fast the engine turns JSON records into Arrow batches, on one core and on several, and where
its time goes. Every figure names the commit it was measured at.

## Abstract

The shredder is held to two bounds: on one core, at least four times the old engine on nested rows
of about 180 bytes; and for one stream within N ≤ 8 cores of one type, at least 0.7·N times one
core.

- **Against the old engine,** at `864cb1f2`: 618 MB/s against 128 MB/s on one core, 4.83 times
  [4.75–4.91], the median of two rounds.
- **On one core,** at `6365cc13`: 596 MiB/s on `nested`, 454–587 MiB/s on the other four common
  corpora, and 60–548 MiB/s on the cliff corpora.
- **On more cores,** at `6365cc13`: a stream of `nested` moves 593 MiB/s on one performance core
  and 1 699 MiB/s on four, 2.87 times; on the efficient cores 3.48 times one at four and 4.60
  times at eight, where the bound asks 5.6. The bound holds up to four cores of either kind and
  fails at eight efficient cores.

No figure is of main's head, and the comparison with the old engine is of a shredder whose nested
path later commits changed; [Limits and open questions](#limits-and-open-questions) says what
differs and what is open.

## The system under test

What the shredder does at main, as far as it bears on time. The decisions are in ADRs
[0007](../adr/0007-json-shredding.md), [0008](../adr/0008-lowering-plans.md) and
[0040](../adr/0040-shredding-bounded-and-exact.md); the code is in
[`nurt-engine/src/shred`](../../crates/nurt-engine/src/shred) and
[`nurt-engine/src/json`](../../crates/nurt-engine/src/json).

- **Chunks are the unit of work.** A flush's pushes are cut on the compute pool into chunks of
  `BatchPolicy::chunk_bytes`, 1 MiB by default, at the first record end past each chunk's bytes:
  JSON lines by jumping past those bytes, a JSON array by one scan of its structure that finds its
  top-level commas. Each chunk is a job of the pool, which has a thread a core, and becomes one
  batch, so a flush's chunks are both its parallelism and its batches. `Emitter::rows` pushes a
  row a line, cut as any JSON lines are.
- **One pass parses, observes and builds where a chunk fits.** The fast parse, sonic-rs's driven
  through serde seeds, puts each value straight into a column typed by what the chunk held so far.
  A column meeting another kind becomes `Json`: a column of scalars but floats renders what it took
  as JSON text and goes on building; any other stops building and only checks its later values'
  nesting. The chunks' shapes are joined in push order; a chunk whose columns fit the joined shape
  keeps them, and only one holding a column that stopped building, one the join made another kind,
  or `Json` over floats, objects or arrays is parsed again, exactly, and built against the joined
  shape. Optional keys cost no second parse.
- **Two parsers.** The fast parse reads an integer beyond 64 bits as the float nearest it, keeps no
  float's text, and reads an exponent of more than four digits as its first four. Scans of a
  record's text confirm what it read where it may have rounded: a whole float of 2⁶³ or more, a
  zero where the record may hold an exponent, and a float in a record of 512 bytes or more. A
  record they do not confirm is parsed again by the exact parse, the engine's own reader
  (`json::Reader`) walked a token at a time, which keeps every number's text. Parsing every chunk
  exactly, through that reader or through jiter 0.17.0, was measured at `05c69b59` and ran slower
  on every corpus but `big_numbers`, so both parsers stay.
- **Metered.** Builders are charged what they are made with and grow by, within twice the chunk's
  text; a chunk whose builders would pass that is read again observing kinds and counts, and what
  its batch takes beyond the push's admission is reserved before it is built (ADR 0040). A value
  under an excluded top-level key is parsed and its nesting checked, but neither observed nor
  built. The remaining stack is checked at every level of nesting (`stacker::maybe_grow`).
- **Jobs of a fixed size.** Sizing a flush's jobs by its rows, the cores and a limit was measured at
  `257004c8`: larger jobs loaded wide JSON faster, but left one partition of 200-column records on
  eight cores fewer jobs and ran it slower, and gained `shred_cores/8` less than the 1.3 times
  asked of them, so the 1 MiB job stays.
- **No `arrow-json` fast path.** On flat JSON of a known schema the shredder is faster than
  `arrow-json`'s decoder, which needs the schema up front, so the engine keeps one shredder
  (ADR 0008).
- **Build.** The release profile: fat LTO and one codegen unit, which benches inherit. Cargo
  applies only the root package's profiles, so an embedder sets the same in its own
  `[profile.release]`; [Build profile](#build-profile) gives what Cargo's defaults cost. The target
  is the default, x86-64: a build for x86-64-v3, measured at `1a0c4cc56`, was 3–13 % faster on 15
  of 16 benchmarks and 5 % slower on `int_arrays`, and would exclude CPUs older than Haswell.

## Method

- **Corpora.** The bench generates each corpus from a fixed seed, 32 MiB cut into 8 MiB pushes at
  line ends, and shreds it in 1 MiB chunks; throughput counts the corpus's JSON bytes:
  - `nested`: rows of about 180 bytes holding an object two levels deep;
  - `sparse`: `nested`, with one row in ten thousand carrying an optional key after its name;
  - `flat_narrow`: three narrow columns;
  - `wide_200`: 200 columns, integers and short strings by turns;
  - `string_heavy`: long strings with escapes;
  - `with_arrays`: `nested` with up to three orders of a few tags each, for normalizing;
  - the cliff corpora of the `shred_cliffs` group, each meeting a path the shredder takes for some
    data alone: `array_form` (`nested` rows as the elements of one JSON array a push);
    `drift_json` (a column of integers that is an object holding a float in one row of four
    thousand); `drift_scalar` (the same column, a string in one row of four thousand);
    `int_arrays` (an id and sixty-four one-digit integers a row); `big_numbers` (integers beyond
    64 bits, beyond a decimal's 38 digits and floats beyond 2⁶³); `pretty` (`nested` rows printed
    over several lines each, as the elements of one JSON array a push). The bench prints the
    passes each makes: chunks parsed, tripped (past twice their text), observed, rebuilt and read
    exactly.
- **Groups.** `shred` shreds the five common corpora on one core, and a file named by
  `NURT_SHRED_CORPUS` as one more; `shred_cliffs` the cliff corpora; `shred_cores/N` shreds
  `nested` with a pool of N threads, each 8 MiB push a call shredded alone as a partition shreds
  one, beside a runtime of one worker, which only waits; `json_check` checks a column of 100 000
  JSON values as an Arrow push's is checked, `plain` without escapes and `escaped` the
  string-heavy corpus's; `fast_path` times the shredder and `arrow-json`'s decoder, given the
  schema, on the flat corpora; `normalize` shreds `with_arrays` alone and normalized, keyed and
  keyless. One-core groups run on the calling thread.
- **Cores.** `shred_cores` runs N = 1, 2, 4… up to the cores the bench is pinned to, of one type,
  since this machine mixes them. The bound compares N cores with one.
- **Timing.** Criterion, 10 samples a benchmark; a round's figure is its point estimate, in MiB/s
  but where MB/s is named.
- **Allocations.** The `allocations` bench, whose global allocator is `stats_alloc`'s counting
  system allocator, runs each one-core workload once and prints its allocations, reallocations
  and bytes requested, a row and a batch of what it shredded. The timed bench keeps the system
  allocator.
- **Instructions.** Callgrind's inclusive count of `nurt_engine::bench::shred` over one pass of
  `nested` in criterion's test mode (`--test '^shred/nested$'`).
- **Profiles.** `just profiling shred` builds the bench with line tables and frame pointers;
  [profiling.md](profiling.md) holds the recipes.
- **Old engine.** `rdlt.old` at `0249668f`, through its production shred path
  `rdlt_engine::fuzzing::bench_shred_bytes`, over 8 MiB pushes cut at line ends, built with fat
  LTO and one codegen unit by its own toolchain, 1.96.0. Its corpus is 200 000 `nested` rows
  (36.2 MB) written by the script in [Reproducing](#reproducing), which this engine shreds as
  `shred/file`, named by `NURT_SHRED_CORPUS`; the two ran alternately on core 0. The old engine's
  figure is the best of five passes in MB/s; this engine's is criterion's point estimate,
  converted from MiB/s.
- **Machine.** An Intel Core Ultra X7 358H (4 performance, 8 efficient and 4 low-power cores) on
  mains power, platform profile `performance`, governor `powersave`, energy preference
  `performance`, turbo on; Rust 1.98.1, release profile.
- **Running.** `just bench shred <cores> <filter>` pins the cores with `taskset` and records the
  commit, the load average, each core's governor and energy preference, the allocations, and
  `perf stat`'s instructions a cycle of each benchmark.
- **Rounds.**
  - `864cb1f2`, 2026-10-10: two rounds, interleaved with the passthrough bench in opposite orders,
    each started at a one-minute load average of at most 1.0 with its cores idle (0.21 to 1.00).
    Each figure is the median of the two, their range in brackets; each round of every engine
    figure lies within 3 % of the median. A third round ran under other load and is left out.
  - `1a0c4cc56`, 2026-10-12, a commit outside main that landed as `8aa740251`, on core 0: two
    rounds of `json_check`, started at one-minute load averages of 2.81 and 2.52. Each figure is
    the median of every run, with the runs' range in brackets.
  - `6365cc13`, 2026-10-25 and -26: three rounds of the one-core, `shred_cores` and cliff groups,
    interleaved with the other benches' rounds of the campaign that took them
    ([campaign.md](campaign.md)), each started once no other build ran, at one-minute load
    averages of 1.84, 2.02 and 2.54. Each figure is the median of the three, the range in
    brackets. The tree is `6365cc13` with the served bench's readings added, which change no
    engine code.

## Results

### Against the old engine

`864cb1f2`, core 0, the 200 000-row corpus:

| Corpus, one core | Old engine | This engine | Ratio | Bound |
|---|---|---|---|---|
| 200 000 `nested` rows | 128 MB/s | 618 MB/s | 4.83× [4.75–4.91] | ≥ 4×, met at `864cb1f2` |

### One core

`6365cc13`, core 0:

| Corpus | Throughput |
|---|---|
| `nested` | 596 MiB/s [589–605] |
| `sparse` | 587 MiB/s [572–587] |
| `flat_narrow` | 469 MiB/s [461–469] |
| `wide_200` | 454 MiB/s [448–460] |
| `string_heavy` | 548 MiB/s [547–558] |

### More cores

`6365cc13`: `shred_cores` on the performance cores (`0-3`) and on the efficient ones (`4-11`), the
pool for N having N threads beside the one runtime worker.

| Cores | N | tokio workers + compute threads | Throughput | Against N = 1 | Bound |
|---|---|---|---|---|---|
| performance (`0-3`) | 1 | 1 + 1 | 593 MiB/s [565–597] | 1 | |
| performance (`0-3`) | 2 | 1 + 2 | 1 068 MiB/s [1 058–1 069] | 1.80× | ≥ 1.4×, met |
| performance (`0-3`) | 4 | 1 + 4 | 1 699 MiB/s [1 495–1 733] | 2.87× | ≥ 2.8×, met |
| efficient (`4-11`) | 1 | 1 + 1 | 461 MiB/s [456–463] | 1 | |
| efficient (`4-11`) | 2 | 1 + 2 | 898 MiB/s [891–903] | 1.95× | ≥ 1.4×, met |
| efficient (`4-11`) | 4 | 1 + 4 | 1 605 MiB/s [1 605–1 609] | 3.48× | ≥ 2.8×, met |
| efficient (`4-11`) | 8 | 1 + 8 | 2 120 MiB/s [2 066–2 145] | 4.60× | ≥ 5.6×, not met |

The bound of 0.7·N holds up to four cores of either kind; at eight efficient cores it asks 5.6×,
which the pool does not reach. Each 8 MiB push is eight jobs of 1 MiB, one a thread at eight.

### Cliffs

`6365cc13`, core 0. The pass counts are the same in every round, over 32 MiB in 1 MiB chunks.

| Corpus | Throughput | Parsed | Tripped | Observed | Rebuilt | Exact |
|---|---|---|---|---|---|---|
| `array_form` | 353 MiB/s [351–367] | 32 | 0 | 0 | 0 | 0 |
| `drift_json` | 194 MiB/s [188–206] | 32 | 0 | 0 | 32 | 32 |
| `drift_scalar` | 548 MiB/s [533–553] | 32 | 0 | 0 | 0 | 0 |
| `int_arrays` | 60 MiB/s [59–62] | 32 | 32 | 32 | 32 | 0 |
| `big_numbers` | 232 MiB/s [229–234] | 64 | 0 | 0 | 0 | 32 |
| `pretty` | 366 MiB/s [353–373] | 32 | 0 | 0 | 0 | 0 |

- **`drift_json` parses every chunk twice.** Its column of integers holds an object with a float
  in one row of four thousand, which every 1 MiB chunk meets: the column stops building there, and
  each chunk is parsed again, exactly, against the joined shape. It runs at 0.33 of `nested`'s
  throughput.
- **`drift_scalar` rebuilds nothing.** Its column of scalars renders what it took as JSON text,
  and runs at 0.92 of `nested`'s.
- **`int_arrays` trips every chunk.** Sixty-four one-digit integers a row take builders past twice
  their text, so each chunk is read again observing, then built: three passes a chunk.
- **`big_numbers` parses each chunk twice**, fast and then exactly: the scans confirm none of its
  records, each holding numbers the fast parse rounds.

### Columns of JSON

`1a0c4cc56`, core 0. The `json/check` case of the `allocations` bench, 8 192 escaped values,
allocates twice a call.

| Column | Throughput |
|---|---|
| `json_check/plain` | 635 MiB/s [631–639] |
| `json_check/escaped` | 957 MiB/s [942–971] |

### The `arrow-json` fast path

`864cb1f2`, core 0, the flat corpora. The `arrow-json` column times arrow-json's own decoder, given
the schema, as a comparison.

| Corpus | Shredder | `arrow-json`, a comparison |
|---|---|---|
| `flat_narrow` | 449 MiB/s [447–450] | 430 MiB/s [427–434] |
| `wide_200` | 486 MiB/s [484–488] | 260 MiB/s [251–269] |

The shredder is faster on both, and needs no schema.

### Allocations

`864cb1f2`, one run of each one-core group at full size; the counts were the same in every round.

| Group | Allocations a row | Reallocations a row | Bytes a row | Allocations a batch | Bytes a batch |
|---|---|---|---|---|---|
| `shred/nested` | 0.024 | 0.001 | 115 | 140.656 | 665521 |
| `shred/sparse` | 0.026 | 0.001 | 121 | 148.500 | 702870 |
| `shred/flat_narrow` | 0.001 | 0.000 | 16 | 27.781 | 335176 |
| `shred/wide_200` | 3.538 | 0.077 | 2390 | 1386.969 | 936829 |
| `shred/string_heavy` | 1.007 | 4.901 | 616 | 4772.531 | 2919291 |

### Build profile

`864cb1f2`, core 0, in the rounds above. Cargo's defaults (thin local LTO, sixteen codegen units),
which an embedder gets without a profile of its own, built in a target directory of their own,
shred `nested` 23.5 % slower than the release profile:

| Build | `nested` | `wide_200` | `string_heavy` | Instructions a pass of the 32 MiB `nested` |
|---|---|---|---|---|
| Release profile (`lto = "fat"`, `codegen-units = 1`) | 603 MiB/s | 486 MiB/s | 584 MiB/s | 1 302 867 923 |
| Cargo's release defaults | 461 MiB/s | 397 MiB/s | 506 MiB/s | 1 555 860 022 |

## Where the time goes

### One core

A per-function profile of five corpora at `6365cc13`: `just profiling shred`,
`perf record -e cpu_core/cycles/u -F 999` over ten seconds of `--profile-time` on core `0`, about
11 000 samples each; each function's own samples, grouped. The fast parse is the shredder's visit
over sonic-rs's deserializer and sonic-rs's own parser; the exact parse is `json::Reader` and the
token walk over it.

| Corpus | Fast parse | Exact parse | Building columns | libc: copies, compares, allocation | UTF-8 checks and scans | Big numbers | Other |
|---|---|---|---|---|---|---|---|
| `nested` | 58.6 % | 0 | 9.5 % | 7.6 % | 9.3 % | 0 | 6.1 % |
| `wide_200` | 54.4 % | 0 | 11.2 % | 16.9 % | 3.6 % | 0 | 5.2 % |
| `string_heavy` | 46.6 % | 0 | 1.7 % | 23.4 % | 9.9 % | 0 | 10.4 % |
| `drift_json` | 20.9 % | 38.9 % | 6.0 % | 8.6 % | 6.9 % | 0 | 11.5 % |
| `big_numbers` | 1.7 % | 60.7 % | 1.9 % | 4.3 % | 3.3 % | 12.9 % | 6.5 % |

- **The fast parse is most of a common corpus's time**: 47–59 % of the samples, building the
  columns 2–11 %.
- **Escapes cost the copies.** In `string_heavy`, sonic-rs's escaped-string parse takes 35.3 %
  alone, and libc's copies 23.4 %.
- **A cliff is its exact parse.** In `drift_json` every chunk is parsed fast first and again
  exactly; `big_numbers` parses exactly throughout, Arrow's big-integer parse 12.9 % of it.

Functions under 0.5 % of a profile's samples are left out, so a row sums to under 100 %.

### The meter and the stack check

- **The meter** takes 1.1 % of a frame-pointer profile of `nested` on core 0 at `864cb1f2`
  (`just profiling shred`, 10 526 samples of user cycles), counting the samples with a frame of
  `shred::meter` in their stack. Dense data stays within its allowance and parses once.
- **The stack check** is `stacker::remaining_stack` and `rust_psm_stack_pointer`, as
  `stacker::maybe_grow` and `visit::nest` are inlined: at `1a0c4cc56`, 0.46 % of the instructions
  of the `shred/nested` case, 0.52 % of `shred/with_arrays` and 0.22 % of `shred/array_form`.

## Limits and open questions

- **No figure is of main's head.** The one-core, more-core and cliff figures are of `6365cc13`.
  Main's shredder differs from it in three commits on its path: `dcfd41bb9` parses an excluded
  key's value without observing or building it, a path a stream that excludes nothing does not
  take; `2ea7239d9` notes each float the fast parse reads, and scans a record of 512 bytes or more
  that holds one for a long exponent, which no record of these corpora is; and `279484694` gives
  back the columns below a column turned JSON to the meter. Main also takes Arrow 59.3.2 where
  `6365cc13` took 59.3.0. None of it has been timed.
- **The old engine has run beside one tree.** The comparison, the fast path, the allocations, the
  build profile and the meter's share are of `864cb1f2`, whose nested path later commits changed:
  pushes cut without walking their records, strings checked in place, floats canonicalised from
  their shortest text, the exact parse walked a token at a time. Whether main holds the bound of
  four times the old engine has not been measured beside it.
- **The eight-core bound fails.** At eight efficient cores a stream of `nested` reaches 4.60 times
  one core against the 5.6 the bound asks. What holds it there, with each push eight jobs for
  eight threads, is not profiled.
- **Normalizing is not measured here at main.** The `normalize` group's figures were of a tree
  before a normalized stream kept its parts' schemas for batches of one schema (`cd9259560`) and
  before arrays took a table of their own under each parent (`9be98443d`), so none is given.
  [normalized.md](normalized.md) measures normalized writes end to end.
- **One profile a corpus.** The per-function profile covers five corpora on one core; no profile
  of the efficient cores, of `shred_cores` or of the other cliffs has been taken.
- **Columns of JSON** are of `1a0c4cc56`, whose check reads values as main's does; main's reader
  differs in its error codes alone on that path.

## Reproducing

Every group, timed, on one performance core, then `shred_cores` on each kind of core:

```sh
just bench shred 0
just bench shred 0-3 shred_cores
just bench shred 4-11 shred_cores
```

Run each in its own round, started once the one-minute load average has fallen under 1.0; the
recipe records the load before and after, each CPU's governor, the allocations and `perf stat`'s
instructions a cycle, and writes the record to `target/bench/shred-<commit>.txt`. The instructions
of a `nested` pass are callgrind's count of `nurt_engine::bench::shred` under
`--test '^shred/nested$'`, which in test mode shreds 4 MiB of each corpus rather than 32.

The comparison with the old engine: its corpus is written by this script, deterministic, as
`gen.py 200000 nested.jsonl`:

```python
"""Nested JSON lines rows of about 180 bytes, deterministic: gen.py ROWS OUT."""
import json, random, sys
random.seed(7)
n, out = int(sys.argv[1]), sys.argv[2]
cities = ["Warsaw", "Krakow", "Gdansk", "Wroclaw", "Poznan"]
with open(out, "w") as f:
    for i in range(n):
        row = {"id": i, "name": f"user-{i:07d}", "score": round(random.random() * 1000, 2),
               "active": i % 3 == 0, "created_at": f"2026-09-{1 + i % 28:02d}T12:{i % 60:02d}:00Z",
               "profile": {"city": random.choice(cities), "zip": f"{random.randint(10000, 99999)}",
                           "geo": {"lat": round(random.uniform(49, 55), 5), "lon": round(random.uniform(14, 24), 5)}}}
        f.write(json.dumps(row, separators=(",", ":")) + "\n")
```

This engine shreds it as `shred/file`, one more corpus of the `shred` group:

```sh
NURT_SHRED_CORPUS="$PWD/nested.jsonl" just bench shred 0 '^shred/file$'
```

The old engine's harness is a binary crate with
`rdlt-engine = { path = "<rdlt.old>/crates/rdlt-engine" }`, `rdlt.old`'s `Cargo.lock`, a
`rust-toolchain.toml` naming 1.96.0 and `[profile.release] lto = "fat"`, `codegen-units = 1`, run
as `taskset -c 0 <harness> nested.jsonl` alternately with this engine's bench:

```rust
use std::time::Instant;

fn main() {
    let path = std::env::args().nth(1).expect("corpus path");
    let bytes = std::fs::read(&path).expect("corpus");
    let mut pushes = Vec::new();
    let mut start = 0;
    while start < bytes.len() {
        let mut end = (start + 8 * 1024 * 1024).min(bytes.len());
        while end < bytes.len() && bytes[end - 1] != b'\n' {
            end += 1;
        }
        pushes.push(&bytes[start..end]);
        start = end;
    }
    let mut best = f64::MAX;
    for _ in 0..5 {
        let began = Instant::now();
        for push in &pushes {
            rdlt_engine::fuzzing::bench_shred_bytes(push);
        }
        best = best.min(began.elapsed().as_secs_f64());
    }
    let mb = bytes.len() as f64 / 1e6;
    println!("old engine: {:.1} MB/s", mb / best);
}
```
