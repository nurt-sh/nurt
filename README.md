<div align="center">

# nurt

**A Rust library and command line that load data from sources into destinations exactly once.**

[![CI](https://img.shields.io/github/actions/workflow/status/nurt-sh/nurt/ci.yml?branch=main&label=CI&logo=githubactions&logoColor=white)](https://github.com/nurt-sh/nurt/actions/workflows/ci.yml?query=branch%3Amain)
[![Nightly](https://img.shields.io/github/actions/workflow/status/nurt-sh/nurt/nightly.yml?branch=main&label=nightly&logo=githubactions&logoColor=white)](https://github.com/nurt-sh/nurt/actions/workflows/nightly.yml?query=branch%3Amain)
[![Licence](https://img.shields.io/github/license/nurt-sh/nurt)](LICENSE)
[![Rust 1.98+](https://img.shields.io/badge/rust-1.98%2B-orange?logo=rust)](Cargo.toml)
[![Platforms](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-lightgrey)](#status-and-limits)
[![Status](https://img.shields.io/badge/status-pre--release-orange)](#status-and-limits)
[![Commit activity](https://img.shields.io/github/commit-activity/m/nurt-sh/nurt)](https://github.com/nurt-sh/nurt/commits/main)

[![Simulation](https://img.shields.io/badge/simulation-deterministic-6f42c1)](#testing-and-verification)
[![Kani](https://img.shields.io/badge/proofs-Kani-6f42c1)](#testing-and-verification)
[![Quint](https://img.shields.io/badge/specs-Quint%20%2B%20TLC-6f42c1)](specs)
[![Fuzzing](https://img.shields.io/badge/fuzzing-cargo--fuzz-6f42c1)](fuzz/fuzz_targets)
[![Mutation testing](https://img.shields.io/badge/mutation%20testing-cargo--mutants-6f42c1)](docs/adr/0003-mutation-testing-before-push.md)
[![Coverage limit](https://img.shields.io/badge/coverage%20limit-97%25%20of%20lines-6f42c1)](#testing-and-verification)
[![unsafe](https://img.shields.io/badge/unsafe-one%20audited%20crate-6f42c1)](docs/adr/0048-supply-chain-and-ci.md)

[Quick start](#quick-start) ·
[Python](#python) ·
[Examples](#examples) ·
[Embedding](#embedding-nurt) ·
[Connectors](#writing-a-connector) ·
[Certification](#certifying-a-connector) ·
[Placement](#placing-connectors) ·
[Exactly-once](#exactly-once-delivery) ·
[Testing](#testing-and-verification) ·
[Performance](#performance) ·
[Status](#status-and-limits) ·
[Security](#security)

</div>

A pipeline is described once, in Rust or in a YAML document, and run from a program or from the
`nurt` command line with the same checks, errors and events. A source marks resumable positions
in its data, called checkpoints. The engine commits the rows before a checkpoint together with
that position, in one transaction of the destination's. Each row therefore lands once through
crashes, retries and concurrent runs, and nurt keeps no store of its own beside the destination.
The guarantee holds for connectors that keep the connector contract, which certification checks.

nurt evolves each table's schema as data arrives, loads nested data and change streams, and holds
every value exactly. A value its column cannot hold is refused with a typed error, or dropped or
nulled and counted, as the schema policy says. Connectors are the code that reads a source or
writes a destination, and the program that embeds nurt, or the command line, is their host. The
host places each connector in the host's own process (compiled in and trusted), in a separate
process (sandboxed on Linux, or trusted), or on another machine over mutual TLS. nurt is the core
of the Nurt data platform.

> [!WARNING]
> nurt is pre-release: no crate is published, and the project makes no promise of API
> compatibility. Its hardening against hostile connectors is not complete, so run only connectors
> you trust; [SECURITY.md](SECURITY.md) states what is in place.
> [Status and limits](#status-and-limits) lists what is here and what is not.

## Capabilities

Checkpoint, segment, commit, receipt, epoch, staging and writer each mean one thing here, as the
[vocabulary in CONTRIBUTING.md](CONTRIBUTING.md#vocabulary) defines them.

| Capability | Behaviour | Checked by |
|---|---|---|
| Exactly-once delivery | A commit publishes the rows sealed by checkpoints together with the state they imply, such as cursors and schemas, in one destination transaction. Each open of the destination starts a new epoch, which fences every older session of the pipeline, so a stale attempt cannot commit. | The simulation's oracle, which compares what the destination holds with a model; the Quint spec [`exactly_once.qnt`](specs/exactly_once.qnt); Kani proofs of `nurt_connector::answer`, the commit answer destinations share; crash tests of real processes |
| Four write modes | `Append`, `Replace`, `Merge` by key, and `History`, which keeps every version of each key (a type 2 slowly changing dimension, SCD2). `Replace` loads the stream into a hidden new generation of the table and swaps it in once the stream is fully read. | Certification clauses D-REPLACE, D-MERGE and D-HIST |
| Schema management | Each table's schema, and the map from each source column to its destination name, persist in state. A policy (evolve, freeze, discard the row or discard the value) applies per pipeline, stream or column. | The simulation, which draws every policy at every level |
| Nested data | Kept native, stored as JSON, or normalized into child tables whose rows carry their parent's and their top-level row's ids. A struct's fields are in name order, natively and as JSON, whatever order they arrive in. A merge replaces a top-level row's child rows in the same commit. | Differential tests against a reference normalizer, and clause D-CHILDREN |
| Change streams | A snapshot, then inserts, updates, partial updates, deletes and truncates, merged by key: a change applies only when its sequence is greater than the stored row's. Deletes are hard, soft or ignored. | The simulation's change oracle, and clauses D-DELETE, D-PARTIAL and D-TRUNCATE |
| Continuous runs | A run can follow its source until stopped or for a set time, planning its streams again as partitions come and go | Clause S-PARTITION and the simulation's streaming seeds |
| Exact values | Every logical type in every Arrow encoding converts to its column without loss, as text or JSON where the destination lacks the type. A value its column cannot hold fails its batch with a typed error, or is dropped or nulled and counted, as the schema policy says. JSON integers load exactly at any width. | Differential tests of every type and encoding, and fuzzing |
| Bounded memory | A memory budget in fixed shares that the engine never reserves past. The heap stays within 1.2 times the budget plus 32 MiB. What the budget does not reserve comes on top: the push or frame each read holds before it is admitted, and what remote calls hold in transport. | Kani proofs of the budget's arithmetic, property tests of its ledger, and a nightly check of resident memory |
| Confined connectors | Every frame is checked against limits before it is decoded. What a connector says beside its data (its catalog, plans, cursors, receipts and errors) is bounded and checked before the engine uses it. Every call but a started read has a deadline, and resolved secrets are scrubbed from a connector's errors and output. | Fuzzing of wire messages and Arrow frames, Kani proofs of credit and handshake limits, and the simulation's connectors that break the protocol |

## Status and limits

The engine core, the connector contract and SDK, the wire protocol, placement, secrets and
certification are in place, with the [reference connectors](#reference-connectors). These are not
here yet:

- A published crate or wheel. A project depends on the repository, as the
  [quick start](#quick-start) shows.
- Connectors beyond the reference ones, and `sqlgen` dialects beyond SQLite.
- Windows. `nurt-host`, `nurt-certify`, a connector binary built on `nurt_connector::serve` and the
  reference connectors need a Unix, and CI tests Linux and macOS. The sandbox and the hashing of
  connector binaries are Linux only, so on macOS a local connector runs only as a trusted binary;
  run untrusted connectors there remotely.

[Behaviour to know](#behaviour-to-know) lists what to know before loading real data.

## Quick start

You need Rust 1.98 or newer and a C compiler, which nurt's dependencies use to build C and assembly
from source: the TLS library's cryptography, SQLite, BLAKE3's SIMD code and stacker's stack
switching. nurt builds on Linux and macOS.

### From the command line

No crate is published yet, so install the `nurt` binary and the reference connectors from the
repository. The last three commands build the connectors in a directory of their own and install
each in the directory `nurt` looks in by default, `$XDG_DATA_HOME/nurt/connectors`
(`~/.local/share/nurt/connectors` where it is unset), and run again as they are to update them:

```sh
cargo install --locked --git https://github.com/nurt-sh/nurt nurt-cli
built="$(mktemp -d)"
cargo install --locked --git https://github.com/nurt-sh/nurt nurt-connector-reference \
    --bins --features test-connectors --root "$built"
for connector in "$built"/bin/nurt-connector-*; do nurt connector install "$connector"; done
```

`nurt connector install` places a binary by its name, `nurt-connector-<name>`, which is how the
host finds a connector, without running it. It makes the connector directory, and each directory
on the way to it, its user's alone, so whatever the shell's `umask`, the host accepts it, and it
replaces a binary already there in one step. It prints where the binary lies and its SHA-256,
which a document's `digest` can require.

`nurt init` writes a starter document, `nurt.yaml`, that loads the seeded rows of the reference
generator into a SQLite file beside it. `nurt check` does everything a run does before moving
data: it reads the document, places both connectors and checks them. `nurt run` then loads the
rows. Local connectors run in the sandbox, which lets a pipeline write only where its operator
allows, so `--allow-write` names the new directory the document is written in:

```sh
mkdir starter && cd starter
nurt init
nurt check nurt.yaml --allow-write "$PWD"
nurt run nurt.yaml --allow-write "$PWD"
```

On macOS, which has no sandbox, or where bubblewrap is not installed, pass `--trust-binaries`
instead of `--allow-write`, which runs the connectors with your own access. `nurt run` exits 0 once
every row is committed; [docs/cli.md](docs/cli.md) has the exit codes, `--output json`, and every
other verb.

### From Rust

The same pipeline from a program: add the facade and the reference connectors from the repository,
and tokio:

```sh
cargo new nurt-demo && cd nurt-demo
cargo add --git https://github.com/nurt-sh/nurt nurt nurt-connector-reference
cargo add tokio --features macros,rt-multi-thread
```

These dependencies follow `main`, whose API changes without notice. Adding `--rev <commit>` to the
`cargo add --git` line holds a project to one commit, and `Cargo.lock` records the commit either
way. A project held to one commit gives every later nurt crate the same `--rev`: Cargo builds a
crate held to a commit and one that follows `main` as two crates, whose types do not match.

Replace `src/main.rs` with a pipeline that loads `LogSource`, seeded offset logs like a message
queue's, into SQLite. It is [`examples/rust/quickstart`](examples/rust/quickstart), which a test
runs:

```rust
#![forbid(unsafe_code)]
//! nurt's quick start: seeded offset logs loaded into SQLite, exactly once.

use nurt::{Connector, Host, Pipeline, ReadMode, Side, Stream};
use nurt_connector_reference::{LogSource, SqliteDestination};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let database = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "demo.db".to_owned());
    // Compiled in and trusted: both connectors run in this process.
    let host = Host::new()
        .source::<LogSource>()
        .destination::<SqliteDestination>();
    // Two partitions of 500 seeded messages each, read up to their heads.
    let source = Side::new(Connector::new("sh.nurt.log")).config(nurt::json!({
        "seed": 7,
        "streams": [{ "name": "events", "partitions": 2, "messages": 500, "bounded": true }]
    }));
    let destination =
        Side::new(Connector::new("sh.nurt.sqlite")).config(nurt::json!({ "path": database }));
    // One stream, read incrementally: each run starts where the last committed one ended.
    let pipeline = Pipeline::builder("events-demo", source, destination)
        .stream(Stream::new("events").read(ReadMode::Incremental))
        .build(&host)
        .await?;
    let outcome = pipeline.start().await;
    if let Some(error) = outcome.error {
        return Err(error.into());
    }
    println!(
        "{:?}: committed {} rows",
        outcome.report.status, outcome.report.rows
    );
    Ok(())
}
```

Run it twice. The first run builds nurt and its dependencies, which `-q` keeps quiet:

```console
$ cargo run -q -- demo.db
Succeeded: committed 1000 rows
$ cargo run -q -- demo.db
Succeeded: committed 0 rows
```

The second run commits nothing: each partition resumes from the cursor the first run committed
into `demo.db` in the same transaction as its rows. With the `sqlite3` command-line tool,
`sqlite3 demo.db .tables` shows the `events` table beside the destination's bookkeeping, the
`_nurt_*` tables.

## Python

The `nurt` Python package runs the same pipelines from Python, with the same words, checks,
errors and events, and runs Python functions inside the engine as sources and transforms. Python
connectors are written on the Rust SDK and certified in pytest. It needs CPython 3.11 or newer,
or free-threaded CPython 3.14, on Linux or macOS ([ADR 0055](docs/adr/0055-python.md)).

No wheel is published yet. `pip` builds one from the repository, with the Rust toolchain and C
compiler the [quick start](#quick-start) names:

```sh
pip install "nurt @ git+https://github.com/nurt-sh/nurt"
```

[`examples/python/quickstart`](examples/python/quickstart), which a test runs, loads a Python
function's rows into SQLite through the reference SQLite connector, installed as [From the command
line](#from-the-command-line) shows. `@nurt.connector.stream` makes a function a stream, as it makes
a connector class's method one: it yields rows, as dicts or lists of them, Arrow batches or anything
that exports Arrow, and checkpoints, each the cursor a run resumes from once the rows before it are
committed. A pipeline reads its stream functions in process, as the streams of one source,
`sh.nurt.functions`; moved into a `@source` class, a function takes `self`, as its
`partitions=`, `plan=` and `committed=` callables then do too. How a stream's rows land is the
pipeline's to say, as for any source: `nurt.stream("users", write=nurt.merge("id"))`. A stream that
declares no partitions reads one that never ends, as a Rust source's does, and so does a
`Partition(id, unbounded=True)` a stream declares: read `full`, everything it yields lands; read
incrementally, what it yields up to its last checkpoint lands, and the next run reads the rest again
from there, so its read ends on `yield checkpoint(cursor)`, and one that yields rows and no
checkpoint after any fails `checkpoint_missing`, since none of them could land. Any other partition
a stream declares ends: a read that ends on rows finishes it, and one that ends on a checkpoint
leaves it there.

```python
"""nurt's Python quick start: a Python function's rows into SQLite, exactly once."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from pathlib import Path

import nurt
from nurt.connector import Cursor, checkpoint, stream


class Since(Cursor):
    """Where `users` resumes: the last page committed."""

    after: int = -1


@stream(primary_key="id", cursor=Since)
def users(since: Since) -> Iterator[object]:
    """Three pages of ten users, each followed by the checkpoint after it."""
    for page in range(since.after + 1, 3):
        yield [{"id": page * 10 + n, "name": f"user {page * 10 + n}"} for n in range(10)]
        yield checkpoint(Since(after=page))


def main(connectors: Path, data: Path) -> nurt.Outcome:
    """Loads `users` into `users.db` in `data`, with the SQLite connector in `connectors`."""
    # Sandboxed on Linux, where the connector may write in `data` alone; macOS has no sandbox.
    host = nurt.Host(
        connectors=connectors, allow_write=data, trust_binaries=sys.platform == "darwin"
    )
    sqlite = nurt.Connector(
        "sh.nurt.sqlite",
        config={"path": str(data / "users.db")},
        access=nurt.Access(write=data),
    )
    merged = nurt.stream("users", write=nurt.merge("id"))
    pipeline = nurt.pipeline("users", source=users, destination=sqlite, streams=[merged])
    return pipeline.build(host).run()


if __name__ == "__main__":
    outcome = main(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
    print(f"{outcome.report.status.value}: committed {outcome.report.rows} rows")
```

Run it twice from the repository's root, with the connectors' directory and a directory for the
database:

```console
$ python examples/python/quickstart/main.py "${XDG_DATA_HOME:-$HOME/.local/share}/nurt/connectors" .
succeeded: committed 30 rows
$ python examples/python/quickstart/main.py "${XDG_DATA_HOME:-$HOME/.local/share}/nurt/connectors" .
succeeded: committed 0 rows
```

The second run commits nothing: `users` resumes from the cursor the first run committed with its
rows. On Linux without bubblewrap the build raises `nurt.ConfigError` coded `sandbox_missing`, and
where bubblewrap cannot make a sandbox it is coded `sandbox_unavailable`, as on Ubuntu 24.04, whose
AppArmor lets a program make an unprivileged user namespace only where a profile names it
([`.github/sandbox.sh`](.github/sandbox.sh) adds one for bubblewrap). Install bubblewrap, allow it
the namespace, or pass `trust_binaries=True` to run the connector with your own access.

**Transforms.** `@nurt.transform()` makes a function from a pyarrow `RecordBatch` to a batch a
transform, and `@nurt.filter()` makes one that answers which rows to keep, as a boolean array.
`passes=` names the output columns a transform passes on as they arrived, each the input column
of its name or, given as a mapping, the one it names, as Rust's `Transform::passes` declares
them: on a change stream a delete or a truncate keeps its values only in those, the keys and the
change time, and a filter passes every column. A column it names lands as that input column
whatever the function returns for it, and it names the stream's keys and change time, each as
itself, or the stream is refused, coded `transform_invalid`.
`nurt.stream("users", transform=[...])` runs them in order, on the engine's compute pool. A
document names a transform its host registered with `host.transform("name", function)` as
`{"code": "name"}`, and `nurt.testing.certify_transform` runs the transform clauses against one,
told a stream's `keys=` and `change_time=`, which `T-KEYS` holds it to pass on as they arrived.

**Connectors.** `nurt.connector` writes a connector as a class, in the Rust SDK's words.
Barriers, credit, limits, deadlines, fencing and commits are the Rust SDK's, beneath it. Each
method, and each function a stream is given, is a plain function nurt calls on a thread of its
own, where it may block; a stream's read alone may be async, as an async generator. One that
answers anything but what its docs state, a coroutine, a generator where no iterable is stated,
or `False` where `None` is, fails the call, naming the method.

- **Sources.** `@source` takes its configuration, a pydantic model in which a credential is a
  `Secret`, which the class's `__init__` takes, with a `ConnectContext` where it names `context`.
  Its `@stream` methods yield rows and checkpoints. `cursor_version=` is the format of a stream's
  cursors, as Rust's `CURSOR_VERSION` is, so a cursor committed in another fails the read, coded
  `cursor_version`. `committed=` is told the cursors each commit made durable, and
  `replayable=False` says the stream cannot be read again from one. `@source(acknowledged=True)`
  says its streams tell where they stand outside the engine, as a consumer group's committed
  offset does, each with its `acknowledged=`, which certification's `S-ACK` checks moves only in
  `committed=`.
- **Streams found at run time.** A source class's `streams()` answers the streams its connection
  offers, as a Rust source's does, each made by calling `stream(...)` at run time on a bound method
  or a closure: a database source offers one a table it finds, each with its own name, key, cursor,
  schema and read. It is asked once a connection. Its `discover()`, where it has one, answers the
  catalog, a `StreamSpec` a stream; by default the catalog is its streams' specs. A class answers
  its streams one way: `streams()`, or its `@stream` methods. A pipeline selects streams found at
  run time by name or pattern, as `nurt.stream("*")`.
- **What a stream says of itself.** `ReadStream.spec` is its `StreamSpec`, as a Rust stream's
  `spec()` is: its name, or a `nurt.StreamName` within a namespace, such as a database schema; its
  `schema=`, any Arrow schema, anything with `__arrow_c_schema__`, refused where it is declared
  where Rust has no table schema for it, as an interval or a union; its `read_modes=`, full and
  incremental where it has a cursor unless given; its `checkpointing=`, at its own points unless
  `Checkpointing.ON_DEMAND` says it also answers the barrier `ctx.checkpoint_due()` tells of; and
  its `change_time=` column.
- **Partitions.** A stream's `partitions` may answer a `Partition(id, unbounded=True)` that never
  ends, which `ctx.partition` then names. Where it names `state`, it is told the stream's
  committed `StreamState`: its phase, `None` until one is recorded, each partition's cursor or
  `PartitionState.DONE`, the `generation` of the full read in progress and the full reads
  `completed`. A stream read in phases, as a CDC snapshot and then its changes, answers a whole
  `PartitionPlan(partitions, phase=, starts=)` from `plan=` instead, each start a cursor of its
  type, which Rust checks as it checks a Rust stream's plan.
- **Change batches.** A stream read as changes, `read_modes=[nurt.ReadMode.CDC]`, yields
  `changes(batch)`, Arrow data with Rust's `OP_COLUMN` of `ChangeOp`s, `SEQ_COLUMN` of positions
  and, where an update leaves columns unchanged, `UNCHANGED_COLUMN`, as a Rust read's
  `Emitter::changes` pushes one; the engine checks it where it reads it, as a Rust source's.
- **The context.** A read that names `ctx` is told what a Rust read's `Emitter` says: its
  `partition`, whether it `follows` and `resumes`, the columns its stream `excluded`, an
  `Exclusion`, the `Limits` it keeps within, whether a checkpoint is due and whether it was
  `stopped()`. It says the stream's partitions changed with `ctx.replan()`, and how far behind its
  source it is with `ctx.behind(records, Headroom(...))`, which the run's report totals for each
  stream. In an async read both return at once, and are sent in their turn, so the event loop
  keeps running; a yield waits until its item is sent, with the loop running meanwhile, however
  slow the destination.
- **Destinations.** `@destination` takes its configuration. Its instance's `capabilities()` answers
  what it can store, a `Capabilities`, which `Capabilities.minimal()` starts and which it is where
  the class has none, as a Rust destination's `capabilities` does; capabilities Rust's cannot hold,
  as no writers, are refused where they are made. Its `open(context)` answers an `Opened` holding
  the names of the tables the pipeline owns and a `Session`, whose `TableWriter`s stage what a
  commit publishes, each `flush()` answering `WriteStats`. A commit is told a `CommitMeta`,
  whose `segments` and `abandoned` are `SegmentSet`s, so `segment in meta["segments"]` says
  whether it publishes a segment; it decides with `Fence(epoch, landed).decide(meta)` and answers
  its `Receipt`, counting the rows its segments staged. A session's calls reach the class
  one at a time, in the order the Rust SDK made them where it made them one after another, and so do
  its writers' where it runs one writer, so it needs no lock of its own; one whose `capabilities()`
  says it runs more has its writers called at once, each writer's calls one at a time, and `commit`
  and `close` wait until every call made before them returned. A merge table is merged as a Rust
  destination merges one, by `nurt.connector.merge`:
  `merge_sparse(to_arrow(schema), published, buried, incoming, key)` runs Rust's merge, with the GIL
  released, over any Arrow handed to it, `key` the `MergeKey` in `table["merge"]`, and `read_back`
  gives a reader every column. [`examples/python/destination`](examples/python/destination) is one
  that writes every way the engine has, certified with every destination clause.
- **Errors.** `ConnectorError` and its kinds, such as `Transient` and `RateLimited(retry_after=)`,
  say what kind of failure the connector met. `InvalidConfig`, `Unauthorized` and `InvalidData` are
  Rust's `Config`, `Auth` and `Data`, and `COMMIT_STALE`, `TABLE_OWNED` and the rest are its codes,
  the codes of refused values, `VALUE_OUT_OF_RANGE` and the rest, of what a connector cannot reach,
  `SCHEMA_MISSING`, `PERMISSION_DENIED`, `STREAM_NAME_INVALID` and the rest, and of a connection,
  `CONNECTION_LOST`, `LOCK_TIMEOUT` and the rest, among them. A failure's `hint=` says how its user
  may mend it, apart from its message, as Rust's `with_hint` does, and `error.context(subject)`
  names where it arose, keeping its class, code, hint and wait, as Rust's `ConnectorError::context`
  does, and `error.with_subject(table)` what it is about, once and first, as Rust's `with_subject`
  does; `error.with_kind(Transient)` makes it another kind, keeping the same, as Rust's `with_kind`
  does, `error.without_hint()` drops its hint and `limited.with_retry_after(seconds)` sets a
  `RateLimited`'s wait, as Rust's do. `in_quotes(name)` names a column, a table or a row's key in a
  message as Rust's `in_quotes` does.
- **Serving.** `nurt.local(Tickets, config=...)` places a class `Tickets` in process, and a
  launcher ending in `raise SystemExit(nurt.connector.serve(Tickets))` serves it as a connector
  binary. `serve(Tickets, Warehouse)` serves a source class and a destination class in one
  process, as Rust's `Served` does. A class served so answers no certification probe, as a Rust
  binary's plain factory answers none; a launcher that serves
  `acknowledging_source_factory(Tickets)` or `readable_destination_factory(Warehouse)` answers
  them, as a Rust binary whose `main` serves those factories does. The launcher
  `nurt connector install` writes refuses those, as a Rust release serves no probe.
- **Certification.** `test_certify = nurt.testing.certify_source(Tickets, config=...)` in a test
  module, or `certify_destination`, makes each clause a pytest test, `test_certify[S-RESUME]`, and
  its `report()` is nurt-certify's report, with its `verdict`. A clause that does not apply skips,
  and `test_certify[verdict]` fails where the verdict is not `passed`, so one that checked nothing
  fails. Given
  `nurt.Connector("io.example.tickets", endpoint="grpcs://host:port")` and
  `remote=nurt.Tls(cert=..., key=..., ca=...)`, they certify a connector listening there over
  mutual TLS, as nurt-certify's `Target::listening` does, and one listening there that serves
  another role than the one certified passes none.

**Spawned connectors.** `nurt connector new tickets --lang python` writes a connector project,
`nurt-connector-tickets`: a source class, registered as the `nurt.connectors` entry point
`io.example.tickets`, and a certification test that passes as written. An entry point names a class,
or a tuple of a source class and a destination class, such as `CONNECTORS = (Tickets, Warehouse)`,
whose roles the installed launcher serves in one process. `nurt connector install` installs its
wheel as a directory connector, `nurt-connector-tickets/` in the first connector directory: an
environment of its own, whose launcher, `bin/nurt-connector`, a host spawns and sandboxes as it does
a binary. None of the connector's code runs while it is installed, and anything run from the tree by
hand runs it with your access. pip installs wheels alone and reads none of its own configuration:
with `--requirements`, a file of every package the wheel needs, each a wheel with its hash, which
also names any index other than PyPI, pip installs those alone. Its lines are nurt's grammar,
`name==version` with `--hash=sha256:...`, and `--index-url`, `--extra-index-url`, `--find-links`
or `--no-index`; `uv export` writes such a file. A wheel at a URL or in a directory is named so,
by `--find-links` and its version, never as `name @ URL`. Until `nurt`'s wheel is published, that
file names one built from the repository, `--find-links <its directory>` and
`nurt==<its version> --hash=sha256:<its digest>`, as
[`python/tests/test_directory.py`](python/tests/test_directory.py) writes it. On Linux the
environment's interpreter must lie in the system's directories, which the sandbox shows, such as
`--python /usr/bin/python3.12`: one beneath a home directory, as uv, pyenv and mise install them, is
refused as `interpreter_unreachable`, and such a connector is served with `--listen` from an
environment holding its wheel instead, which runs its code with your access, outside any sandbox.

**The GIL** is held for Python's own calls alone. Each partition of a Python source reads on a
thread it holds while it reads and releases the GIL while it waits for the engine, and a transform
takes it only inside its call, so a pipeline with no Python in it keeps committing while Python
runs. On free-threaded CPython there is no GIL to hold.

**Ctrl-C.** `pipeline.run()` answers it as the command line does: the first stops the run after its
next commit and waits for it to end, and a second cancels the run and raises `KeyboardInterrupt`.
Under `asyncio.run` the first Ctrl-C cancels the main task, and an await of the run cancelled with
it asks the run to stop after its next commit and raises at once, so the process exits without
waiting for that commit. Exactly-once still holds: what was committed stays, and the next run reads
on from the last committed cursor. [`examples/python/observing`](examples/python/observing) prints
a run's events as they happen, and stops it after a commit at Ctrl-C or from code.

## Examples

[`examples/`](examples) holds runnable programs in Rust and in Python, from a first pipeline to a
connector of a real HTTP API, PokeAPI's, which is certified in its tests against a local server,
then a stream reshaped by transforms, a Python destination certified with every destination
clause, and a run watched and stopped. Its [index](examples/README.md) says what each shows, how
to run it and how it is tested.

## Embedding nurt

A pipeline is two things kept apart: a **document** (or the builder that makes one) is what its
author writes, and a **`Host`** is what its operator allows. Nothing in a document can widen what
its host allows. Both sides use the same words:

| Concept | Operator: `Host`, host file, CLI flag | Author: document or builder |
|---|---|---|
| Where local connector binaries are found | `.connectors(dir)` / `--connectors` | — |
| How local binaries run | `Host::new()` sandboxed by default; `.trust_binaries()` | — |
| Paths a connector may be let write | `.allow_write(path)` / `--allow-write` | `access: { write: [path] }` |
| Paths a connector may be let read | `.allow_read(path)` / `--allow-read` | `access: { read: [path] }` |
| Paths every connector reads | `.always_readable(path)` | — |
| Network for a sandboxed connector | `.allow_network()` / `--allow-network` | `access: { network: true }` |
| Secrets from the environment | `.allow_env([name])` / `--allow-env` | `"${env:NAME}"` |
| Secrets from files | `.allow_secret_files(dir)` / `--allow-secret-files` | `"${file:/dir/name}"` |
| A secret store | `.secret_store(resolver)` | `"${secret:name}"` |
| Remote connectors | `.remote(Tls)` / `--tls-cert`, `--tls-key`, `--tls-ca` | `connector: { id, endpoint }` |
| Compiled-in connectors (trusted) | `.source::<C>()`, `.destination::<C>()` | `connector: <id>` |
| Code transforms (trusted) | `.transform(name, t)` | `transform: [{ code: name }]` |

The host's paths mean the same wherever it runs from. A relative path a flag names is taken from
the working directory, as any command takes one: the connector directories and the grants are made
absolute as the command line parses them, for the sandbox and the secret resolver, and every other
path is opened from where the command runs and shown as it was typed. One a host file names is
taken from the host file's directory (`HostFile::from_path`), as a document's are from its own; a
host file read from text has no directory, and refuses a relative path (`host_path_relative`).
`Host`'s builders take paths from the root.

`nurt::Pipeline` is the only way to a run. `Pipeline::builder` and `Pipeline::from_path` (or
`Pipeline::from_document`, `Pipeline::from_text`) make a `PipelineBuilder`, which is a builder over
a `Document`: the same model, so the same mistake fails with the same error from either, and
`pipeline.document()` shows a built pipeline as its document, every secret still a reference.
The document is YAML or JSON (`nurt schema --document` prints its JSON Schema):

```yaml
version: 1
pipeline: orders
source:      { connector: sh.nurt.postgres, config: { dsn: "${secret:pg_dsn}" } }
destination:
  connector: sh.nurt.sqlite
  config: { path: /data/out.db }
  access: { write: [/data] }
defaults:    { write: append, schema: { policy: evolve }, nested: native }
streams:
  - name: public.orders
    read: cdc
    write: { merge: { key: [id] } }
    include: [id, email, amount, status]
    transform:
      - mask: { columns: [email], with: hmac_sha256, key: "${secret:mask_key}" }
      - sql: SELECT *, amount * 100 AS cents FROM input WHERE status <> 'test'
  - name: "public.*"          # selection by glob against the catalog; explicit entries win
commit:    { every: 10s, rows: 1000000 }
resources: { memory: 512MiB, writers: 8, partitions: 16 }
retry:     { max_attempts: 8 }
```

A document is read as hostile input, at most 1 MiB, with its nesting and nodes bounded and no
anchor, alias, tag, merge key, repeated key or second document. An error gives `file:line:col`,
the key path and the nearest valid key, and never quotes a value, which may be a secret.

A document read from a file (`Pipeline::from_path`, `nurt run`) means the same wherever it is run
from. A relative path in `access` is taken from the file's directory, `Document::dir`, and each
local connector starts in that directory, so a relative path in its configuration, as SQLite's
`path: data/out.db` beside `access: { write: [data] }`, names the file the grant holds. A
document read from text or made in code has no directory, and refuses a relative path in
`access` as it is built (`access_relative`). A connector compiled in shares its program's working
directory, so a relative path in its configuration is taken from wherever the program runs. A
secret's file is named from the root, `${file:/path}`, beneath a directory the operator allows.

`build(&host)` then does every check that needs no data: names and modes against the connectors'
capabilities, policies, transforms (SQL parsed and planned, a mask's key resolved), limits, secret
references, placement and the handshake. The same checks run for `nurt check`. Once a pipeline is
built, no configuration error remains but one against what earlier runs committed, as a stream
whose key differs from the key its table was created with. `pipeline.check()` and `discover()`
are the administrative calls of a built pipeline. A reset needs no build:
`builder.reset(&host, streams, scope)` and `builder.reset_all(&host)` place the destination
alone, since what a reset reads, the streams the pipeline recorded and whether each one's source
can read it again, is in the destination's state; a pipeline whose source is not installed, or
does not answer, resets all the same. A reset names each stream as the pipeline's state shows it,
or, where two show alike, as `a.b` + `c` beside `a` + `b.c`, by its identity: a `StreamName`, or
on the command line `--namespace a.b c` (`--no-namespace` for one in no namespace).

`pipeline.start()` returns a `Run`, a future of an `Outcome`; awaiting it runs the pipeline, and
dropping it cancels the run. `run.events()` gives each subscriber its own stream of `Event`s
(`Result<Event, Lagged>`), numbered gap-free by `seq`, and serializing as NDJSON; a subscriber that
falls behind its 4,096 events gets a `Lagged { dropped }` and reads on. `run.status()` reads
progress without waiting, and `run.stop(StopMode)`, or `run.control()` handed to another task,
stops the run.

### Stream and pipeline options

| To | In a document | In code |
|---|---|---|
| Append every row (the default) | `- name: events` | `Stream::new("events")` |
| Read only what is past the last committed cursor | `read: incremental` | `.read(ReadMode::Incremental)` |
| Replace the table on each run | `write: replace` | `.write(WriteMode::Replace)` |
| Merge by key | `write: { merge: { key: [id] } }`, or `write: merge` for the source's primary key | `.write(WriteMode::merge(["id"]))` |
| Keep every version of each key (SCD2) | `write: { history: { key: [id] } }` | `.write(WriteMode::history(["id"]))` |
| Merge a change stream | `read: cdc`, with a merge | `.read(ReadMode::Cdc).write(WriteMode::merge(["id"]))` |
| Keep a change log | `read: cdc`, appending every change | `.read(ReadMode::Cdc)` |
| Soft-delete or ignore a merged change stream's deletes | `deletes: soft` or `ignore` | `.deletes(DeleteMode::Soft)` or `.deletes(DeleteMode::Ignore)` |
| Ignore a merged change stream's truncates | `on_truncate: ignore` | `.on_truncate(OnTruncate::Ignore)` |
| Refuse schema changes | `schema: { policy: freeze }` | `.schema(SchemaRules::new().policy(SchemaPolicy::Freeze))` |
| Normalize nested data into child tables | `nested: normalize` | `.nested(Nested::Normalize { max_depth })` |
| Fix a column's type | `columns: { amount: { hint: int64 } }` | `.column("amount", Column::new().hint(Hint::Int64))` |
| Keep columns out of the table and its state | `exclude: [ssn]` | `.exclude(["ssn"])` |
| Keep only some columns, and the key | `include: [id, email]`, never beside `exclude` | `.include_only(["id", "email"])` |
| Rename, mask or add columns | `transform: [{ rename: { amount: amount_cents } }]`, `[{ mask: { columns: [email], with: hmac_sha256, key: "${secret:k}" } }]`, `[{ constant: { region: eu } }]` | `.transform(TransformStep::rename([("amount", "amount_cents")]))`, `.transform(TransformStep::Mask(MaskStep::new(["email"], MaskWith::HmacSha256).key("${secret:k}")))`, `.transform(TransformStep::constant([("region", Literal::Text("eu".into()))]))` |
| Reshape or filter with SQL (the `sql` feature) | `transform: [{ sql: "SELECT id, lower(email) AS email FROM input WHERE status <> 'test'" }]` | `.transform(TransformStep::Sql(query))` |
| Reshape with your own code | `transform: [{ code: pseudonymize }]`, with `.transform("pseudonymize", t)` on the host | `.transform(TransformStep::Code("pseudonymize".to_owned()))` |
| Follow the source until stopped, or for a set time | `until: forever` or `until: 10m` | `.until(Until::Forever)` or `.until(Until::For(duration))` on the pipeline |
| Read on from the earliest data a source kept, rather than fail, when its retention dropped a read's place | `on_retention_loss: reset` | `.on_retention_loss(RetentionLoss::Reset)`, beside an incremental read |
| Read a stream again from its beginning, or drop its tables | `nurt state reset <doc> <streams…>` (with `--tables` to drop them) | `builder.reset(&host, streams, ResetScope::Positions)` or `ResetScope::Tables` |
| Start a whole pipeline again whose state no run reads | `nurt state reset <doc> --all --tables` | `builder.reset_all(&host)` |

Every type here is at the root of `nurt`. A column's setting overrides its stream's, a stream's
overrides the pipeline's `defaults`.

### Transforms

Transforms run once per batch, in the order a stream lists them, before the engine fits the
batch to its table. Keys, change columns and the source's change time pass every transform as
they arrive.

- **Ops** are data: `rename`, `mask` (`hmac_sha256` in lower-case hex, `redact`, or `null`,
  nested struct fields included, each named by its path, `columns: [email, [address, street]]`;
  a column's name is read as written, a dot in it included) and `constant`. They are bounded and
  validated, safe in a tenant's configuration.
- **SQL** (`nurt-sql`) is data too: one projection of `input`, optionally filtered, calling only
  the functions `nurt_sql::function_names()` lists, evaluated batch by batch on the engine's pool.
  Its integer arithmetic never wraps: a value its type cannot hold fails the batch.
- **Code** implements `nurt_engine::Transform`. It runs in process as the embedder's own trusted
  code.
- **Filters** never leave stale rows. An append drops a row a filter does not keep. A change
  stream merged by key turns its upsert into a delete, which the stream's delete mode applies.
  A filter on a stream that could not carry that delete is refused when the plan is built.
  `StreamReport::filtered` counts what filters dropped and turned into deletes.
- **Change streams**: transforms compute from inserts and updates alone. A delete or a truncate
  leaves each transform with the stream's keys and change time and the columns the transform
  passes on, as ops and SQL say they do, code with `Transform::passes` and Python with
  `passes=`, and null in the columns it computes; a change log stores no delete's values there.
- **Partial updates** pass a transform that declares its lineage, as ops and SQL do: a column
  computed only from unchanged columns stays unchanged, and one computed from an unchanged and
  a changed column is refused. A filter takes them where it declares the columns it reads and
  the update sent each of them. On a stream merged by key, a filter reading beyond the key could
  bring back a row it deleted without its unsent values, so it refuses a partial update it
  keeps: filter such a stream on its key, or have the source send whole rows.

The memory budget holds a transform to its declared bound before it runs, and measures code's
output after (ADR 0053). [`examples/rust/transforms`](examples/rust/transforms) reshapes a stream
with ops and SQL, and [`examples/python/transforms`](examples/python/transforms) with Python
functions, into the same table, each with a load a transform refuses.

### Defaults

| Setting | Default | In a document | In code |
|---|---|---|---|
| Memory budget | 256 MiB | `resources: { memory: 1GiB }` | `.resources(Resources::new().memory(bytes))` |
| Writers (concurrent destination writers) | One per core, up to the destination's limit | `resources: { writers: 8 }` | `Resources::new().writers(n)` |
| Partitions read at once | 16 | `resources: { partitions: 16 }` | `Resources::new().partitions(n)` |
| Commits | Every 60 s or 1 GiB; every 10 s or 1 GiB when a run follows its source or reads changes | `commit: { every: 10s, rows: 1000000 }` | `.commit(Commit::new().every(duration).rows(n))`, each an option and one at least set |
| Retries | 5 attempts; each delay is drawn from zero up to a limit that doubles from 1 s to 5 min, and a commit resets the count | `retry: { max_attempts: 8, initial: 1s, max_delay: 5m }` | `.retry(Retry::new().max_attempts(8))` |

### Run control and reporting

`Run::stop(StopMode::AfterCommit)` commits what is sealed and ends the run, and
`StopMode::Now` ends it at once as cancelled, its unpublished staging discarded at the next open.
`Run::status` reads a run's progress without waiting, and dropping the `Run` cancels it.

An `Outcome` holds a `Report` and the `Error` that ended the run, if one did. A `Report` serializes
with serde: the status, the latest 128 attempts, rows, bytes, commits, the most the run reserved of
its memory budget, and a report per stream. Its row and byte totals come from the destination's
commit receipts. An `Error` has a kind and names who failed (`Origin`). `Error::code` gives the
failure's code (from `nurt::codes`, the host's or the engine's), `Error::connector_code` the
code a connector's error carried, such as `retention_lost`, and `Error::connector_hint` the hint
it gave at how to mend the failure, its words and never the engine's. `Error::report` gives the
error as data that serializes, every text shown and bounded. An `Error` prints as a person reads
it, which is what a `main` that returns one shows: its message; then each code under who gave it,
the connector's code and hint under its side's name (`the source's code: retention_lost`), and the
host's code for a side's failure or the engine's for its own (`ErrorReport::said`); then its
causes. `{:#?}` prints its report's fields. A Python `nurt.Error` carries the same lines as the
notes its traceback ends with.

A run's metrics go through the `metrics` crate to whichever recorder the embedder installs:
counters and histograms from its events (rows and bytes committed, commit time and phases, retries,
schema changes, discards) and gauges sampled from its status once a second (budget held by share,
writer queues, partitions reading and waiting, how far each stream is behind), labelled by
`pipeline` and `stream` alone. The engine opens `tracing` spans for a run, an attempt, a
partition's read, a commit and its phases, and each connector call but a read or a write; none a
batch. With the `otel` feature, `nurt::telemetry::otlp(level)` exports traces and metrics over
OTLP, configured by the standard `OTEL_*` variables, and the host sends a W3C `traceparent` in each
call's gRPC metadata. No span, metric label or trace attribute holds a secret or a connector's
configuration. [`examples/rust/observing`](examples/rust/observing) prints a run's events as they
happen and its report and counters once it ends, and stops it after a commit at Ctrl-C or from
code.

### Behaviour to know

- A full read reads every row again on each run, so a rerun of a full append appends a second
  copy. Merge, replace or an incremental read keeps one.
- The destination is the only record of what loaded. Its state carries a format number, and a
  build of another format refuses it as `state_invalid`. The number stays as it is until the core
  freezes, as the protocol's major version does, so until then state an earlier build wrote that
  this one cannot decode is refused alike. No reader of an older format is kept: a reset of the
  whole pipeline (`nurt state reset <doc> --all --tables`, `builder.reset_all(&host)`) deletes
  such state and drops every table the pipeline owns, and the next run loads every stream again
  ([ADR 0041](docs/adr/0041-schemas-and-state-bounded.md)).
- A JSON record the shredder refuses (not JSON, not an object, a repeated key, or past a limit)
  fails the run without a retry. Every later run fails at it again until the record is fixed or
  removed at the source, and no dead-letter table takes it
  ([ADR 0040](docs/adr/0040-shredding-bounded-and-exact.md)).
- An incremental read whose place the source's retention dropped fails the run as
  `retention_lost`. With `RetentionLoss::Reset` it reads on from the earliest data kept and the
  rows in between are lost; only an incremental stream of a source that can read again may reset.
- A stream read in full and then incrementally resumes from the cursor its last full read ended
  on. Where that read ended on rows with no checkpoint after them, in a partition that never ends,
  no position resumes it, and the incremental read fails as `cursor_missing`. Keep reading it in
  full. Where its source ends each incremental read on a checkpoint, a reset with its tables also
  mends it, so that incremental reads start from its beginning:
  `nurt state reset <document> <stream> --tables`, `PipelineBuilder::reset` with
  `ResetScope::Tables`, or `builder.reset(host, stream, tables=True)` in Python; for any other
  source the reset drops the table and the next incremental read lands only the rows before its
  last checkpoint, or fails as `checkpoint_missing` where it never checkpoints. A source whose
  reads end on a checkpoint never meets it ([ADR 0004](docs/adr/0004-engine-core.md)).
- A full read left part way is resumed by the next full read only where both fill the same place,
  a `replace` read its hidden generation and any other the table; otherwise the next full read
  starts again from the beginning. An incremental read resumes one that filled the table and ends
  it, so a later full read reads every row again. One that was replacing the table holds its rows
  where no incremental read can resume them, so the incremental read fails as `cursor_missing`
  until a full read completes it, or the stream is reset with its tables.
- A stream's table is named after its namespace and its name, joined by `__` as a child table's
  levels are, where the destination's configuration puts tables, as the Postgres destination's
  `schema` does: `public.orders` lands as `public__orders`, and its array `tags` as
  `public__orders__tags`. A stream in no namespace lands under its name. A name past the
  destination's length is cut, and one another table holds takes a hash. One plan refuses two
  streams shown alike, as `public."a.b"` and `"public.a".b` are (`plan_streams_shown_alike`)
  ([ADR 0056](docs/adr/0056-a-stream-s-namespace-in-its-tables-names.md)).
- A table belongs to the pipeline that created it. It keeps the merge key it was first merged by,
  and whether it keeps history and by which change time. nurt refuses another pipeline's writes to
  it, and a stream that changes those. It also refuses a merge key whose new type no longer matches
  its stored rows (`merge_key_changed`), and a change stream merged into a table any other load
  filled (`table_sequences_mismatch`). The owner's `ResetScope::Tables` reset drops the table and
  frees it.
- A merged change stream's table keeps a tombstone of each key a hard delete removed, so a change
  sent again never brings the row back. No rule prunes tombstones by age or count: a later change
  of the key lifts its tombstone, a hard truncate drops those before it, and a `ResetScope::Tables`
  reset drops them all ([ADR 0027](docs/adr/0027-sql-change-merges.md)).
- Change streams and history streams cannot be normalized yet.
- Floats arriving at a column of 64-bit integers land, by default, in a sibling `<name>__float64`
  column, and integers beyond 76 digits land as JSON text
  ([ADR 0026](docs/adr/0026-json-exactness.md)).
- A Python read's dict rows are typed from their JSON, as a Rust read's rows are: a `Decimal` lands
  as its exact text, and a date, time or UUID as its ISO 8601 or hyphenated text, so a typed column
  of them is yielded as Arrow; a pandas frame is yielded as it is, `yield df`. A declared or hinted
  decimal type does not read that text: the decimal column stays null and the text lands in
  `<name>__json`, or the run fails under `freeze` or `on_unsupported: refuse`. A float or
  `Decimal` that is not finite, pandas' `NaT` and `NA`, and values of other types fail the read,
  and so does a pyarrow struct column holding a null entry. Another library's stream of struct
  arrays loses the arrays' own nulls, each a row of what its fields hold there. Arrow a read
  yields is held where it lies, not copied: never write again into a buffer a read yielded, which
  the engine may still hold ([ADR 0055](docs/adr/0055-python.md)).
- The SQLite reference destination refuses a float that is not a number, or negative zero, which
  SQLite would not keep as sent (`value_unrepresentable`).

### Building an embedder

- `nurt-engine`, `nurt-wire`, `nurt-host` and a served `nurt-connector` refuse to compile with
  `panic = "abort"`. nurt catches a panic by unwinding and turns it into a typed error, whether it
  comes from Arrow on a corrupt frame, a compute job, an in-process connector (its message
  scrubbed of the secrets the connector was sent), an observer or a served connector's call.
- Cargo applies only the root package's profiles, so a binary that wants the measured
  [performance](#performance) sets `lto = "fat"` and `codegen-units = 1` in its own
  `[profile.release]`.
- A binary that uses `nurt-sql` builds sqlparser optimised in its dev profile too, as releases
  build it and as this workspace's dev profile does:

  ```toml
  [profile.dev.package.sqlparser]
  opt-level = 3
  ```

  A query's text is parsed on a stack sized for an optimised parser, 4 KiB a byte of it.
  Unoptimised, a nested type takes all of that, and a nest of 1 KiB outgrows it and ends the
  process.
- The quick start's `#[tokio::main]` starts a worker per core. `nurt-engine`'s crate documentation
  builds its tokio runtime with `Cores::try_from_host()?.runtime_workers().get()` workers instead.
  That is half the cores, rounded down, and at least two on a machine with two or more, since more
  workers than half the cores slow a run of one partition.
- nurt's API takes and returns arrow-rs 59 types, such as `RecordBatch`, which `nurt::arrow`
  re-exports so a project need not depend on Arrow itself, and runs on tokio.
- `cargo doc --open -p nurt` builds the API documentation, in a project that depends on nurt or in
  a clone.

### The engine's own API

The facade is built on `nurt-engine`, whose own API is for what the facade does not cover, such as
an `Env` of your own. `Engine::new(config, env).run(plan, source, destination)` takes a
`PipelinePlan` of `StreamPlan`s and connectors placed by hand, and returns a `RunHandle`, a future
of a `RunOutcome`. `SystemEnv::try_from_host()?.with_observer(Arc::new(|event| ..))` hands each
event of a run to the closure as it happens; the closure must not block, panic or call into the
run, so it hands each event on, to a channel for instance. `cargo doc --open -p nurt-engine`
documents it.

## Writing a connector

A source implements `SourceConnector` and one `ReadStream` per stream. A destination implements
`DestinationConnector`, `Session` and `TableWriter`. The SDK in `nurt-connector` turns them into
what the engine drives. It owns cursor versions and stopping, marks which barrier a checkpoint
answers, and calls `Session::discard_staged` at each open. A destination keeps the rest itself: it
raises its epoch at each open, removes only older sessions' staging, and never publishes what a
table writer of an older session staged. It publishes each commit atomically with its state and answers
it through `nurt_connector::answer`, as the documentation of `DestinationConnector::open`,
`Session` and `TableWriter` states. The engine calls a session one call at a time, beside the
calls of its table writers, which the engine's writers make in parallel, and flushes every write a
commit publishes before it commits ([ADR 0004](docs/adr/0004-engine-core.md)). The `#[source]`
and `#[destination]` attributes add the connector's id and version and let a binary serve it.

```toml
[dependencies]
nurt-connector = { git = "https://github.com/nurt-sh/nurt", features = ["serve"] }
schemars = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"

[dev-dependencies]
nurt-connector = { git = "https://github.com/nurt-sh/nurt", features = ["testing"] }
tokio = { version = "1", features = ["macros", "rt"] }
```

A source of one stream, `people`, whose cursor is the index of the next row:

```rust
use nurt_connector::prelude::*;
use serde_json::json;

/// The configuration the connector accepts; its JSON Schema is published.
#[derive(serde::Deserialize, schemars::JsonSchema)]
struct Config {
    /// Rows per push.
    page: usize,
}

struct Greetings {
    page: usize,
}

#[source(id = "io.example.greetings")]
impl SourceConnector for Greetings {
    type Config = Config;

    async fn connect(config: Config, _context: &ConnectContext) -> Result<Self> {
        if config.page == 0 {
            return Err(ConnectorError::config("page must be at least 1"));
        }
        Ok(Self { page: config.page })
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        Streams::new().with(People)
    }
}

struct People;

const NAMES: [&str; 3] = ["ada", "grace", "edsger"];

impl ReadStream<Greetings> for People {
    type Cursor = usize;

    fn spec(&self) -> StreamSpec {
        StreamSpec::new(StreamName::new("people").expect("a valid stream name"))
    }

    async fn read(
        &self,
        source: &Greetings,
        _partition: &Partition,
        cursor: usize,
        out: &mut Emitter<usize>,
    ) -> Result<()> {
        let rows: Vec<_> = (0..)
            .zip(NAMES)
            .map(|(id, name)| json!({ "id": id, "name": name }))
            .collect();
        let mut next = cursor.min(rows.len());
        while next < rows.len() {
            let end = (next + source.page).min(rows.len());
            // JSON objects: the engine infers their schema.
            out.rows(&rows[next..end]).await?;
            next = end;
            // A checkpoint seals the page before it. One after the last page too means a read
            // ends on a checkpoint, so the stream may also be read incrementally, from there.
            out.checkpoint(&next).await?;
        }
        Ok(())
    }
}

fn main() -> std::process::ExitCode {
    nurt_connector::serve::<Greetings>()
}
```

A read pushes JSON objects (`rows`), JSON bytes (`json`), Arrow batches (`batch`) or change batches
(`changes`). `nurt_connector` re-exports the Arrow it speaks, arrow-rs 59, as
`nurt_connector::arrow_array`, `arrow_buffer` and `arrow_schema`, so a connector builds its
batches and their schemas with those and need not match the engine's Arrow by hand. `replan`
tells a run that follows its source that the stream's partitions changed, and `behind` says how
far the read lags its newest data, which the report totals per stream
([ADR 0032](docs/adr/0032-source-signals.md)). A stream that keeps `ReadStream`'s default
`partitions` reads one that never ends, `Partition::single()`, as a partition planned as `Partition::new(id).unbounded()` is,
as a change stream's changes are. Only a full read finishes it: any other read leaves it at its
last checkpoint, so the next reads again what followed, and an incremental read that pushes rows
and no checkpoint after any fails `checkpoint_missing`
([ADR 0024](docs/adr/0024-hardening-data-correctness.md)). A partition the source declares with
`Partition::new(id)` ends: a read that ends on rows finishes it, and one that ends on a
checkpoint leaves it there. `try_checkpoint` checkpoints where its cursor fits and passes over
one too long, answering which, and `check_cursor` checks a cursor as `checkpoint` does, sending
nothing, so a read refuses one before the rows it would follow, without measuring either.

A connector's error has a kind. While the retry policy allows, the engine starts a new attempt
after a `Transient` or `RateLimited` error, and after a call or a wait on the memory budget passes
its deadline. Any other kind ends the run, except `retention_lost` under `RetentionLoss::Reset`,
where the read goes on from the earliest data kept.
`error.context(format_args!("column {}", in_quotes(name)))` names where an error arose and keeps its
kind, code, limit, wait, hint and causes, as `.at(subject)` does on a connector's own `Result`
(`ContextExt`, in the prelude, named apart from anyhow's `context`), where `ResultExt` would make a
new error with it as the cause; `.at_with(|| subject)` makes the subject only where the result
failed; `with_subject(table)` names what the error is about, first and once, an error that names
one keeping it, so every layer that works on a table may name it, as `.about(subject)` does on a
result; `with_hint("list fewer schemas")` says how its user may mend it, apart from the message,
which the host and the error report carry as the connector's words, and takes an `Option` of one
as readily, as `with_code` takes one of a code; `with_kind` gives an error another kind and
keeps the rest, where writing it into a new error's message would keep its words alone, and
`without_hint` drops a hint that no longer fits it; `with_retry_after` gives an error made
`RateLimited` the wait its remote asked for; and
`ConnectorError::exceeds` refuses a value beyond a limit, coded `LIMIT_EXCEEDED`. A value a
destination does not store, or a source reads that its column's Arrow type does not hold, is a
`Data` error coded with the SDK's names for refused values, which every connector shares, the first
that fits winning: `LIMIT_EXCEEDED`, `TYPE_UNSTORABLE`, `TEXT_UNSTORABLE`, `VALUE_OUT_OF_RANGE`
or `VALUE_UNREPRESENTABLE`, each a constant of `nurt_connector::codes`, which documents every code
the SDK gives or names, a connection's among them (`CONNECTION_LOST`, `LOGIN_FAILED`,
`LOCK_TIMEOUT` and the rest), and lists them in `codes::ALL` with who gives each:
`codes::given_by` answers which reach a connector. A schema, a table or a column the
connector was told of that its system does not hold is a `Config` error coded `SCHEMA_MISSING`,
`TABLE_MISSING` or `COLUMN_MISSING`, and what its credentials may not do an `Auth` error coded
`PERMISSION_DENIED`. What a source would read as a stream, as a table, whose name no `StreamName`
takes it refuses with `ConnectorError::stream_name_invalid`, coded `STREAM_NAME_INVALID`, its
message saying why, rather than leave it out or name it otherwise; what would never be a stream,
as a hidden file is to the files source, is not refused. A partition whose name no `PartitionId`
takes it refuses alike, with `ConnectorError::partition_id_invalid`, coded `PARTITION_ID_INVALID`;
each identifier's limit is a constant of `nurt_connector::limits`, as `MAX_PARTITION_ID_BYTES`, and
the refusal of a name past it carries it. A message naming a column, or a row by its key, quotes it
with `in_quotes`, in the prelude, and within a budget of its own with `text::quoted_within`.

A connector binary's `main` calls `nurt_connector::serve` and nothing else. Spawned by a host, the
binary serves the socket the host passed it (`--nurt-fd`); run on its own, it listens for hosts
over mutual TLS ([listening connectors](#listening-connectors)). It takes no `--help`. The
`testing` feature certifies the connector in process, inside `cargo test`:

```rust
#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn greetings_certifies() {
        let config = serde_json::json!({ "page": 1 });
        nurt_connector::testing::certify_source::<super::Greetings>(config)
            .await
            .assert_passed();
    }
}
```

The report, which `assert_passed` prints when the connector fails it, reads:

```text
certification of io.example.greetings
  pass S-CHECK
  pass S-DISCOVER
  pass S-PLAN
  pass S-RESUME
  n/a  S-PARTITION: every stream plans an unbounded partition, as one that declares no partitions does
  pass S-STOP
  n/a  S-BARRIER: no stream checkpoints on demand
  n/a  S-ACK: the source does not tell where it stands
passed: 5 passed, 0 failed, 0 not observed, 3 not applicable
```

In process, certification runs a role's source or destination clauses. Through
[`nurt certify`](#certifying-a-connector) the protocol and kill clauses run too, and this source
passes every clause that applies but `K-SOURCE`. Its three rows load before a kill reaches it, so
the report is incomplete and the command exits 1. `testing::certify_destination::<C>(config,
&probe)` certifies a destination the same way, reading what it published through `probe`.
`testing::Drain::new(request).run(source)` runs one read to its end in a connector's own test,
within lowered limits where `within` says, and keeps what it emitted, its checkpoints' cursors
decoded where they came among its pushes.

A test reads a report by clause. `report.ids(|outcome| *outcome != Outcome::Passed)` lists the
clauses an outcome matches, in clause order, and `report.noted()` those whose pass is noted. A
clause that does not apply says why as an `Inapplicable`, one variant for each declaration, so a
test asserts `report.outcome("S-BARRIER") ==
Some(&Outcome::Inapplicable(Inapplicable::NoStreamOnDemand))` rather than the words the report
prints.

A source clause holds 64 MiB of what the source sends at once (`testing::HELD_BYTES`): one
partition's read and a read resumed from it, and, for `S-PARTITION`, the text of the stream's
rows. So a source whose largest partition is more than about half of that, as one that reads a
table in ranges of its size may plan, or a stream whose rows render as more than about all of
it, leaves the clauses that read it unobserved. What a clause reads in all, six times what it
holds, is for the clause, across every stream, and `S-RESUME` reads a source about 3.5 to six
times over, by where its checkpoints fall: so the whole source, every stream together, must be
within about one to 1.7 times what a clause holds. `testing::certify_source_with::<C>(config,
SourceOptions::default().with_clause_memory(4 * HELD_BYTES))` lets each clause hold more, and the
rows it holds and the text it renders to compare in proportion; certifying then holds up to about
three times as much at once.

`nurt_connector::sqlgen`, behind the `sqlgen` feature, plans a SQL destination's statements (state,
staging, publishing and schema changes) without doing any I/O, so SQL destinations share one tested
planner. It has one dialect, SQLite, and a destination for another database implements
`SqlDialect`. `nurt_connector::merge`, behind the `merge` feature, is the merge by key that
destinations keeping their rows as Arrow share.
[`sqlite.rs`](crates/nurt-connector-reference/src/sqlite.rs) is a destination built on `sqlgen`,
and [`files/destination.rs`](crates/nurt-connector-reference/src/files/destination.rs) one that
keeps Arrow.

[`examples/rust/pokeapi`](examples/rust/pokeapi) is a source of a real HTTP API, PokeAPI's: two
streams with a key, a cursor checkpointed after each page, failures the engine retries, a binary
a host spawns, and its certification against a local server.
[`examples/python/pokeapi`](examples/python/pokeapi) is the same source in Python.

### Reference connectors

`nurt-connector-reference` holds the connectors the engine's tests run against. Every reference
destination supports all four write modes, hard and soft deletes, partial updates, change merges
and dropping tables.

| Connector | Id | Reads or writes | Binary |
|---|---|---|---|
| `MemorySource`, `MemoryDestination` | `sh.nurt.memory` | Rows given in the configuration; tables in a named in-process store | `nurt-connector-memory`, with feature `test-connectors` |
| `GeneratorSource` | `sh.nurt.generator` | Seeded, partitioned rows `(id, value, name)` | `nurt-connector-generator`, with feature `test-connectors` |
| `ChangesSource` | `sh.nurt.changes` | A seeded change stream: a snapshot, then changes, with positions kept as a replication slot keeps them | `nurt-engine` example `serve_changes` |
| `LogSource` | `sh.nurt.log` | Seeded offset logs that grow, gain and retire partitions and drop old messages, as a message queue does | `nurt-engine` example `serve_log` |
| `FilesSource`, `FilesDestination` | `sh.nurt.files` | JSON lines or Arrow IPC files beneath a root directory | `nurt-connector-files` |
| `SqliteDestination` | `sh.nurt.sqlite` | A SQLite database, through `sqlgen` | `nurt-connector-sqlite` |

## Certifying a connector

Certification checks that a connector keeps the contract the engine's guarantees rest on. It is a
test for a connector's author and does not vet an untrusted connector, which can tell a
certification from a load ([SECURITY.md](SECURITY.md)). In process, `nurt_connector::testing`
([above](#writing-a-connector)) runs the source and destination clauses. Through the protocol,
`nurt certify` runs the protocol and kill clauses as well. As a library, `nurt-certify` reaches a
connector served in the test's own process (`Target::served`), spawned from its binary, listening
at a `grpcs://` endpoint, or over any stream a function opens (`Target::connected`). The command
reaches the spawned and listening ones.

| Family | Clauses | Checks |
|---|---|---|
| Protocol (P) | 7 | The handshake, call order, roles, limits, heartbeats, malformed calls and credit |
| Source (S) | 8 | Checks, discovery, planning, resuming from a checkpoint, partitions covering a stream exactly once, stopping, barriers and acknowledged positions |
| Destination (D) | 23 | Checks, epochs, staging, commits, commits sent again, retries, state, discarded staging, replace, schema changes, merges, deletes, partial updates, truncates, history, child tables, encodings, several tables in one segment, names, writers, table ownership, drops and fencing |
| Kill (K) | 2 | A load converges exactly once while the connector is killed: a spawned one with its whole process group, any other by cutting its connections |

From a clone, certify the reference generator source from its binary:

```sh
cargo build -p nurt-cli -p nurt-connector-reference \
    --features nurt-connector-reference/test-connectors
echo '{"seed": 11, "streams": [{"name": "events", "rows": 40000, "batch_rows": 50}]}' \
    > generator.json
target/debug/nurt certify target/debug/nurt-connector-generator \
    --trust-binaries --config-file generator.json --output plain > certified.txt
```

Written to a file, the plain report reads as below; at a terminal it is laid out for reading.

```text
certification of sh.nurt.generator
  pass P-HANDSHAKE
  pass P-ORDER
  pass P-ROLE
  pass P-LIMITS
  pass P-HEARTBEAT
  pass P-MALFORMED
  pass P-CREDIT
  pass S-CHECK
  pass S-DISCOVER
  pass S-PLAN
  pass S-RESUME
  pass S-PARTITION
  pass S-STOP (unfollowed: no unbounded partition was reached in the phases read, so no following read was asked to stop)
  pass S-BARRIER
  n/a  S-ACK: the source does not tell where it stands
  pass K-SOURCE (killed: its connection ended with a process a kill ended)
passed: 15 passed, 0 failed, 0 not observed, 1 not applicable
```

`--trust-binaries` runs the binary outside any sandbox. On Linux, leave it out and the binary runs
in bubblewrap with only what `--allow-read`, `--allow-write` and `--allow-network` give it. nurt
has no sandbox for macOS: leave `--trust-binaries` out there and the certifier refuses the binary
and exits 74.
A listening connector is certified at its endpoint with the host's certificate:

```sh
nurt certify grpcs://connector.example.internal:7443 \
    --tls-cert host.pem --tls-key host.key --tls-ca ca.pem --config-file config.json
```

A clause passes only when what it requires was observed. A clause that applies but was not observed
leaves the report incomplete, so a fixture too small to checkpoint or to be killed mid-read does
not pass, and neither does one larger than a clause holds. `--clause-memory <MIB>`,
`Target::clause_memory` in `nurt-certify`, lets each source clause hold more than 64 MiB, and the
kill clause load as much in proportion.

| Exit code | Meaning |
|---|---|
| 0 | Every certified role passed, or, with `--require partial`, none failed and each passed a clause |
| 1 | A clause failed, the certification was cut at its timeout, the connector serves none of the roles asked for, or nothing failed but a clause that applies was not observed |
| 64 | The command line, the configuration's JSON, a secret it refers to that does not resolve, or the endpoint is wrong |
| 74 | A file or binary cannot be read or run, no sandbox can be used and `--trust-binaries` was not given, or a spawned connector was not seen to stop |
| 130, 143, 129, 131 | Interrupted by `SIGINT`, `SIGTERM`, `SIGHUP` or `SIGQUIT`, once the connectors it spawned are stopped |

`--output json` prints a machine-readable report. Through the protocol, a destination is certified
in every D clause and in `K-DESTINATION` only from a binary that reads back what it published. The
destination implements `ReadBack`, and a connector binary built for certification with
`nurt-connector`'s `certify` feature serves it through `readable_destination_factory`. `S-ACK`
likewise applies only where a source's binary serves `acknowledging_source_factory`. A binary that
serves `serve::<C>()`, `source_factory` or `destination_factory` serves neither probe, and every
reference binary does. Certified from their own binaries with `--role destination`, the SQLite and
files destinations come out incomplete and exit 1. The memory destination fails instead, as each
process it is spawned in starts with an empty store.
[docs/certify/clauses.md](docs/certify/clauses.md) states every clause, its bounds and what
certification cannot show, and `nurt certify --clauses` generates it.

## Placing connectors

Where a connector runs is its host's decision, by the connector's reference:

| A reference | Runs | The host has allowed it with |
|---|---|---|
| The id of a connector registered on the host | In the host's process, compiled in and trusted | `Host::source::<C>()`, `Host::destination::<C>()` |
| An id with an endpoint: `connector: { id, endpoint: grpcs://… }` | Remotely, over mutual TLS | `Host::remote(Tls)` |
| Any other id | As a local binary | `Host::connectors(dir)` |

A placement the host was not given is refused (`placement_refused`), never made another way.
`Host::new()` runs a local binary under bubblewrap; `.trust_binaries()` is the visible opt-out,
which on macOS, where there is no sandbox, a local binary needs. A document names the paths its
connectors want with `access: { read, write }`, each within a root the operator named on the host
(`Host::allow_read`, `Host::allow_write`, `Host::always_readable`), and the secrets it refers to
resolve only as the host's `allow_env`, `allow_secret_files` and `secret_store` allow. A connector
compiled in runs with the host's own rights and holds every grant already, so it takes a
document's `access` as it is: one document runs with its connectors compiled in, from a program,
and as local binaries, from `nurt run`.

`Host::kills(&kills)` has `kills.kill()` end each connector the host spawned, with its process
group and no grace, and cut its connections to remote ones; `Host::on_spawn` tells it each spawned
connector's process id as it starts. A test that kills a run's connector so reaches its own host's
alone, where `StopsSpawned` stops every connector the process spawned.

### Placement policy

| Placement | Host | What the connector can reach | Platforms |
|---|---|---|---|
| In process | `.source::<C>()`, `.destination::<C>()` | Everything the host can, a document's `access` among it; for connectors compiled into the host and trusted, which no isolation a reference requires reaches (`isolation_unsupported`) | Linux, macOS |
| Sandboxed process | `Host::new()` | Read-only system directories, its own `/proc` and `/dev`, a private scratch directory held in memory that `TMPDIR` names, the paths it is granted, and its socket on file descriptor 3. A network grant shares the host's whole network, with the host's files that resolve names and the certificate authorities TLS clients trust. | Linux, with bubblewrap 0.8 or later, kernel 5.11 or later and unprivileged user namespaces |
| Trusted process | `.trust_binaries()` | The host's own files, network and processes | Linux, macOS |
| Remote | `.remote(Tls::from_files(cert, key, ca).await?)` | What its own machine allows; reached over mutual TLS 1.3 and dialled again when lost | Any machine the host can reach; a connector served by `nurt_connector::serve` runs on Linux or macOS |

### Hosting without the facade

An embedder who needs a placement the facade does not offer uses `nurt-host`, which a project adds
as it added the facade, with the same `--rev` where it holds to one commit:

```sh
cargo add --git https://github.com/nurt-sh/nurt nurt-host
```

A `Registry` places each connector a `ConnectorRef` names, by a policy the host states: in process
for a registered id, remotely for a reference with an endpoint, and as a local binary otherwise. The
program below runs the generator in process, dials any connector whose reference names a `grpcs://`
endpoint, and runs every other connector in bubblewrap, telling each the limits the engine's
configuration admits within (`EngineConfig::limits`), as the facade does. On Linux it needs
`nurt-connector-sqlite` in a directory no other user may write. This command, run as root or as the
host's user, puts it in `/opt/nurt/bin`:

```sh
cargo install --locked --git https://github.com/nurt-sh/nurt nurt-connector-reference \
    --bin nurt-connector-sqlite --root /opt/nurt
```

```rust
use std::sync::Arc;
use std::time::Duration;

use nurt_connector::{ConnectorId, PipelineId, StreamName};
use nurt_connector_reference::GeneratorSource;
use nurt_engine::{Engine, EngineConfig, PipelinePlan, StreamPlan, SystemEnv};
use nurt_host::{
    Bubblewrap, ConnectorRef, Identity, Local, Options, Provider, Registry, Remote, Secrets,
    StopsSpawned,
};
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Dropped as main returns, or as a panic unwinds, it stops each connector the program
    // spawned, with its process group.
    let _stops = StopsSpawned::within(Duration::from_secs(10));
    tokio::runtime::Runtime::new()?.block_on(load())
}

async fn load() -> Result<(), Box<dyn std::error::Error>> {
    // Each spawned or remote connector is told, and held to, the limits this engine admits
    // within for its memory, so what it sends fits the budget.
    let config = EngineConfig::builder().build()?;
    let options = Options {
        limits: config.limits(),
        ..Options::default()
    };
    // A spawned or remote connector's "${env:DB_PASSWORD}" resolves, and no other variable does.
    let secrets = Secrets::new().allow_env(["DB_PASSWORD"]);
    let sandboxed = Local::sandboxed(Bubblewrap::new())
        .connectors("/opt/nurt/bin")
        .allow_write("/data")
        .options(options)
        .secrets(secrets.clone());
    let identity = Identity {
        cert: "/etc/nurt/host.pem".into(),
        key: "/etc/nurt/host.key".into(),
    };
    let remote = Remote::new(identity, "/etc/nurt/ca.pem")
        .options(options)
        .secrets(secrets);
    // The generator is placed in process, a reference with an endpoint remotely, and every
    // other connector in bubblewrap.
    let provider = Registry::trusted()
        .trusted_source::<GeneratorSource>()
        .remote(remote)
        .local(sandboxed);

    let generator = ConnectorRef::new(ConnectorId::parse("sh.nurt.generator")?);
    let source = provider
        .source(
            &generator,
            &json!({ "seed": 7, "streams": [{ "name": "orders", "rows": 1000 }] }),
        )
        .await?
        .connector;
    // Found as `nurt-connector-sqlite` in /opt/nurt/bin, hashed, and spawned in the sandbox,
    // which may write beneath /data and in the scratch directory TMPDIR names, and nowhere else.
    let sqlite = ConnectorRef::new(ConnectorId::parse("sh.nurt.sqlite")?).write("/data");
    let destination = provider
        .destination(&sqlite, &json!({ "path": "/data/out.db" }))
        .await?
        .connector;

    // The generator's one stream, which it reads in full.
    let plan = PipelinePlan::new(
        PipelineId::parse("orders-demo")?,
        [StreamPlan::new(StreamName::new("orders")?)],
    )?;
    let engine = Engine::new(config, Arc::new(SystemEnv::try_from_host()?));
    let outcome = engine
        .run(plan, Arc::from(source), Arc::from(destination))
        .await;
    if let Some(error) = outcome.error {
        return Err(error.into());
    }
    println!(
        "{:?}: committed {} rows",
        outcome.report.status, outcome.report.rows
    );
    Ok(())
}
```

### Host enforcement

- A sandboxed connector reaches the system directories, the paths the host lets every connector read
  (`Host::always_readable`, `Local::always_readable`), and the access its document or reference asks
  for (`access`, `ConnectorRef::read`, `write`, `network`) within a root the host names
  (`Host::allow_read`, `allow_write`; `Local::allow_read`, `allow_write`). By default no root is
  named and no access is given. Network access shares the host's network namespace whole: every
  interface and route, the host's loopback services and its abstract Unix sockets. It also gives,
  read only, the host's files that resolve names (`/etc/resolv.conf`, `/etc/hosts`,
  `/etc/nsswitch.conf`) and its stores of the certificate authorities TLS clients trust, so a
  connector can reach a service by name over TLS. A change the host makes in place shows, and so
  does one within a bound directory, such as a certificate added to `/etc/ssl/certs`; a file bound
  itself, such as `/etc/resolv.conf`, that the host replaces with another keeps the copy the
  connector started with. None is meant to hold a secret, and each is read with the host user's own
  permissions.
- A reference asks for 64 paths at most, and a path it asks for twice is granted once.
- No path a connector is given is reached through another it is given, whatever `..` it holds,
  nor through a link the sandbox makes, as `/lib`: paths are granted side by side.
- No root that may be written holds the host file or the TLS files the host reads, nor holds or
  lies within a directory named with `Host::guarded_dir`.
- A provider honours or refuses every requirement a reference states.
  `.isolation(Isolation::Sandbox)` or `.isolation(Isolation::Remote)` keeps a reference from being placed
  as a connector with the host's access (`isolation_unsupported`), and `.digest(..)` accepts only the
  binary with that SHA-256;
  a directory connector's digest pins only its launcher, not the packages installed beside it.
  `.version(..)` accepts only the versions a `semver::VersionReq` matches, from the `semver` crate,
  which nurt does not re-export.
- `Local` finds a binary at the reference's path, or as `nurt-connector-` and the last segment of
  its id in the directories it is given, never on `PATH`. A directory there is a directory
  connector, whose launcher is its `bin/nurt-connector`, reached through no link, and which a
  sandbox shows read only. It refuses a binary, or a directory on the way to it, that belongs to
  neither the host's user nor the superuser, or that another user may write.
- On Linux, `Local` hashes the open file with SHA-256 at placement and before every spawn, and
  spawns that same file. A file put in the binary's place later never runs, one whose bytes change
  is refused, and a sandboxed connector whose binary was replaced is refused until it is placed
  again.
- A spawned connector gets its standard streams and its socket on file descriptor 3, and no other
  descriptor of the host's. `Local` passes its output to the host's `tracing` subscriber at a
  bounded rate, and keeps the last 8 KiB of its standard error, of which an error shows 3 KiB.
- A connector is stopped with its process group once its source or destination is dropped, and is
  spawned or dialled again when lost. The host owns that process group, which a terminal's Ctrl-C
  does not reach, so a host calls `stop_spawned` before it exits, or holds a `StopsSpawned`, and
  listens for `Interrupts`.
- `Bubblewrap::new()` runs `/usr/bin/bwrap`, and `Bubblewrap::at(path)` a launcher elsewhere. Ubuntu
  24.04 lets a program make an unprivileged user namespace only where an AppArmor profile names it;
  [`.github/sandbox.sh`](.github/sandbox.sh) installs bubblewrap and such a profile.
- nurt sets no limit on a local connector's processor time, memory or disk, and a sandboxed
  connector's scratch directory, which `TMPDIR` names, is held in memory: limit them with
  control groups or a container
  ([SECURITY.md](SECURITY.md)).

The protocol is gRPC, package `nurt.connector.v1`, defined in
[`crates/nurt-wire/proto`](crates/nurt-wire/proto/nurt/connector/v1) at major version 9. A host and
a connector of different major versions refuse each other at the handshake. The major version stays
as it is until the core freezes, after the initial connectors: until then a host and a connector
built from different commits may differ on the wire with no version to tell them apart, so build
both from one commit ([ADR 0016](docs/adr/0016-serving-and-hosting.md)). Arrow batches travel in
Arrow Flight's layout with each schema sent once, and every frame is checked against limits before
it is decoded ([ADR 0038](docs/adr/0038-frames-bounded-as-a-whole.md)). Reads and writes stay within
credit the receiver grants, and every call but a started read has a deadline. The host sends a
heartbeat every 5 s by default and counts a connector lost once 6 go unanswered. A connector says
who it is before it receives its configuration, and one spawned or dialled again must report the
same id and version.

### Listening connectors

A connector served by `nurt_connector::serve` listens with its own certificate and key, the CA its
hosts' certificates chain to, and a `--tls-allow-host` for each host it accepts:

```sh
nurt-connector-sqlite --listen 0.0.0.0:7443 \
    --tls-cert /etc/nurt/connector.pem --tls-key /etc/nurt/connector.key \
    --tls-client-ca /etc/nurt/ca.pem --tls-allow-host host.example.internal
```

It accepts a host only by a DNS name or URI in the host's certificate, and reads its key only from
a file its user owns that no other user can read. It holds at most 64 connections that have not
finished their TLS handshake, so a flood from fewer than 64 addresses closes only its own
connections. A flood from 64 or more addresses can still close a host's handshake, so keep a
firewall in front of the connector. The hosts named to one listening connector can each open any
pipeline through it, so hosts that must not trust each other get a connector each
([ADR 0044](docs/adr/0044-a-listening-connector-and-its-hosts.md)). `Remote` dials such a connector
at the `grpcs://` endpoint its reference names.

### Secrets

A configuration's text values may hold the secret references `${env:NAME}`, `${file:/absolute/path}`
and `${secret:name}`, and `$${` writes a literal `${`. None resolves by default: `${env:..}`
resolves only for the variables `Host::allow_env` allows, `${file:..}` only beneath the private
directories `allow_secret_files` names, and `${secret:..}` only from the `secret_store` the operator
gives (`nurt_host::Secrets` underneath, with `allow_env_prefix` besides). A spawned or remote
connector's references resolve only after the handshake has shown which connector it is, and an
in-process one's once its id and version match the reference. A mask's key resolves the same way
when the pipeline is built. Each resolved value then appears only as `***` in the connector's errors
and output, in the message of an in-process connector's panic, in the engine's reports and in
certification reports. A catalog or partition plan in which a stream's, a column's or a partition's
name contains a resolved value is refused, coded `named_by_secret`: a name is shown as it is, never
scrubbed. The host wraps the process's panic hook as it first calls an in-process connector, unless
the decoder's first use did, so the hook is shown that connector's panic scrubbed too, raised again
by the host where its message held a value and saying where it was raised. A hook installed after
that first wrap sees each panic as it was raised, whether or not it calls the one it replaced, so an
embedder installs its own before it builds a pipeline or calls a connector; and a panic on a thread
or task the connector started itself reaches the hook, and whatever catches it, as it was raised
([ADR 0043](docs/adr/0043-placement-policy-and-secrets.md), [SECURITY.md](SECURITY.md)).

## Exactly-once delivery

The engine reads a source's partitions in parallel. A source seals a segment of a partition with a
checkpoint, on its own or when the engine raises a barrier, a request to checkpoint at the next safe
point. Writers stage a partition's pushes as they arrive, gathered into batches of a useful size. A
commit publishes the sealed segments together with the state they imply (cursors, schemas, name
maps), in one transaction of the destination's.

```mermaid
sequenceDiagram
    participant S as Source
    participant E as Engine
    participant D as Destination
    E->>D: open a session
    D-->>E: a new epoch, the last landed receipt and the committed state
    Note over D: the new epoch fences every older session of the pipeline
    E->>S: read each partition from its committed cursor
    S->>E: push batches
    E->>D: stage the pushes as they arrive, gathered into batches
    S->>E: checkpoint, sealing a segment
    E->>D: flush, then commit the sealed segments and state, keyed by epoch and place
    D-->>E: receipt
    E->>S: committed cursor, told only once the commit has landed
```

Every commit is keyed by its session's epoch and its place among the session's commits. It also
names the landed key it expects the destination to hold: the key of the last commit that landed. A
destination answers a commit through one function, `nurt_connector::answer`: one that already
landed returns its receipt and publishes nothing, one from a fenced session fails, and one that
expects another landed key fails as stale. A commit the destination answers transiently is sent
again in place, by the same key.

When an attempt fails with a retryable error, such as a transient connector error or a passed
deadline, the engine starts a new attempt while the retry policy allows. A fenced or permanent
failure ends the run. Each attempt opens the destination again, which fences the older sessions and
discards their staging, and then resumes from the committed state. A source can keep its own
position, as a replication slot or a consumer group does. The engine tells it a cursor only after
the commit holding the rows before that cursor has landed, so its position never passes what the
destination holds.

[ADR 0001](docs/adr/0001-engine-architecture.md) and [ADR 0004](docs/adr/0004-engine-core.md) give
the design, [ADR 0030](docs/adr/0030-acknowledged-positions.md) the acknowledged positions, and
[`specs/exactly_once.qnt`](specs/exactly_once.qnt) models the protocol with its invariants
(`ExactlyOnce`, `FencedNeverCommits`, `LandedKeyAppliesOnce` and four more).

## Workspace

```mermaid
flowchart LR
    subgraph host["The host: the embedder's process"]
        engine["nurt-engine<br/>Engine::run"]
        inproc["In-process connector<br/>placed by Registry::trusted"]
        remote["nurt-host<br/>RemoteSource, RemoteDestination"]
        engine --- inproc
        engine --- remote
    end
    remote ---|"nurt-wire: gRPC, Arrow frames<br/>socket on file descriptor 3"| spawned["Connector process, placed by Local:<br/>sandboxed or trusted on Linux,<br/>trusted on macOS"]
    remote ---|"nurt-wire over mutual TLS 1.3"| listening["Listening connector<br/>placed by Remote"]
```

| Crate | What it is |
|---|---|
| [`nurt`](crates/nurt) | The facade: one pipeline model, described in code or in a document, placed on a host its operator configures, and run with its events |
| [`nurt-engine`](crates/nurt-engine) | The engine: plans, runs, schemas, shredding JSON and lowering batches, commits, the memory budget |
| [`nurt-sql`](crates/nurt-sql) | Stateless SQL transforms: DataFusion's planner and expressions, evaluated by the engine |
| [`nurt-connector`](crates/nurt-connector) | The connector contract and SDK: traits, vocabulary, in-process certification, serving the protocol, `sqlgen` |
| [`nurt-connector-macros`](crates/nurt-connector-macros) | The `#[source]` and `#[destination]` attributes |
| [`nurt-connector-reference`](crates/nurt-connector-reference) | The reference connectors and their binaries |
| [`nurt-host`](crates/nurt-host) | Placing connectors in process, in a sandboxed or trusted process, or remote; secrets |
| [`nurt-wire`](crates/nurt-wire) | The wire protocol: messages, the Arrow codec, limits, credit and TLS |
| [`nurt-certify`](crates/nurt-certify) | Certification over the protocol, as a library for `nurt certify` and tests |
| [`nurt-cli`](crates/nurt-cli) | The `nurt` command line: write, check, run, inspect and certify pipelines and connectors |
| [`nurt-python`](crates/nurt-python) | The Python package's native extension, `nurt._native`, beneath the typed package in [`python/nurt`](python/nurt) |
| [`nurt-fd`](crates/nurt-fd) | The workspace's only `unsafe` code: adopting the socket a host passed a spawned connector, and spawning a connector that inherits no other descriptor of its host's |
| [`nurt-sim`](crates/nurt-sim) | The deterministic simulation harness (not for publishing) |
| [`nurt-testkit`](crates/nurt-testkit) | Drawn Arrow data and an exact value model for tests and the simulation (not for publishing) |

The Rust examples, [`examples/rust`](examples/rust), and the fuzz targets, [`fuzz`](fuzz), are
Cargo workspaces of their own, each with its own lockfile, so what only they depend on is in no
build of the crates above.

## Testing and verification

Each layer runs in the pull-request workflow (`CI`), in the `Nightly` workflow, scheduled each day
for 03:17 UTC, or before a push. Time, randomness, tasks and the count of cores reach the engine
only through its `Env` and its task scope, and Clippy bans the direct calls inside `nurt-engine`, so
the whole engine runs under deterministic simulation.

| Layer | What it checks | Runs |
|---|---|---|
| Deterministic simulation | Each seed turns on a random subset of 25 features. Among them are schema drift, Arrow encodings, nested data, settings at every level, merge keys that change type or collide, and transforms that list, filter, rename, add and mask columns, by SQL, ops and code. Others inject faults and panics at 12 points of the connectors' calls, or add crashes, concurrent runs, schedules the seed varies, a destination two pipelines share, a simulated network with partitions, and hostile hosts. In each of three sweeps, one for exactly-once delivery, one for change streams and one of seeds whose streams transform their rows, an oracle compares what the destination holds with a model. | 100,000 seeds of each of the first two sweeps and 10,000 of the third on every pull request, ten times as many nightly |
| Regression seeds | 28 seeds that once found a defect, each required to still reach its defect's code path | Every pull request |
| Replay | Each seed of both oracles, exactly-once and change streams, run twice, must agree in reports, errors and the destination's contents, and in simulated time where no connector runs on the simulated network or in a played process | 20 seeds on every pull request, 1,000 nightly |
| Stress | The simulation on many threads and the real clock | 200 seeds nightly |
| Simulation coverage | The simulation alone must reach at least 80% of the lines and 71% of the branches of the engine, connector, host and wire code | Nightly |
| Integration tests | The engine's destination-facing tests against every reference destination in process, and against the SQLite, JSON lines and Arrow IPC destinations spawned in processes of their own and listening over mutual TLS | Every pull request, Linux and macOS |
| Secret scan | Environment, file and store secrets and mask keys, made to fail at every boundary (a refused configuration, a connector in process or spawned echoing its configuration or panicking, a SQL error, a stream or partition whose name contains a secret): no value appears, escaped, shown, in hex, percent-encoded or in base64, in events, reports, errors, tracing output, an OpenTelemetry export, whose spans carry stream and partition names, or what the command line prints as JSON or plain text; each of those places is shown to find a value that reaches it, and a refusal never to quote a value | Every pull request, Linux and macOS |
| Placement matrix | One pipeline through the facade in process, as sandboxed local connectors and remotely over mutual TLS, each loading every row once | Every pull request; the sandboxed case on Linux |
| Real crashes | A pipeline in a process of its own is crashed at 8 durability failpoints and killed with its spawned connectors, then run again: every row lands once and no connector outlives its run | Every pull request, Linux and macOS |
| Soak | Spawned connectors that are killed, stopped, crash and flood their output | 1,200 s nightly |
| Kani | 14 proofs: wire credit, handshake limits, reading a length prefix from any bytes, the memory budget's shares, and a destination's answer to a commit | Every proof of each crate a pull request touches or whose build takes in one it touches; all nightly |
| Quint | [`exactly_once.qnt`](specs/exactly_once.qnt) (7 invariants and convergence) and [`replan.qnt`](specs/replan.qnt) (no partition lost or doubled when a run plans again) | Simulated when a pull request changes them; model-checked with TLC nightly |
| Fuzzing | 9 targets: state records, wire messages, the scan that sizes a wire message before it is decoded, Arrow IPC frames, the data plane, JSON shredding, normalizing, planning SQL transforms, and the transform stage on drawn batches | 1,200 s per target nightly |
| Mutation testing | cargo-mutants over 11 crates; no mutant of a change may survive ([ADR 0003](docs/adr/0003-mutation-testing-before-push.md)) | Before a push, with `just ready` on Linux, or in CI by hand with the `mutants` workflow, which no pull request runs; the full pass nightly, over 4 nights |
| Coverage | At least 97% of lines and 94% of branches of the engine, connector, host, wire, certify, fd, SQL, facade and command-line crates, their tests, benches and fixtures left out | Every pull request |
| Instruction counts | 28 hot paths under valgrind; a case taking more than 2% more instructions or allocations than `main`, or added, removed or renamed, fails unless a commit names it in an `Instructions-Accepted:` trailer | Every pull request, Linux |
| Resident memory | Peak resident memory of 3 workloads at 2, 4 and all cores against the limit their budget gives them | Nightly, Linux |
| Miri | The test of `nurt-fd`'s `adopt`, the socket half of its `unsafe` code | Every pull request |
| Property and differential tests | Every logical type in every Arrow encoding, lowered and normalized and read back by meaning | Every pull request |
| Examples | Each example in [`examples/`](examples) prints what its README shows; the PokeAPI sources certified, and the Rust one spawned in the sandbox, against a local server of the API's shape | Every pull request: the Rust examples on Linux, the Python ones with the package's suite |
| Python | The wheel as it ships, built in release and installed: the bindings, Python sources and transforms, the connector SDK, served mode and certification under pytest; ten thousand batches through a Python source and transform leave the heap's blocks, pyarrow's allocations and resident memory flat, and a pipeline with no Python in it commits while another's transform holds the GIL; and, in pull requests on Linux, a connector `nurt connector new --lang python` writes, installed by `nurt connector install` with PyPI's packages, run in the sandbox and certified | Every pull request on CPython 3.14 on Linux and 3.11 on macOS; 3.11 to 3.15 and free-threaded 3.14 on both nightly |
| Supply chain | cargo-deny over every lockfile, actions referenced by commit SHA, and every other tool but the Rust toolchains, which rustup installs, locked to a checksum in `mise.lock`; valgrind and bubblewrap come from Ubuntu's archive, and the GitHub CLI that tracks a red night in an issue from the runner's image; the release's wheels are built by maturin-action, held to its commit, which fetches maturin, rustup and build tools unchecked, in pypa's manylinux containers on Linux | Every pull request; advisories nightly |

`unsafe` lives in `nurt-fd` alone. Every other target's root starts with
`#![forbid(unsafe_code)]`, and `cargo xtask lint` fails on an `unsafe` token anywhere else, macro
bodies included ([ADR 0048](docs/adr/0048-supply-chain-and-ci.md)). A simulation failure prints its
seed, and `just sim <seed>` replays it. [ADR 0052](docs/adr/0052-formal-verification-as-a-layer.md)
maps each class of defect to the layers that catch it.

## Performance

Every figure below comes from the timed pass of `just bench` on one machine, an Intel Core Ultra X7
358H laptop running Linux, with the release profile. The benchmark process runs on the laptop's 4
performance cores and spawned connectors on its 8 efficient ones. MB/s counts the logical bytes
loaded at a million bytes to the MB, and MiB/s at 1,048,576 to the MiB. Only the SQLite figures
write to storage. The passthrough, overhead and served rows load into a bench sink that encodes
each batch as Arrow IPC into a buffer it reuses, the least a real destination does with a batch.
Shredding loads nothing, and the latency bench's destination keeps only its state and each push's
instant.

| Workload | Figure | Record |
|---|---|---|
| Arrow passthrough in process, 80,000-row batches | 14,754 MB/s from one partition, 18,677 MB/s from 16 | [passthrough.md](docs/perf/passthrough.md) |
| The engine's overhead over a bare loop writing the same batches | 20.1% (18.1–21.5%) on a shared machine, its median above its stated limit of 19% | [passthrough.md](docs/perf/passthrough.md) |
| Turning nested JSON rows into Arrow batches (shredding) | 593 MiB/s on 1 core, 1,699 MiB/s on 4 (2.87x) | [shred.md](docs/perf/shred.md) |
| Both connectors spawned in processes of their own, a replay source and the IPC sink, from one partition | 1,731 MB/s in 80,000-row frames, 3,535 MB/s in 10,000-row frames | [served.md](docs/perf/served.md) |
| Push to landed, p99, at a 1 s commit interval | 1.01 s in process, 1.00 s with both connectors spawned | [latency.md](docs/perf/latency.md) |
| SQLite reference destination | 575,000 rows/s appended at one commit, 343,000 at a commit every 10,000 rows; a million rows merged into a million-row table in 8.48 s | [sqlite.md](docs/perf/sqlite.md) |

JSON shredding, normalizing and the lowering that copies values run on the compute pool, a thread
per core, and plain Arrow is cut and lowered on its partition's task. Of the records, shredding
gains from cores, and normalized writes gain in large flushes only. A normalized write runs 2.04
times as fast on 4 cores as on 1 when a flush holds 9 units of shredded JSON, and 0.83 times as
fast when it holds 1 ([normalized.md](docs/perf/normalized.md)). The pull-request workflow times
nothing: it counts instructions and allocations instead
([instructions.md](docs/perf/instructions.md)). The nightly workflow holds each workload's
resident growth to the limit its budget gives it ([resident.md](docs/perf/resident.md)).

## Development

Install [mise](https://mise.jdx.dev) 2026.9.12 or later, the `min_version` in `mise.toml`; it
installs `just` and the other tools `mise.lock` holds. `rust-toolchain.toml` names the Rust
toolchain, which rustup follows, and the `justfile` names the nightly that coverage, Miri and
fuzzing use, which rustup installs when a recipe needs it. `mise.lock` locks each tool to its
download and checksum for Linux x64 and macOS arm64, and cargo-fuzz, cargo-mutants and mold for
Linux only; [CONTRIBUTING.md](CONTRIBUTING.md) says how to change one. On Linux, valgrind 3.22 or
later (for the instruction counts), perf and strace (for benches) and bubblewrap (for the sandbox
tests) come from the system. A test that needs a sandbox skips where none can be made, unless
`NURT_REQUIRE_SANDBOX=1` makes it fail, as CI does.

```sh
mise install --locked  # install the tools as mise.lock holds them
just --list            # see every recipe
just test              # the tests, doc tests and each bench once, with all features
just lint              # rustfmt, clippy, typos, cargo-deny, action SHAs (online), workspace lints
just examples          # the Rust examples' rustfmt, clippy, docs and tests, in their own workspace
just ready             # before a push: lint, tests, examples, formal checks, mutation testing
just ci                # the pull-request gate's checks on Linux, with 10,000 simulation seeds
just sim 42            # replay simulation seed 42
just crashes           # crash a pipeline at every durability step; check every row lands once
just stress 20         # the simulation on many threads and the real clock
just sim-coverage      # how much of the engine the simulation alone reaches
just kani              # every Kani proof
just quint             # typecheck, test and simulate the Quint specs
just fuzz shred 60     # fuzz one target for 60 s (Linux)
just bench passthrough # a recorded figure on chosen CPUs, with its commit, load and counts (Linux)
just instructions      # instruction and allocation counts against main, as CI takes them (Linux)
cargo xtask codegen    # regenerate the wire protocol's code after changing its .proto files
```

## Documentation

| Read | For |
|---|---|
| [docs/adr](docs/adr) | The 53 architecture decisions in force and the reasons for each |
| [docs/certify/clauses.md](docs/certify/clauses.md) | Every certification clause, its bounds and what certification cannot show |
| [docs/cli.md](docs/cli.md) | The `nurt` command line: every verb, its JSON output, and the exit codes |
| [docs/perf](docs/perf) | Performance records: each figure with its machine, method, range and commit |
| [SECURITY.md](SECURITY.md) | The trust model, what nurt guarantees against a hostile connector and what it leaves to the operator |
| [CONTRIBUTING.md](CONTRIBUTING.md) | The workflow, the project's vocabulary, and the standard for code, errors and tests |
| [STYLE.md](STYLE.md) | How Rust is written here |
| [AGENTS.md](AGENTS.md) | Notes for coding agents |

These decisions are the ones to read first:

| Topic | ADR |
|---|---|
| The architecture and the connector contract | [0001](docs/adr/0001-engine-architecture.md), [0002](docs/adr/0002-connector-contract.md), [0004](docs/adr/0004-engine-core.md) |
| The public surface: the facade, its host and its document | [0054](docs/adr/0054-the-public-surface.md) |
| Schemas, name maps and merges | [0005](docs/adr/0005-schemas-names-merge.md), [0056](docs/adr/0056-a-stream-s-namespace-in-its-tables-names.md) |
| Nested data | [0009](docs/adr/0009-normalize.md), [0010](docs/adr/0010-normalized-merges.md) |
| Change streams, history and resets | [0023](docs/adr/0023-change-streams.md), [0035](docs/adr/0035-history.md), [0033](docs/adr/0033-resetting-streams.md) |
| Continuous runs and acknowledged positions | [0031](docs/adr/0031-continuous-runs.md), [0030](docs/adr/0030-acknowledged-positions.md) |
| The wire protocol and placement | [0015](docs/adr/0015-wire-protocol.md), [0016](docs/adr/0016-serving-and-hosting.md), [0037](docs/adr/0037-untrusted-connectors.md), [0043](docs/adr/0043-placement-policy-and-secrets.md) |
| The memory budget | [0039](docs/adr/0039-a-budget-that-charges-what-is-held.md) |
| Certification | [0020](docs/adr/0020-certification-over-the-wire.md), [0022](docs/adr/0022-kill-clauses.md), [0050](docs/adr/0050-a-certifier-that-faces-hostile-connectors.md) |
| Testing and verification | [0003](docs/adr/0003-mutation-testing-before-push.md), [0014](docs/adr/0014-faults-concurrency-replay.md), [0052](docs/adr/0052-formal-verification-as-a-layer.md) |

## Security

nurt treats a connector as untrusted code unless it is compiled into the host and registered in
process with `Host::source::<C>()` (`Registry::trusted()` in `nurt-host`). `Host::trust_binaries`
runs a binary the operator states is trusted, with the host's own access. nurt treats everything
any connector sends as untrusted data. Until its hardening is complete, run only connectors you
trust. Report a vulnerability privately through the repository's
[Security tab](https://github.com/nurt-sh/nurt/security) and its "Report a vulnerability"
button, never in a public issue. [SECURITY.md](SECURITY.md) states the trust model and its limits.

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) and [STYLE.md](STYLE.md) before opening a pull request.
`main` is protected: changes land through pull requests with every review thread resolved, commit
messages follow Conventional Commits, and `just ready` passes before a push. Report a bug or ask a
question in [GitHub issues](https://github.com/nurt-sh/nurt/issues).

## Licence

Apache-2.0. See [LICENSE](LICENSE).
