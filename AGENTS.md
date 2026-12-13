# Working on nurt

Notes for coding agents. The code standard is in `CONTRIBUTING.md` and `STYLE.md` (how Rust is
written: imports, ownership, traits, locks, panics, naming) and enforced by `just lint`;
decisions and their reasons are in `docs/adr/`. Read those before changing code.

## Before you start

- Check the latest nightly run (`gh run list --workflow nightly.yml --limit 1`). A failing nightly
  is fixed before other work: its gates (the simulation's seeds and coverage, fuzzing, stress,
  the soak of spawned connectors, mutation testing, every Kani proof, the specs' model checking,
  the resident-memory check, and the Python wheel on every CPython from 3.11 to 3.15 and on
  free-threaded 3.14, on Linux and macOS) run nowhere else; pull requests test the wheel on 3.14
  on Linux and 3.11 on macOS alone.

## Before you push

- Run `just ready`: lint, tests, the examples' checks and tests, Kani's proofs and the specs
  where your change touches them, and mutation testing of your change. CI runs the rest of the
  pull-request gate (coverage, Miri, the simulation, macOS, instruction and allocation counts
  against main, and the proofs and specs again) but not mutation testing (ADR 0003), so a missed
  mutant is caught here, by a run of the `mutants` workflow, or by the nightly pass.
- A change that makes a case of `just instructions` take more than 2% more instructions or
  allocations than `main` names the case in an `Instructions-Accepted: <case>` trailer of the
  commit that does it, with the reason in the body; CI fails it otherwise. The counts need
  valgrind, so `just instructions` and `just ci` run on Linux only.
- `just mutants-diff` tests each changed crate's mutants against the packages whose tests can
  catch them; the nightly workflow runs the full pass, every mutant against the tests of every
  package that links its crate, over four nights (ADR 0003). Fix a mutant the nightly finds the
  next day, and when the crate's packages in `mutants-diff` missed it, add the package that
  caught it. `just mutants <crate>` runs one crate's part of the full pass.
- `gh workflow run mutants.yml --ref main -f ref=<branch>` tests a branch's mutants in CI, on
  demand, where a machine cannot spare the hours: the diff from the branch's merge-base with
  `origin/main` (`-f base=<ref>` names another), each changed crate's mutants in it against the
  tests of every package that links the crate, as the full pass tests them, which takes in
  `mutants-diff`'s packages. A missed mutant fails the run, and so does one whose tests time out,
  or a baseline that fails; the run's summary lists the mutants missed, and each shard uploads
  its `mutants.out`. A second run on the same branch replaces the one in flight.
- `gh workflow run nightly.yml --ref <branch> -f only=sims` runs one part of the nightly on a
  branch: `sims` (the simulation's shards, replay, stress run, rate check and coverage),
  `mutants` (the full mutation pass; `-f night=<0-3>` picks its quarter) or `fuzz`; `all`, the
  default, runs every part. A run holds at most 12 of the organization's 20 runners, so pull
  requests keep 8, but runs of different branches go on at once, each with its own 12: start a
  branch's run where it ends before the night of 03:17 UTC starts (ADR 0048).
- Test mutants on an otherwise idle machine: a test that times out counts its mutant as caught, so
  load hides survivors. Mutation builds carry no debug info and optimise dependencies, and four
  jobs' build directories (about 2 GB each) fit a 16 GB `/tmp`; use fewer jobs when memory is
  short. Do not set `CARGO_INCREMENTAL=0`: incremental builds make a run about a third faster.
- `main` is protected: changes land through pull requests, rebase-merged, with every review thread
  resolved. Commit messages follow Conventional Commits with body lines of at most 72 characters
  (`committed` checks them).

## Engine code

- Time, randomness, tasks and the count of cores come only from `Env` and `TaskScope`, so the
  engine runs under deterministic simulation. Clippy bans the direct calls in `nurt-engine`; do
  not work around it.
- Tests that involve time run on tokio's paused clock and must fail rather than hang: bound every
  wait.
- A simulation failure prints its seed; replay it with `just sim <seed>`.

## Lints

`cargo xtask lint` checks comments and code beyond clippy: banned words, tracker references
(a backlog's `D` and digits among them), one-sentence doc summaries, `biased;` in every
`select!`, one module in the braces of a `use`, no `mod.rs`. It checks the decision records too, those
of every directory named `adr` beneath `docs/`: none narrates a change or names a step of the
work, and no two share a number. The workspace's clippy lints require
`#[expect(.., reason = "..")]` instead of `allow`. Run `just lint` rather than guessing what they
accept. `cargo xtask lint --root <dir>` lints another repository the same way, with no
audited crate in it, and `cargo xtask shipped --root <dir> --package <package>=<binaries>` holds
the packages another repository ships to the engine's test surfaces, and to those
`--surface <package>=<features>` adds.

`unsafe` code lives in `nurt-fd` alone, which holds its two audited files and nothing else
(ADR 0048). Two checks hold that, and neither is enough alone:

- The compiler: every target's root file (a library's, a binary's, an example's, a test's, a
  bench's, a fuzz target's) starts with `#![forbid(unsafe_code)]`, and `cargo xtask lint` fails on
  one that does not. The compiler does not look inside a macro's definition, nor at what another
  crate's macro expands to.
- The lint: `cargo xtask lint` fails on `unsafe` wherever it is a token outside `nurt-fd`, a
  `macro_rules!` or `quote!` body included, on `include!`, and on a `#[path]` that is not a `.rs`
  file beneath its crate, so no code comes from a file the lint did not read.
