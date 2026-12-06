# Simulation throughput

How fast the deterministic simulation checks seeds, and how long the jobs that run it take on CI.
Every figure names the commit it was measured at.

## Abstract

The nightly's rate check runs the exactly-once sweep over seeds 0 to 999 at 7.05 seeds a second
on a four-vCPU runner, at `bbf19fcfa`, against a floor of 2. A pull request's forty shards of
2 500 seeds each took 5.3 to 9.4 minutes of their 15 at `48f716480`, and the nightly's eighty
shards of 12 500 took 25.2 to 45.5 minutes of their 70 at `bbf19fcfa`. The simulation's code at
`bbf19fcfa` is `48f716480`'s: the commits between them change the SQL planner, the reference
SQLite destination and test helpers, none of which the simulation runs. No figure here was taken
on a laptop's cores; [Limits and open questions](#limits-and-open-questions) says what is open.

## The system under test

What the simulation runs, as far as it bears on time. The decisions are in ADRs
[0012](../adr/0012-typed-simulation.md) and [0014](../adr/0014-faults-concurrency-replay.md); the
code is in [`nurt-sim`](../../crates/nurt-sim).

- **The sweeps.** `just sim` runs three sweeps of seeds through faults, crashes and concurrent
  runs: the exactly-once sweep, the change sweep, and the exactly-once sweep's seeds whose streams
  transform, a tenth as many seeds, those that reach that path (`nurt_sim::picked`).
  `just sim-replay` runs each seed of both oracles twice and fails where the two runs differ.
- **Seeds side by side.** `for_each_seed` runs as many seeds at once as the cores hold, the
  host's unless `NURT_SIM_CORES` names a count: one thread a seed, eight a stress seed. Each
  seed's wall time is a line of `target/sim-timings/<sweep>.jsonl`, and the last line is the
  sweep's seeds a second.
- **Build.** The shards, the replay, the stress run and the rate check run the `sim` profile
  (optimised, with overflow checks and debug assertions kept) from the archive `just sim-archive`
  builds; the test job runs the dev profile.
- **On CI.** Each pull request runs a hundred thousand seeds as forty shards of 2 500, each
  shard's seeds side by side on its runner's four vCPUs. The nightly runs a million seeds as
  eighty shards of 12 500, a thousand seeds under coverage, a thousand seeds of both oracles
  twice, and the rate check (`just sim-rate`): the exactly-once sweep over seeds 0 to 999, the
  reference set, failing below a floor of 2 seeds a second.

## What the simulation is held to

What the simulation costs is held to these limits, in absolute terms, so what each change adds is
bounded in sum:

- The longest pull-request shard takes at most 12 of its 15 minutes.
- Each nightly shard stays within its 70 minutes.
- The reference set runs at the floor the nightly's rate check holds, 2 seeds a second, or above
  it.
- A change that would take a shard past its limit adds shards in the same change; no change raises
  a shard's time limit, or lowers the floor, to make room for its own work. A change that would
  take the reference rate below the floor makes the simulation cheaper elsewhere in the same
  change.
- A change that adds simulation work measures the reference set's rate and the longest
  pull-request shard, and states them here in place of the figures they replace; how they compare
  with its base goes in its pull request.

## Method

- **Runners.** GitHub's ubuntu-24.04 runners, four vCPUs; macos-15 for the macOS test job.
- **Job times** from the jobs API, from a job's start to its end: CI's run 47622474631 on
  `48f716480`, 2026-12-06, and the nightly's run 47517233551 on `bbf19fcfa`, 2026-12-05.
- **Test times** from nextest's `PASS` lines in the job logs: each sweep's test runs its seeds side
  by side and passes once, so its seeds over its time are its rate.

## Results

| Measure | Value | Commit |
|---|---|---|
| Reference set, the nightly's rate check | 7.05 seeds/s, 1 000 seeds in 141.8 s, against a floor of 2 | `bbf19fcfa` |
| Pull-request shards | 40 of 2 500 seeds, 5.3–9.4 min of 15 each | `48f716480` |
| Exactly-once sweep, a pull request's shard | 11.36 seeds/s median, 6.98–13.02 over 40 shards (2 500 seeds in 192.1–358.1 s) | `48f716480` |
| Change sweep, a pull request's shard | 27.81 seeds/s median, 17.33–30.70 over 40 shards (2 500 seeds in 81.4–144.3 s) | `48f716480` |
| Transforming streams' sweep, a pull request's shard | 20.8–45.5 s over 40 shards | `48f716480` |
| Nightly shards | 80 of 12 500 seeds, 25.2–45.5 min of 70 each | `bbf19fcfa` |
| Coverage run, nightly | 25.2 min of 60 | `bbf19fcfa` |
| Replay of both oracles, 1 000 seeds, nightly | 5.1 min of 30 | `bbf19fcfa` |
| Rate check job, nightly | 3.2 min of 30 | `bbf19fcfa` |
| Test job, ubuntu-24.04 | 25.7 min of 60 | `48f716480` |
| Test job, macos-15 | 25.0 min of 60 | `48f716480` |

- **The longest pull-request shard** took 9.4 minutes, within its 12.
- **The reference rate** is 3.5 times the floor.
- **Shards vary by a factor of two.** The forty shards' exactly-once rates span 6.98 to 13.02
  seeds a second on runners of one kind: what a shard's seeds draw decides how long they run, and
  the runners' speed varies.

## Where the time goes

A pull request's shard spends most of its time in the exactly-once sweep: 220 s at the median of
the forty, against 90 s for the change sweep and 30 s for the seeds whose streams transform. No
profile of a seed has been taken.

## Limits and open questions

- **No figure from a laptop.** The reference set has not been timed on four performance cores at
  `48f716480`; every figure here is a CI runner's, whose machine other tenants share.
- **One run of each.** Each figure is of one CI run and one nightly run; job times move from one
  run to the next with the runners.
- **No profile.** Where a seed's time goes, between the engine's work, the simulated network and
  the oracles' checks, is not measured.

## Reproducing

The reference set on four cores, failing below the floor:

```sh
taskset -c 0-3 just sim-rate 2 4
```

The three sweeps as the first pull-request shard runs them:

```sh
just sim "" 2500 0
```

Each sweep's seeds a second is the last line of `target/sim-timings/<sweep>.jsonl`. CI's figures
come from the jobs API (`gh api repos/nurt-sh/nurt/actions/runs/<run>/jobs`) and from the jobs'
logs (`gh run view <run> --job <job> --log`).
