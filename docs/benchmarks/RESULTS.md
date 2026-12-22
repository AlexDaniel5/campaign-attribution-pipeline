# Benchmarks

Reproduce with `make benchmark SIZES="1000 10000 30000"` (add
`REPEATS=3` for ranges; the 100k size takes about 15 minutes and 4 GB of
RAM). Sizes are opportunities; leads, contacts, member rows and campaigns
scale with them. Each stage runs in its own process, so peak memory (max
RSS) is per stage. With `--repeats N` the benchmark refuses to report if
any repeat produced different data, so the timings below are of
identical work.

**Read the wall times with the load average beside them.** This machine
was shared with another heavy workload during these runs. The previous
round's code, which then recorded an 11 s dbt full build at 1k, took
16.5-17.2 s on this machine today at load 1.1-1.2; at load 4-9 the same
stage took 23-31 s. Timings from different rounds are therefore not
comparable, and differences under ~20% within this round are noise.
Memory, row counts and node ordering are stable across runs.

## Previous round: what was slow, and what measurably helped

Every change was found by profiling a real run and kept only if it made a
measured difference. Before/after pairs were run on the same machine and
the same simulated world.

| Bottleneck (how it was found) | Change | Before | After |
|---|---|---|---|
| Markov removal effects: one pure-Python Gauss-Jordan solve per campaign, O(n^4) (the 10k dbt build did not finish in a reasonable time) | closed form from one numpy matrix inverse, O(n^3) (`markov.py`); checked against the direct method in tests | 10k world, 402 campaigns: ~20 min (one solve 2.9 s x 403, extrapolated); 1k world: 0.12 s | 10k: 0.4 s; 100k, 4,032 campaigns: 7.5 s; 1k: 0.01 s, weights equal to 2e-16 |
| Generator: each journey filtered every campaign in Python (`cProfile`) | precomputed campaign windows and cumulative weights, numpy candidate filter, `slots=True` dataclasses; output bit-identical to the previous version (verified by comparing worlds, not a repository test) | 299k leads, 404 campaigns: 191.3 s, 498 MB | 25.9 s, 415 MB |
| Loader: per-value type checks in Python were ~95% of load time (`cProfile`) | land the file, let DuckDB validate it with `TRY_CAST` (`loader.py`) | 10k full load: 5.5 s, 1,128 MB peak | 4.0 s, 1,096 MB; 100k generate+load stage: 52.6 s -> 37.6 s; 100k daily load: 18.9 s -> 13.2 s |

Tried and not kept: `preserve_insertion_order = false` for loading cut
peak memory by 2% at 10k (1,146 -> 1,118 MB): not worth a setting.
These before/after pairs were measured in the previous round, on a
quieter machine; they are not comparable with the timings below.

## What changed in this round, measured

| Change | Why | Measured effect |
|---|---|---|
| **Streaming generation** (`extract.stream_extract`, `generator.Simulation`): one pass over leads, rows written straight to landing files, nothing kept per lead | the previous round's limit: generate + load needed ~11.5 GB at 100k, all of it the in-memory simulator | generate stage peak **180 MB at 100k** (was part of 11.5 GB); 299k leads: 56 MB through generation and 470 MB through load, against 1,168 MB in memory. Output equals the in-memory path table for table (`test_streaming.py`) |
| Streaming time cost | CSV rows written during generation instead of Python lists | 299k leads, back to back at load ~1.1: in-memory simulate + two extracts 37.6-45.2 s, streamed 49.1-52.7 s (+17-31%). The in-memory path writes the same landing CSV later, inside the load stage, so part of this moves rather than adds (not separated). ~20x less memory for ~25% more generation time is the trade, and only the benchmark and tests use the generator |
| **Shapley ground truth** in the generator (new evaluation basis) | journey-level truth independent of every attribution model | in-memory generation at 299k leads, same conditions: previous round's code 31.4-31.7 s, now 37.6-45.2 s (+19-43%). That code itself took 25.9 s in the previous round: the rest of the gap to the previous round is this machine, not the code |
| Two new evaluation marts (`fct_attribution_truth_sensitivity`, `fct_attribution_journey_accuracy`) | accuracy against all three truths | dbt full build at 1k: HEAD 16.5-17.2 s vs now 18.9-19.8 s, back to back at load ~1.1 (+10-15%) |
| numpy environment race fix (`campaign_attribution/__init__.py`) | the 100k full refresh failed with `KeyError: 'OPENBLAS_MAIN_FREE'` inside a dbt Python model | reproduced in 89/100 processes before, 0/100 after; regression test in `test_markov.py` |

## Findings

- **Memory is no longer limited by the simulator.** The largest stage is
  now the dbt daily run: 3.7 GB at 100k (dbt full build 3.4 GB, load
  1.6 GB, generate 0.18 GB). It grows roughly linearly with member rows
  (1.4 GB at 30k, 0.76 GB at 10k). DuckDB's buffers dominate it; the
  Markov model's share was not measured separately.
- **Generation time is now the slowest stage and the true scaling
  limit**: 52 s at 10k, 159 s at 30k, about 720 s at 100k (2.99M leads,
  one run at load 4.4), linear in leads,
  single-threaded pure Python. Parallelising it by lead would keep it
  deterministic (every lead draws from its own seeded stream), but it is
  a test-data generator, not part of the pipeline, so this was not done.
- **dbt stays nearly flat** from 1k to 30k: full build 17.4 s, 17.2 s,
  20.6 s (fixed per-node overhead dominates), and 36 s full build / 66 s
  daily run at 100k (one run, load 4.4).
- **Markov is the slowest node at scale**: 17.8 s in the 100k full build
  and 25.9 s in the daily run (12 s in the previous round on a quieter
  machine). A memory-efficient (sparse) Markov was considered and not
  built: its dense 4k x 4k matrix is 0.13 GB per copy, small against the
  3.4 GB stage peak, so a sparse version would save little memory; its
  measured cost is time (Python transition counting, profiled in the
  previous round).
- **The incremental daily run is not faster than a full refresh** in
  DuckDB at these sizes, as in the previous round; it is kept for
  correctness under late and corrected data (the reconciliation shows it
  equals a full refresh).
- **Every delivered member row reached `int_campaign_touches`** at every
  size (column *reached touches*).

## Limits

- 100k opportunities is the largest size measured, once, at load 4.4.
  Extrapolating linearly, 1M opportunities would need ~37 GB for the dbt
  stages on DuckDB with default settings and ~2 hours to generate; not
  tested. Real ingestion reads files and does not pay the generation cost.
- One machine, shared; no confidence intervals on timings.

## Raw results

Machine: Linux x86_64, 16 CPUs. Python 3.14.4, DuckDB 2.0.1, dbt threads 4. Seed 42. 1-3 run(s) per size (one load average per run), median (min-max) wall time. Generated by `python -m campaign_attribution.benchmark`.

### Wall time per stage

| opportunities | leads | campaigns | member rows | generate | load | dbt full build | daily run (incremental) | dbt full refresh | report | warehouse | load average |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,001 | 29,900 | 40 | 79,751 | 6.3s (5.5-6.8) | 0.8s (0.7-0.9) | 17.4s (16.6-20.9) | 18.2s (15.8-20.1) | 18.2s (17.4-29.0) | 0.4s (0.4-0.5) | 19 MB | 1.1, 1.3, 1.4 |
| 10,086 | 299,000 | 404 | 857,807 | 52.4s (47.9-53.5) | 1.6s (1.4-1.7) | 17.2s (16.6-18.8) | 19.9s (19.8-20.7) | 18.2s (17.6-19.3) | 0.4s (0.3-0.4) | 79 MB | 2.3, 1.9, 1.8 |
| 32,559 | 897,000 | 1,211 | 2,631,361 | 159.1s (154.7-169.1) | 3.9s (3.7-4.2) | 20.6s (16.6-22.5) | 26.2s (24.8-27.5) | 21.6s (20.7-22.1) | 0.4s (0.4-0.4) | 204 MB | 2.6, 3.4, 2.9 |
| 106,659 | 2,990,000 | 4,038 | 8,695,199 | 720.3s | 7.4s | 35.6s | 65.7s | 47.7s | 0.6s | 584 MB | 4.4 |

### Peak memory (max RSS) per stage

| opportunities | generate | load | dbt full build | daily run | dbt full refresh | report |
|---:|---:|---:|---:|---:|---:|---:|
| 1,001 | 52 MB | 149 MB | 344 MB | 377 MB | 365 MB | 82 MB |
| 10,086 | 63 MB | 520 MB | 579 MB | 752 MB | 684 MB | 85 MB |
| 32,559 | 90 MB | 967 MB | 1,160 MB | 1,366 MB | 1,191 MB | 91 MB |
| 106,659 | 180 MB | 1,582 MB | 3,372 MB | 3,692 MB | 3,437 MB | 178 MB |

### Daily run breakdown (first run)

| opportunities | member rows delivered | reached touches | checkpoint | load | dbt build | slowest nodes in the daily run |
|---:|---:|---:|---:|---:|---:|---|
| 1,001 | 1,882 | 1,882 | 0.1s | 0.3s | 18.0s | int_markov_campaign_weights 0.9s, snp_opportunities 0.5s, int_campaign_touches 0.4s, fct_attribution_u_shaped 0.3s |
| 10,086 | 17,392 | 17,392 | 0.4s | 1.1s | 17.5s | int_markov_campaign_weights 2.0s, int_campaign_touches 0.7s, snp_opportunities 0.5s, snp_campaigns 0.4s |
| 32,559 | 43,502 | 43,502 | 0.7s | 2.3s | 23.0s | int_markov_campaign_weights 5.4s, int_campaign_touches 1.6s, snp_opportunities 0.8s, fct_attribution_journey_accuracy 0.7s |
| 106,659 | 146,089 | 146,089 | 2.8s | 9.2s | 51.1s | int_markov_campaign_weights 25.9s, int_campaign_touches 3.8s, fct_attribution_journey_accuracy 2.3s, fct_campaign_funnel 1.9s |

### Slowest nodes, full build (first run)

- 1,001 opportunities: int_markov_campaign_weights 1.1s, int_campaign_touches 0.5s, fct_attribution_last_touch 0.4s, fct_attribution_markov 0.4s, fct_attribution_time_decay 0.4s, snp_opportunities 0.3s
- 10,086 opportunities: int_markov_campaign_weights 1.6s, int_campaign_touches 0.4s, channel_mapping 0.3s, opportunity_stage_probabilities 0.3s, dbt_utils_source_unique_combination_of_columns_simulation_sim_opportunity_truth_opportunity_id__campaign_id (test) 0.2s, snp_opportunities 0.2s
- 32,559 opportunities: int_markov_campaign_weights 3.2s, int_campaign_touches 0.5s, fct_campaign_attribution_roi 0.5s, fct_campaign_funnel 0.3s, dbt_utils_accepted_range_int_lead_journeys_path_length__1 (test) 0.2s, fct_attribution_credits 0.2s
- 106,659 opportunities: int_markov_campaign_weights 17.8s, int_campaign_touches 1.0s, fct_campaign_funnel 0.9s, dbt_utils_accepted_range_int_lead_journeys_path_length__1 (test) 0.9s, unique_int_lead_journeys_lead_id (test) 0.8s, fct_attribution_credits 0.8s
