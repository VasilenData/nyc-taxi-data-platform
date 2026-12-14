# What changes at 100x

A design note, not a measurement. Today's full run is 31.6 million rows in 72 s on four pinned CPUs, one local run ([measurement](../measurements/publication-swap-2026-12-12.json)). At 100x (about 3 billion rows) these are the parts that break first and what I would change.

| Part | Today | Breaks at 100x because | Change |
|---|---|---|---|
| Warehouse | One local DuckDB file, single writer | One machine's disk and memory; only one writer is supported | Parquet or Iceberg tables on object storage, queried by DuckDB, Athena or Trino. The Iceberg comparison in [ICEBERG.md](ICEBERG.md) is the starting point |
| Publication | Build and validate a `release_<run_id>` schema, then switch eight `main` views in one transaction. Done: 11 to 16 s of copying became a 3.5 to 5.5 ms swap (3 runs each) | Validation still scans the whole candidate, so it grows with data | Validate only changed months and reuse checked aggregates for the rest |
| Classification | Incremental per month | Fine, but a rule change reclassifies all history | Keep the month partition, run months in parallel, and make full reclassification a planned backfill with its own budget |
| Quality gates | Every reporting grain reconciled in one pass | Single-pass scans get slow | Push counts and sums into the load step per partition and reconcile partition totals |
| Scheduling | GitHub Actions cron | Measured: 28 runs launched a median 9.2 h late | An external scheduler or Dagster's own daemon with an SLA alert, so the freshness check tests the pipeline, not the queue |

What stays the same: quarantine with reasons, one atomic publication, and the reconciliation identity (input = valid + quarantined). Those are the guarantees; the engine under them can change.
