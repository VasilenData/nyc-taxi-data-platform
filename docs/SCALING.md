# What changes at 100x

A design note, not a measurement. Today's full run is 31.6 million rows in about 107 to 141 s on one machine. At 100x (about 3 billion rows) these are the parts that break first and what I would change.

| Part | Today | Breaks at 100x because | Change |
|---|---|---|---|
| Warehouse | One local DuckDB file, single writer | One machine's disk and memory; no concurrent readers during publication | Parquet or Iceberg tables on object storage, queried by DuckDB, Athena or Trino. The Iceberg comparison in [ICEBERG.md](ICEBERG.md) is the starting point |
| Publication | Copy eight tables in one transaction | Copy time grows with data (today 24 to 31 s) | Swap snapshot pointers instead of copying: Iceberg commits or a view switch, so publication cost stays flat |
| Classification | Incremental per month | Fine, but a rule change reclassifies all history | Keep the month partition, run months in parallel, and make full reclassification a planned backfill with its own budget |
| Quality gates | Every reporting grain reconciled in one pass | Single-pass scans get slow | Push counts and sums into the load step per partition and reconcile partition totals |
| Scheduling | GitHub Actions cron | Measured: launches a median 8.7 h late | An external scheduler or Dagster's own daemon with an SLA alert, so the freshness check tests the pipeline, not the queue |

What stays the same: quarantine with reasons, one atomic publication, and the reconciliation identity (input = valid + quarantined). Those are the guarantees; the engine under them can change.
