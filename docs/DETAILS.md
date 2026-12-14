# NYC Taxi Data Platform: full evidence

The README is the short version. This page preserves the historical evidence and adds the current release-schema publication design and its full-data measurement.

**Operating status:** Runs locally, in Docker and in CI. An AWS sandbox with scoped roles and query scan controls is prepared and statically validated; actual cloud deployment and a continuously operated production service have not been demonstrated.

**Operating evidence:** A [dated 30,000-row local replay](OPERATING_HISTORY.md) records a refused candidate, preservation of all nine consumer relations, independent read-only detection, verified local inbox notices and recovery. The bounded daily replay and separate schedule monitor target **15 November–14 December 2026** from the default branch. [Actual workflow runs](https://github.com/VasilenData/nyc-taxi-data-platform/actions/workflows/operating-replay.yml) establish the history; no multiweek operation or email delivery is inferred from the configured schedule. **Interim finding (13 Dec):** GitHub created 28 runs for the first 29 daily slots, a median 9.2 h after the due time; 27 started after the 3-hour freshness deadline and one slot never ran. All 27 replays that ran published in under 11 seconds with a matching warehouse. The red runs are the monitor catching scheduler lag, not a pipeline failure. Since 14 December the checker records a late launch as a `scheduler_delayed` warning and keeps pipeline misses red ([analysis](OPERATING_HISTORY.md#interim-finding-13-december-2026-the-scheduler-not-the-pipeline-misses-the-deadline)).

**View the result:** [current release-schema before/after measurement](../measurements/publication-swap-2026-12-12.json) · [historical copy-order experiment](PUBLICATION_PERFORMANCE.md) · [full-data pipeline measurement](../measurements/full-2026-11-12-final.json) · [correction and recovery exercise](CHANGE_MANAGEMENT.md) · [verified serving-backup restoration](CLOUD_CONTROLS.md)

**Inspect the engineering:** [atomic publisher](../taxi_platform/publication.py) · [reviewable change plans](../taxi_platform/change_plan.py) · [failure tests](../tests/test_publication.py) · [AWS access and cost controls](../cloud/aws/template.json)

## Results at a glance

**15 November quality hardening:** reject non-finite source measures and reconcile
every daily-borough/hourly reporting grain before publication. Hand-computed
counterexamples show that changed revenue and balanced between-borough errors
previously passed global counts; the new gate refuses them while preserving all
nine consumer relations. [Contract, reproduced failures and scope](QUALITY_CONTRACT.md).
A [new 31,593,944-row local run](../measurements/full-quality-2026-11-15.json) passed
the changed contract: 30,694,510 valid facts plus 899,434 quarantined rows reconcile
exactly. Its single 106.544-second run is correctness evidence, not a comparative
speed claim. The dated timings below precede these additional checks.

**14 November publication comparison:** on the same prepared 31.6-million-row workload, allowing unordered table copies reduced median publication wall time from **31.311 s to 24.165 s (22.8%)** across three alternating measured pairs. All eight tables and version metadata passed checks after every run, and rollback/reader-snapshot protections remain tested. The trade-off was **4.5% more CPU time, 0.8% more sampled peak RSS and 1.8% larger checkpointed files**. This is a historical local publication-only result for the table-copy design, not an end-to-end or cloud speedup. [Historical method and results](PUBLICATION_PERFORMANCE.md) · [raw evidence](../measurements/publication-order-2026-11-14.json).

**12 December release-schema publication measurement:** on 31,593,944 January to October rows with identical source-file hashes, the pre-change run took **89.1 s end to end** and **16.9 s in publication**, of which **16.1 s** was copying eight tables. The new run took **72.4 s end to end** and **0.48 s in publication**: 0.40 s of validation and a 5 ms eight-view swap. Both runs pinned four CPUs, used a 4 GB DuckDB limit and passed the same reconciliation (30,694,510 valid plus 899,434 quarantined) and all 21 quality checks. One run before and one after, OS page cache not cleared: an observed 19% pipeline and 97% publication-step reduction. Exact values are in the JSON. [Comparison JSON](../measurements/publication-swap-2026-12-12.json) · [after-run log](../measurements/publication-swap-2026-12-12.log).

**13 December repeat:** two more interleaved runs per version on the same input. Medians of three: publication **11.37 s to 0.351 s** (96.9% less; every after-run under 0.5 s, every before-run over 11 s) and full pipeline **68.1 s to 52.6 s** (22.8% less; faster in all three pairs). All runs passed the 21 quality checks and the reconciliation. Run 1 was slower on both versions because it ran in a different session on a shared host, so compare within pairs. Local only, page cache not cleared. [Three-run table and files](../measurements/publication-swap-repeat-2026-12-13/).

Each run builds and validates a run-specific `release_<run_id>` schema. The publisher switches the eight stable `main.*` relation names to views over that schema and updates the current-version row within one DuckDB transaction. It retains two release schemas total, the active release and its immediate predecessor. To roll back in the configured warehouse, run `python -m taxi_platform.publication --rollback --database data/warehouse.duckdb`; the command switches the views transactionally and records an audit action.

Measured **12 November 2026**, including staged validation and publication of all eight consumer tables, in a new warehouse:

| Dataset | Input rows | Valid fact rows | Quarantined rows | Pipeline wall time | Evidence |
|---|---:|---:|---:|---:|---|
| Full January–October 2023 TLC files | 31,593,944 | 30,694,510 | 899,434 (2.85%) | 140.638 s | [JSON](../measurements/full-2026-11-12-final.json) · [run log](../measurements/full-2026-11-12-final.log) |

The publication phase took **33.074 s**, including **31.976 s** copying the eight tables and **0.196 s** revalidating publication predicates. Sampled aggregate pipeline RSS peaked at **4.58 GiB**; the final checkpointed warehouse was **8.55 GiB** (raw, build and consumer tables together). The run passed dbt tests, all three platform asset checks and independent input/raw/valid/quarantine/fact reconciliation. These are historical public-data project results, not employer production or customer-usage metrics.

This was a local Windows run, with a **4 GB DuckDB budget separately for ingestion and dbt**, four dbt threads, an existing manifest and a warm input cache. The budget is not a total RSS cap; sampling can miss short peaks or double-count shared pages. Source preparation and downloads are outside the timer; ingestion's integrity checksums are inside it. The [November 8 measurement](../measurements/full-2026-11-08.json) used different code and a Linux environment, so the two timings do not establish a speedup or regression. See [measurement boundaries and reproduction](BENCHMARKS.md).

The [six-scenario maintenance exercise](CHANGE_MANAGEMENT.md) additionally demonstrates a January-only correction without changing February's classifier output, rejected schema and quality failures, preserved consumer tables, recovery, and an actual rule change reclassifying both months without reloading their sources. A [seven-scenario stale-plan exercise](change-plan-drift-2026-11-12.json) verifies that same-count edits to raw, incremental or published data invalidate a reviewed plan, while row-order-only changes remain valid. An optional [Iceberg comparison](ICEBERG.md) executes snapshot time travel, rollback and aborted publication on a clearly labelled five-row fixture; its single-table scope is separate from the main eight-table transaction.

## The problem

Raw trip files contain invalid distances, negative fares, impossible durations, missing timestamps and other inconsistencies. Silently dropping those rows makes analytics difficult to reconcile and failures difficult to investigate.

This pipeline preserves raw records, classifies each rejected row by its first failed rule, and builds a fact table and marts from valid records. Its CLI reports a failed run when reconciliation, rejection-rate or coverage checks fail.

## Architecture

```mermaid
flowchart TD
    A["NYC TLC monthly Parquet"] --> B["Dagster ingestion"]
    B --> C["DuckDB raw trips and lineage"]
    C --> D["dbt classification"]
    D --> E["Valid trips and fact table"]
    D --> F["Quarantine and rejection reasons"]
    E --> G["Candidate marts in release schema"]
    G --> P["Validate and switch eight views"]
    P --> O["main: views to last-good release"]
    C --> H["Run-level quality checks"]
    E --> H
    F --> H
```

- **Ingestion:** reloads a month transactionally without accumulating a second copy; empty or failed replacements roll back to the previous data. Requires the top-level fields used by trip identity, classification and published metrics before replacing a month; historical optional fee fields remain nullable. Records source month, filename and timestamp, plus an append-only `audit.source_loads` entry with the source SHA-256, byte size, logical schema and absent optional fields in the same transaction. Failed schema checks, changed source bytes or failed audit writes preserve the previous rows and successful load history. Hashing before and after ingestion detects ordinary file changes; use immutable input files and a single loader. Older loads are not retroactively fingerprinted.
- **Transformation:** an incremental dbt classifier compares load versions per month, including corrected versions with older timestamps. Each run seeds that classifier into its own release schema so unchanged months can be reused; a changed model revision forces full reclassification of loaded history, preventing old rules from persisting behind unchanged source timestamps. The fact table has an enforced column/type contract and joins the zone lookup seed.
- **Consumption:** marts summarize daily borough activity, hourly demand and data quality in the same run-specific release schema.
- **Quality:** reconciliation includes output-only months as well as raw months, so stale valid or quarantined data cannot hide behind a raw-side join. Reconciliation, rejection-rate and coverage checks validate the candidate release schema. A downstream publication asset repeats those gates and independently reconciles every daily-borough/hourly reporting grain and metric against candidate facts, then switches the eight stable `main` relations to views over the release schema and updates version metadata in one DuckDB transaction. CLI, UI and scheduled transform jobs use this same path.

## Run the sample

Use Python 3.11 or later. This persistent starter uses exactly two bundled 15,000-row extracts and requires no TLC download or cloud account. It leaves a queryable warehouse and verified analyst package. [Open the static explorer](https://vasilendata.github.io/nyc-taxi-data-platform/explorer/) for date/borough filters, comparison periods and downloads without installing anything.

```bash
git clone https://github.com/VasilenData/nyc-taxi-data-platform.git
cd nyc-taxi-data-platform
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m taxi_platform.sample
python -m taxi_platform.query boroughs
python -m taxi_platform.query quality
python -m taxi_platform.sample
```

On Windows, activate the environment with `.venv\Scripts\Activate.ps1` in PowerShell.

Open the Dagster UI with Docker:

```bash
docker compose up --build
# http://localhost:3000
```

The starter ignores inherited `TAXI_*` overrides and verifies the exact bundled bytes. It retains `data/sample-workspace/warehouse.duckdb`, its execution receipt and a CSV/JSON/Parquet analyst package. The second run validates and reuses that complete snapshot without loading duplicate rows. Choose a new `--output` directory after changing source or model files. [SQL recipes, data contract, failure handling and verification](ANALYST_GUIDE.md).

The sample contains 29,326 valid trips and 674 quarantined records from historical January/February 2023 extracts, with incomplete trip coverage and borough/date gaps. It is not a representative estimate of NYC demand. Recorded total amount is `sum(total_amount)`, not net revenue or driver earnings.

For a disposable timed measurement, `python scripts/benchmark.py --dataset sample --output measurements/local-sample.json` still writes a receipt/log and deletes its temporary warehouse. Use a new evidence filename for each measurement.

For a full-data run, follow [the benchmark commands](BENCHMARKS.md#full-januaryoctober-2023-data). Full mode requires every requested input file in the full-data directory and prevents the loader's automatic fallback to bundled samples. Verify the recorded row counts and checksums when reusing files. For ordinary runs, `TAXI_DATA_DIR` selects the input directory, `TAXI_DB` selects the warehouse, and `TAXI_DUCKDB_MEMORY_LIMIT` optionally caps ingestion/dbt memory.

## Evidence to inspect

| Engineering question | Where to look |
|---|---|
| Can a month be reloaded without double-counting? | [Transactional monthly loader](../taxi_platform/ingest.py) and [rerun integration test](../tests/test_pipeline.py) |
| Will a bad replacement destroy the previous load? | [Empty-input and failed-insert rollback tests](../tests/test_ingest.py); [out-of-order correction integration test](../tests/test_pipeline.py) |
| Are invalid rows handled deliberately? | [Classification rules](../dbt/models/staging/stg_trips_classified.sql) and [quarantine model](../dbt/models/staging/trips_quarantine.sql) |
| Does a failed check actually fail the CLI run? | [Quality checks](../taxi_platform/checks.py), [runner](../run_pipeline.py) and the poisoned-month test in [integration tests](../tests/test_pipeline.py) |
| Can the results be reproduced? | [Benchmark runner](../scripts/benchmark.py), [measurement guide](BENCHMARKS.md), [CI workflow](../.github/workflows/ci.yml) and [Dockerfile](../Dockerfile) |
| Can a failed candidate replace consumer tables? | [Transactional publisher](../taxi_platform/publication.py), [view-swap, rollback, retention and process-exit tests](../tests/test_publication.py) and poisoned-month integration test |
| How fast is current release publication? | [Full-data before/after measurement](../measurements/publication-swap-2026-12-12.json), [after-run log](../measurements/publication-swap-2026-12-12.log) and reader-snapshot tests |
| What did the earlier copy-order experiment measure? | [Historical repeated comparison and trade-offs](PUBLICATION_PERFORMANCE.md) and [source-hashed measurements](../measurements/publication-order-2026-11-14.json) |
| Can missed or failed replays be detected and recovered? | [Operating contract, actual local history and alert receipts](OPERATING_HISTORY.md), [independent checker](../taxi_platform/operations.py), and [schedule coverage tests](../tests/test_replay_schedule.py) |
| Can another engineer operate it? | [Runbook: failed checks, backfills and corrected files](RUNBOOK.md) |
| Can a SQL rule change leave stale history? | [Model revision guard](../taxi_platform/revision.py), [plan/apply tests](../tests/test_change_plan.py) and [executed change exercise](CHANGE_MANAGEMENT.md) |
| What does table-format rollback actually cover? | [Optional Iceberg comparison and measured limits](ICEBERG.md) |

The failure-injection test corrupts roughly 40% of a sample month's fares and requires a non-zero pipeline exit:

```bash
pytest -q tests/test_pipeline.py::test_poisoned_month_trips_the_quality_gate
```

## Decisions and current limits

- DuckDB provides a credential-free local warehouse and fast CI. Warehouse-specific cloud deployment and tuning have not been demonstrated here.
- Incremental classification operates at monthly partition level: a changed month is reprocessed as a whole. Fact and mart models are rebuilt by dbt.
- Invalid records remain available in quarantine with their first rejection reason; they are not silently discarded.
- Consumers keep reading the stable `main.*` names, now views over the active `release_<run_id>` schema. Each transform builds its candidate in an isolated schema. A successful transaction switches all eight views and version metadata together; failed candidates never replace the prior publication.
- The publisher retains two release schemas total: the current release and its immediate predecessor. The `--rollback` command switches back to that predecessor and writes a rollback audit action. Older releases and failed candidate schemas are removed after a later successful publication.
- This remains a single-writer local DuckDB warehouse, not a concurrent multi-process serving database. Readers needing one version across multiple queries must use a read transaction. The view switch itself is independent of table size; candidate validation still scans data and remains data-dependent. This is not a cloud serving layer.
- CI uses the 30,000-row sample and retains its benchmark artifact for 14 days. The checked-in 31.6-million-row measurement is a separate full-data run.

## Cloud controls and serving recovery

The [cloud extension](CLOUD_CONTROLS.md) provides private versioned S3, distinct release-publisher and aggregate-query roles, encrypted Athena results and an enforced per-query scan cutoff. Both catalog roles are scoped to the selected release's two aggregate tables; the analyst can also read its commit manifest. An explicit byte-budgeted uploader verifies remote checksums before registering immutable release tables.

A [read-only acceptance verifier](../taxi_platform/cloud_acceptance.py) checks the assumed query role, enforced workgroup settings, trusted manifest, aggregate object hashes and exact catalog definitions without starting a query. The usage ledger includes failed/cancelled query scans and preserves missing counters as unknown. The [dated offline evidence](cloud-controls-2026-11-13.json) records four baseline regressions and a partition-drift finding resolved after AI cross-review. Infrastructure validation and SDK-boundary tests run in CI; **AWS deployment, live IAM denial tests and cloud query measurements remain unexecuted**. Mocked service responses establish program behavior, not effective AWS access or operating history.

The executed [local backup exercise](cloud-readiness-2026-11-12.json) restored all eight published tables plus their version record from a 3.76 MB Parquet bundle, with zero row differences, identical schemas and passing reconciliations over the 30,000-row sample. Failure tests cover corrupt bundles and abrupt process death during transactional restoration. This is a serving-data backup, not a backup of raw ingestion state or a full-data recovery benchmark.

The [two-query experiment](CLOUD_EXPERIMENT.md) now has an offline plan generator and explicit execution runner: exact account/region/release binding, a bounded fact-read denial probe, local-Parquet reconciliation, idempotent submission and failure journals. Catalog resume checks also reject altered release metadata and formats. These behaviors are verified with local fixtures and mocked SDK responses. The next step still requires an actual account, region and numeric budget: execute the reviewed plan, verify real permissions and record usage, charges and maintenance. **No cloud run or operating history is claimed.**

## Extension: observed pickup forecasting and planning replay

[Forecasting evidence and contract](FORECASTING.md) · [Measured report](forecast/index.html) · [Per-prediction CSV](forecast/predictions.csv)

A separate module aggregates **19.49 million records from six complete TLC files** into 263 zone/day series. A fixed Poisson boosting model competes with a weekly seasonal baseline, with March selection, April interval calibration and a **May–June holdout of 16,043 zone-days**. Observed MAE was **40.23 versus 45.35 pickups per zone-day (11.3% lower)**; learned interval coverage was **88.2% against a 90% target**. The report retains monthly/zone errors, source and artifact checksums, and an explicitly hypothetical capacity-allocation scenario.

This is next-day **historical replay**, assuming prior-day counts are available; monthly public TLC publication cannot feed it live. It forecasts recorded pickups, not unmet demand. Run `python -m taxi_forecast --panel data/forecast/daily_pickups_2023_h1.csv --output /tmp/forecast` after installing `requirements-forecast.txt`. Pipeline measurements above are separate from this modeling run.

