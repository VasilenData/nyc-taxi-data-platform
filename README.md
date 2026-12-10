# NYC Taxi Data Platform

![NYC Taxi: a failed refresh, a valid dataset. Historical public data and local recovery exercises.](project-cover.svg)

[![CI](https://github.com/VasilenData/nyc-taxi-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/VasilenData/nyc-taxi-data-platform/actions/workflows/ci.yml)

**A batch pipeline where a bad refresh can never replace the last good dataset.** It turns inconsistent public NYC taxi records into reconciled analytics tables, keeps every rejected row with a reason, and publishes eight tables in one transaction.

[Explore the data](https://vasilendata.github.io/nyc-taxi-data-platform/explorer/) · [Watch failure and recovery in 74 s](https://vasilendata.github.io/demos/nyc-recovery/) · [Full evidence](docs/DETAILS.md)

## Result

- **31,593,944 rows** (TLC, Jan to Oct 2023): 30,694,510 valid facts plus 899,434 quarantined rows reconcile exactly ([run](measurements/full-quality-2026-11-15.json)).
- **A failed candidate changes nothing.** An exception or process death before commit leaves all nine consumer relations intact ([tests](tests/test_publication.py)).
- **Publication 22.8% faster** (median 31.311 s to 24.165 s, three alternating pairs) for 4.5% more CPU time. Local, publication-only ([method](docs/PUBLICATION_PERFORMANCE.md)).
- **30-day scheduled replay:** all 24 replays to Dec 10 completed, but GitHub launched them a median 8.7 h late, so 23 of 24 missed the 3-hour freshness check. The monitor caught scheduler lag, not a pipeline failure ([analysis](docs/OPERATING_HISTORY.md)).

```mermaid
flowchart TD
    A["NYC TLC monthly Parquet"] --> B["Dagster ingestion"]
    B --> C["DuckDB raw trips and lineage"]
    C --> D["dbt classification"]
    D --> E["Valid trips and fact table"]
    D --> F["Quarantine and rejection reasons"]
    E --> G["Candidate marts in build schema"]
    G --> P["Validate and commit one publication"]
    P --> O["main: last-good consumer tables"]
```

## Run it

Python 3.11+. Uses two bundled 15,000-row extracts; no download or cloud account.

```bash
git clone https://github.com/VasilenData/nyc-taxi-data-platform.git && cd nyc-taxi-data-platform
python -m venv .venv && source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m taxi_platform.sample            # build, check, publish
python -m taxi_platform.query quality     # query the published tables
pytest -q tests/test_pipeline.py::test_poisoned_month_trips_the_quality_gate   # corrupt 40% of fares, expect a failed run
```

## Decisions

1. **Quarantine, don't drop.** Every rejected row keeps its first failed rule, so input, valid and quarantined counts always reconcile and a failure can be investigated.
2. **One transaction for eight tables.** Consumers read `main.*` only. Publication copies all managed tables and version metadata in a single DuckDB transaction, so readers never see half a refresh. The cost is extra copy time and storage.
3. **Incremental by month, with a model-revision guard.** Only changed months are reclassified, but a changed SQL rule forces full reclassification so old rules cannot survive behind unchanged source timestamps.

## Limits

- Single-writer local DuckDB warehouse. Runs locally, in Docker and in CI. An AWS setup is written and statically validated but **not deployed**.
- Historical public data, not employer or customer data.
- AI-assisted build and review.

More: [full evidence and measurements](docs/DETAILS.md) · [what changes at 100x](docs/SCALING.md) · [runbook](docs/RUNBOOK.md) · [analyst guide](docs/ANALYST_GUIDE.md)

**Stack:** Python, SQL, Dagster, dbt, DuckDB, Docker, GitHub Actions.

[Vasilen Kanchev](https://github.com/VasilenData) · [Portfolio](https://vasilendata.github.io) · [LinkedIn](https://www.linkedin.com/in/vasilenkanchev/). Data: NYC Taxi and Limousine Commission trip records. Code: [MIT](LICENSE).
