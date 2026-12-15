# Data model

**One question drives the model: which trips are valid, and can a bad refresh ever reach a consumer?** The pipeline keeps raw lineage, assigns each row one first-failed rule, and builds facts and summaries from accepted trips. Consumers read stable `main` relations, not an in-progress candidate.

Full-data receipt: **31,593,944** raw TLC rows = **30,694,510** valid facts + **899,434** quarantined rows, Jan-Oct 2023 ([measurement JSON](../measurements/full-quality-2026-11-15.json)).

```mermaid
erDiagram
  raw_trips ||--o{ stg_trips_classified : "_source_month + _loaded_at"
  stg_trips_classified ||--o| stg_trips : "_source_month + trip_id"
  stg_trips_classified ||--o| trips_quarantine : "_source_month + trip_id"
  stg_trips ||--|| fct_trips : "_source_month to source_month + trip_id"
  taxi_zone_lookup ||--o{ fct_trips : "LocationID = pickup_zone_id"
  taxi_zone_lookup ||--o{ fct_trips : "LocationID = dropoff_zone_id"
  mart_daily_borough ||--o{ fct_trips : "pickup_date + pickup_borough"
  mart_hourly_demand ||--o{ fct_trips : "pickup_dow + pickup_hour"
  mart_data_quality ||--o{ trips_quarantine : "source_month to _source_month + reject_reason"
```

## The key idea: classify once, keep both outcomes

`stg_trips_classified` keeps every raw row and stores its first failed validation in `reject_reason`. `stg_trips` selects rows with no rejection; `trips_quarantine` selects rows with a rejection. This makes monthly input, valid, and rejected counts reconcilable instead of silently dropping bad data ([classifier](../dbt/models/staging/stg_trips_classified.sql), [valid trips](../dbt/models/staging/stg_trips.sql), [quarantine](../dbt/models/staging/trips_quarantine.sql)).

`trip_id` hashes vendor, pickup/drop-off times and zones, distance, fare, and total amount. Duplicate occurrences within a source month are retained in classification and rejected after the first occurrence. The classifier's dbt `unique_key` is `_source_month`, a replacement unit for incremental batches, not a row-level primary key ([classifier SQL](../dbt/models/staging/stg_trips_classified.sql)).

## Tables

| Model/Table | Grain: one row per | Key (tested or enforced, and how) | Materialized/stored as |
|---|---|---|---|
| `raw.trips` | Imported TLC source record in a loaded month | No row key declared; `_source_month`, `_source_file`, `_loaded_at` provide load lineage | DuckDB table; a month is transactionally replaced on reload ([source](../dbt/models/sources.yml), [loader](../taxi_platform/ingest.py)) |
| `taxi_zone_lookup` | Seed lookup record | `LocationID` is the join key; no uniqueness test is declared in the model schema | dbt seed table in the candidate release ([seed](../dbt/seeds/taxi_zone_lookup.csv), [project config](../dbt/dbt_project.yml)) |
| `stg_trips_classified` | Raw row, with its first rejection reason or null | `_source_month` is the incremental batch key; `trip_id` is not unique-tested because duplicate occurrences are intentionally represented | Incremental table with delete+insert by month ([SQL](../dbt/models/staging/stg_trips_classified.sql), [tests](../dbt/models/staging/schema.yml)) |
| `stg_trips` | Valid classified trip | Candidate identity is `_source_month + trip_id`; uniqueness is checked downstream on the fact | dbt view in the candidate release ([SQL](../dbt/models/staging/stg_trips.sql), [dbt config](../dbt/dbt_project.yml)) |
| `trips_quarantine` | Rejected classified trip | No unique row key; rejected duplicate rows remain visible with their reason | dbt view in the candidate release ([SQL](../dbt/models/staging/trips_quarantine.sql), [dbt config](../dbt/dbt_project.yml)) |
| `fct_trips` | Valid trip with derived date, hour, duration, speed, and zone labels | `source_month + trip_id`; `trip_id`, `source_month`, and `pickup_at` are tested not null, and a singular test checks uniqueness per month; dbt enforces the column/type contract | dbt table in the candidate release ([SQL](../dbt/models/marts/fct_trips.sql), [schema](../dbt/models/marts/schema.yml), [unique test](../dbt/tests/assert_trip_id_unique_per_month.sql)) |
| `mart_daily_borough` | Pickup date and pickup borough, with `Unknown` for an unmapped borough | `pickup_date + pickup_borough`, defined by `GROUP BY`; the publisher checks grain keys and metrics against facts | dbt table in the candidate release ([SQL](../dbt/models/marts/mart_daily_borough.sql), [publisher contract](../taxi_platform/mart_contract.py)) |
| `mart_hourly_demand` | Pickup weekday and pickup hour | `pickup_dow + pickup_hour`, defined by `GROUP BY`; publisher validates keys and metrics against facts | dbt table in the candidate release ([SQL](../dbt/models/marts/mart_hourly_demand.sql), [publisher contract](../taxi_platform/mart_contract.py)) |
| `mart_data_quality` | Source month and first rejection reason, or `none` when no rows were rejected | `source_month + reject_reason`, defined by grouped raw and quarantine inputs; no separate unique test is declared | dbt table in the candidate release ([SQL](../dbt/models/marts/mart_data_quality.sql), [schema](../dbt/models/marts/schema.yml)) |

## Checks beyond column tests

- The classifier unit test checks that the first failed rule wins; schema tests constrain rejection labels, ranges, required values, and zone relationships ([unit test](../dbt/models/staging/unit_tests.yml), [staging schema](../dbt/models/staging/schema.yml), [mart schema](../dbt/models/marts/schema.yml)).
- A full-outer monthly reconciliation requires raw rows to equal valid plus quarantined rows, including months present on only one side ([singular test](../dbt/tests/assert_raw_equals_valid_plus_rejected.sql), [runtime predicate](../taxi_platform/quality.py)).
- Fact row counts must match valid staging rows, and fact trip IDs must be unique within source month ([fact test](../dbt/tests/assert_fact_matches_valid.sql), [unique test](../dbt/tests/assert_trip_id_unique_per_month.sql)).
- Blocking checks require reconciliation, a per-month reject-rate ceiling (configurable, default 10%), and fact coverage for every raw month ([checks](../taxi_platform/checks.py), [quality logic](../taxi_platform/quality.py), [setting](../taxi_platform/config.py)).
- Before publication, daily-borough and weekday-hour outputs are independently recomputed from candidate facts. Missing or extra groups, duplicate keys, changed counts, non-finite metrics, and metric differences beyond the documented tolerance refuse the release ([contract](../taxi_platform/mart_contract.py), [quality contract](QUALITY_CONTRACT.md), [publisher](../taxi_platform/publication.py)).

## How history is kept

The loader replaces a whole raw month inside a transaction instead of appending a second copy. It validates required source columns, checks the source fingerprint before and after loading, and writes load lineage and an audit record with the same commit. An empty or failed replacement rolls back ([loader](../taxi_platform/ingest.py)).

The incremental classifier compares each raw month and load timestamp with the processed version. A changed or corrected month is reprocessed as a unit; other months are seeded from the prior release. This per-month check handles corrected loads even when timestamps arrive out of order ([classifier](../dbt/models/staging/stg_trips_classified.sql), [release seeding](../taxi_platform/publication.py)).

A changed dbt model signature triggers `dbt build --full-refresh`, so rule changes reclassify retained raw history even when source timestamps are unchanged. Fact and mart models rebuild in full. Reviewed correction plans bind source bytes and warehouse state before applying a reload ([revision guard](../taxi_platform/revision.py), [Dagster assets](../taxi_platform/assets.py), [change procedure](CHANGE_MANAGEMENT.md)).

Each Dagster run builds into its own `release_<run_id>` schema. The publisher validates that candidate, then in one DuckDB transaction switches the stable `main` relations to views over the release, records version metadata, and prunes old releases. A failure rolls back the view changes and metadata together; published release schemas cannot be reused ([schema naming](../taxi_platform/schema.py), [publisher](../taxi_platform/publication.py), [architecture](DETAILS.md)).

The publisher retains the active release and its immediate predecessor for rollback. The bundled sample starter also verifies and reuses a complete unchanged snapshot on repeat runs instead of loading duplicate rows ([retention and rollback](../taxi_platform/publication.py), [sample workflow](ANALYST_GUIDE.md)).

## Consumers

| Consumer | Reads | Used for |
|---|---|---|
| SQL analysts | Stable `main.mart_daily_borough`, `main.mart_hourly_demand`, and `main.mart_data_quality` views | Borough/date summaries, weekday/hour patterns, and whole-release rejection counts. The hourly mart has no date or borough fields ([analyst guide](ANALYST_GUIDE.md)). |
| Static explorer | Checksummed sample `data.json` and release manifest | Filter daily-borough aggregates by pickup dates and borough, compare periods, and download CSV or JSON ([app](explorer/app.mjs), [data model](explorer/model.mjs), [sample package](explorer/data/manifest.json)). |
| Analyst package export | One consistent published snapshot | Bounded daily-borough CSV, JSON, Parquet, quality report, metric dictionary, and manifest after reconciliation ([exporter](../taxi_platform/analyst.py), [guide](ANALYST_GUIDE.md)). |
| Forecasting module | Monthly TLC Parquet files, aggregated into a named-zone/day pickup panel | Historical next-day pickup replay; it reads source files directly, not the core published fact or mart relations ([panel builder](../taxi_forecast/data.py), [model](../taxi_forecast/model.py), [forecast notes](FORECASTING.md)). |
| Serving backup | Published consumer relations plus current publication metadata | Verified Parquet backup and transactional restoration; it does not include raw ingestion or audit history ([bundle code](../taxi_platform/release_bundle.py)). |
| Iceberg comparison | A local synthetic fixture, separate from the warehouse release | Demonstrates single-table snapshots and rollback only; no Iceberg export of the main release or multi-table atomic publish is present ([comparison](ICEBERG.md), [script](../scripts/iceberg_comparison.py)). |

## Limits

- The data is historical public TLC yellow-taxi data. The explorer is a bounded sample, not a representative estimate of citywide activity ([README](../README.md), [analyst guide](ANALYST_GUIDE.md)).
- `fct_trips` uses floating-point measures; recorded `total_amount` is not net revenue or driver earnings. The report gate checks floating aggregates with a tolerance, not exact decimal accounting ([fact schema](../dbt/models/marts/schema.yml), [quality contract](QUALITY_CONTRACT.md), [analyst guide](ANALYST_GUIDE.md)).
- The hourly mart groups only by weekday and hour. It cannot answer date- or borough-filtered questions ([analyst guide](ANALYST_GUIDE.md)).
- DuckDB is configured as a single-writer warehouse. Readers spanning multiple queries need a read transaction; the retained release history is not arbitrary time travel ([publisher](../taxi_platform/publication.py), [limits](DETAILS.md)).
