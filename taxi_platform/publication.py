"""Validate and publish immutable DuckDB release schemas by view switch.

The eight consumer relations are replaced in one transaction. A failed validation,
view switch, audit write, retention cleanup, or commit keeps the prior publication.
This is a single-writer warehouse, not a multi-process serving layer. Readers needing
one version across several SELECTs must use a read transaction.
"""

import argparse
import json
from pathlib import Path
import time
from uuid import uuid4

from . import config, ingest
from .mart_contract import validate_marts
from .quality import evaluate
from .revision import model_files, model_signature, published_revision
from .schema import quote_schema

TABLES = (
    "taxi_zone_lookup",
    "stg_trips_classified",
    "stg_trips",
    "trips_quarantine",
    "fct_trips",
    "mart_daily_borough",
    "mart_hourly_demand",
    "mart_data_quality",
)
RETAINED_RELEASES = 2
_RESERVED_SCHEMAS = {"main", "raw", "build", "audit", "information_schema", "pg_catalog"}


def _release_name(schema: str) -> tuple[str, str]:
    quoted = quote_schema(schema)
    if not schema.startswith("release_") or schema in _RESERVED_SCHEMAS:
        raise ValueError("A release schema must use the release_<run_id> name")
    return schema, quoted


def seed_release_schema(con, release_schema: str) -> bool:
    """Seed the incremental classifier into a new schema from the last release."""
    release_schema, target = _release_name(release_schema)
    relations = {
        (row[0], row[1])
        for row in con.execute("""select table_schema, table_name
        from information_schema.tables where table_catalog = current_database()""").fetchall()
    }
    schemas = {row[0] for row in con.execute("select schema_name from information_schema.schemata").fetchall()}
    if ("audit", "publications") in relations and con.execute(
        "select 1 from audit.publications where release_schema = ? limit 1", [release_schema]
    ).fetchone():
        raise ValueError("Release schema has already been published")
    if release_schema in schemas:
        con.execute(f"drop schema {target} cascade")
    current = published_revision(con).get("release_schema")
    source = current if current and (current, "stg_trips_classified") in relations else None
    if source is None and ("main", "stg_trips_classified") in relations:
        source = "main"
    if source is None and ("build", "stg_trips_classified") in relations:
        source = "build"
    if source is None:
        return False
    con.execute(f"create schema if not exists {target}")
    con.execute(
        f"create table {target}.stg_trips_classified as select * from {quote_schema(source)}.stg_trips_classified"
    )
    return True


def _ensure_audit(con) -> None:
    con.execute("create schema if not exists audit")
    con.execute("""create table if not exists audit.publications
        (version varchar primary key, published_at timestamp, source_loads json, row_counts json,
         model_sha256 varchar, model_files json, release_schema varchar, action varchar)""")
    con.execute("alter table audit.publications add column if not exists model_sha256 varchar")
    con.execute("alter table audit.publications add column if not exists model_files json")
    con.execute("alter table audit.publications add column if not exists release_schema varchar")
    con.execute("alter table audit.publications add column if not exists action varchar")


def _managed_relations(con) -> dict[str, str]:
    return dict(
        con.execute("""select table_name, table_type from information_schema.tables
        where table_catalog = current_database() and table_schema = 'main'""").fetchall()
    )


def _swap_views(con, release_schema: str) -> float:
    _, quoted_schema = _release_name(release_schema)
    available = {
        row[0]
        for row in con.execute(
            """select table_name from information_schema.tables
        where table_catalog = current_database() and table_schema = ?""",
            [release_schema],
        ).fetchall()
    }
    missing = [name for name in TABLES if name not in available]
    if missing:
        raise ValueError("Publication refused: release schema is missing " + ", ".join(missing))

    started = time.perf_counter()
    relations = _managed_relations(con)
    for name in reversed(TABLES):
        kind = relations.get(name)
        if kind:
            object_type = "VIEW" if kind.upper() == "VIEW" else "TABLE"
            con.execute(f'drop {object_type} main."{name}"')
    for name in TABLES:
        con.execute(f'create view main."{name}" as select * from {quoted_schema}."{name}"')
    return time.perf_counter() - started


def _replace_publication_row(con, version: str) -> None:
    if _managed_relations(con).get("publication", "").upper() == "VIEW":
        con.execute("drop view main.publication")
    con.execute(
        """create or replace table main.publication as
        select * from audit.publications where version = ?""",
        [version],
    )


def _append_audit_row(
    con, version: str, release_schema: str, source_loads, row_counts, model_sha: str, files, action: str
) -> None:
    con.execute(
        """insert into audit.publications
        (version, published_at, source_loads, row_counts, model_sha256, model_files, release_schema, action)
        values (?, current_timestamp, ?, ?, ?, ?, ?, ?)""",
        [version, source_loads, row_counts, model_sha, files, release_schema, action],
    )


def _prune_releases(con) -> None:
    records = con.execute("""select release_schema, max(published_at) latest
        from audit.publications where release_schema is not null
        group by release_schema order by latest desc""").fetchall()
    keep = {name for name, _ in records[:RETAINED_RELEASES]}
    existing = {
        row[0]
        for row in con.execute("""select schema_name from information_schema.schemata
        where schema_name like 'release_%'""").fetchall()
    }
    for schema in sorted(existing - keep):
        con.execute(f"drop schema if exists {quote_schema(schema)} cascade")


def publish(con=None, *, release_schema: str) -> dict:
    """Validate one new immutable release, then switch all eight consumer views."""
    release_schema, _ = _release_name(release_schema)
    own = con is None
    con = con or ingest.connect()
    version = str(uuid4())
    started = time.perf_counter()
    try:
        con.execute("begin transaction")
        try:
            _ensure_audit(con)
            if con.execute(
                "select 1 from audit.publications where release_schema = ? limit 1", [release_schema]
            ).fetchone():
                raise ValueError("Publication refused: release schemas are immutable and cannot be reused")
            failed = [
                name
                for name, (passed, _) in evaluate(con, config.MAX_REJECT_RATE, release_schema).items()
                if not passed
            ]
            if failed:
                raise ValueError("Publication refused: " + ", ".join(failed))
            candidate, _ = _release_name(release_schema)
            counts = {
                name: con.execute(f'select count(*) from {quote_schema(candidate)}."{name}"').fetchone()[0]
                for name in TABLES
            }
            if counts["stg_trips"] != counts["fct_trips"]:
                raise ValueError("Publication refused: fact/valid row mismatch")
            for name in ("mart_daily_borough", "mart_hourly_demand"):
                total = con.execute(f'select coalesce(sum(trips),0) from {quote_schema(candidate)}."{name}"')
                if total.fetchone()[0] != counts["fct_trips"]:
                    raise ValueError(f"Publication refused: {name}/fact row mismatch")
            validate_marts(con, release_schema)
            validated_at = time.perf_counter()

            swap_seconds = _swap_views(con, release_schema)
            loads = con.execute("""select _source_month, _source_file, cast(_loaded_at as varchar), count(*)
                from raw.trips group by 1,2,3 order by 1,2,3""").fetchall()
            _append_audit_row(
                con,
                version,
                release_schema,
                json.dumps(loads),
                json.dumps(counts),
                model_signature(),
                json.dumps(model_files()),
                "publish",
            )
            _replace_publication_row(con, version)
            _prune_releases(con)
            con.execute("commit")
        except BaseException:
            con.execute("rollback")
            raise
        return {
            "version": version,
            "release_schema": release_schema,
            "fact_rows": counts["fct_trips"],
            "tables": len(TABLES),
            "publication_seconds": round(time.perf_counter() - started, 6),
            "validation_seconds": round(validated_at - started, 6),
            "swap_seconds": round(swap_seconds, 6),
        }
    finally:
        if own:
            con.close()


def rollback_previous(con=None) -> dict:
    """Atomically restore the most recent retained release before the current one."""
    own = con is None
    con = con or ingest.connect()
    version = str(uuid4())
    started = time.perf_counter()
    try:
        con.execute("begin transaction")
        try:
            _ensure_audit(con)
            publication_columns = {row[0] for row in con.execute("describe main.publication").fetchall()}
            if "release_schema" not in publication_columns:
                raise ValueError("No retained release history is available")
            current_row = con.execute("select release_schema from main.publication").fetchone()
            current = current_row[0] if current_row else None
            existing = {row[0] for row in con.execute("select schema_name from information_schema.schemata").fetchall()}
            history = con.execute("""select release_schema, max(published_at) latest
                from audit.publications where release_schema is not null
                group by release_schema order by latest desc""").fetchall()
            previous = next(
                (name for name, _ in history if name != current and name in existing and name.startswith("release_")),
                None,
            )
            if previous is None:
                raise ValueError("No previous retained release is available")
            previous, _ = _release_name(previous)
            metadata = con.execute(
                """select source_loads, row_counts, model_sha256, model_files
                from audit.publications where release_schema = ? order by published_at desc limit 1""",
                [previous],
            ).fetchone()
            if metadata is None:
                raise ValueError("Previous release metadata is missing")
            swap_seconds = _swap_views(con, previous)
            _append_audit_row(con, version, previous, *metadata, "rollback")
            _replace_publication_row(con, version)
            _prune_releases(con)
            con.execute("commit")
        except BaseException:
            con.execute("rollback")
            raise
        return {
            "version": version,
            "release_schema": previous,
            "rolled_back_from": current,
            "publication_seconds": round(time.perf_counter() - started, 6),
            "swap_seconds": round(swap_seconds, 6),
        }
    finally:
        if own:
            con.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rollback", action="store_true", help="restore the previous retained release")
    parser.add_argument("--database", type=Path, help="DuckDB file; defaults to TAXI_DB")
    args = parser.parse_args()
    if not args.rollback:
        parser.error("Use --rollback to restore the previous retained release")
    if args.database:
        config.DB_PATH = args.database
    print(json.dumps(rollback_previous(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
