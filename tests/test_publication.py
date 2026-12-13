"""Publication invariants over small generated candidates and an abrupt process exit."""

import os
from pathlib import Path
import random
import subprocess
import sys

import duckdb
import pytest

from taxi_platform import publication
from scripts.record_publication_demo import candidate

TABLES = publication.TABLES


def stage(con, schema, size, value):
    candidate(con, size, value, schema)
    return schema


def snapshot(con):
    return {name: con.execute(f'select * from main."{name}"').fetchall() for name in (*TABLES, "publication")}


@pytest.mark.parametrize("failure_after", [1, 4, 8, "commit"])
def test_failed_publication_preserves_every_consumer_relation(tmp_path, failure_after):
    rng = random.Random(904)
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        first = stage(con, "release_first", 3, -1)
        publication.publish(con, release_schema=first)
        before = snapshot(con)
        for attempt in range(5):
            schema = f"release_candidate_{attempt}"
            stage(con, schema, rng.randint(1, 30), rng.randint(0, 10_000))

            class FailingConnection:
                switched = 0

                def execute(self, sql, parameters=None):
                    if failure_after == "commit" and sql.lower() == "commit":
                        raise OSError("interrupted before commit")
                    result = con.execute(sql, parameters) if parameters is not None else con.execute(sql)
                    if sql.lower().startswith("create view main."):
                        self.switched += 1
                        if self.switched == failure_after:
                            raise OSError("interrupted during view swap")
                    return result

            with pytest.raises(OSError, match="interrupted"):
                publication.publish(FailingConnection(), release_schema=schema)
            assert snapshot(con) == before
            assert con.execute("select count(*) from audit.publications").fetchone()[0] == 1
        schema = "release_recovery"
        stage(con, schema, rng.randint(1, 30), rng.randint(0, 10_000))
        result = publication.publish(con, release_schema=schema)
        assert result["fact_rows"] == con.execute("select count(*) from main.fct_trips").fetchone()[0]
        assert con.execute("select count(*) from audit.publications").fetchone()[0] == 2
        assert snapshot(con) != before


@pytest.mark.parametrize(
    "damage",
    [
        "update release_candidate.mart_data_quality set rejected_rows = raw_rows",
        "delete from release_candidate.stg_trips",
        "delete from release_candidate.fct_trips",
        "update release_candidate.mart_hourly_demand set trips = 0",
    ],
)
def test_invalid_candidate_cannot_replace_previous_publication(tmp_path, damage):
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        first = stage(con, "release_first", 5, 1)
        publication.publish(con, release_schema=first)
        before = snapshot(con)
        stage(con, "release_candidate", 9, 2)
        con.execute(damage)
        with pytest.raises(ValueError, match="Publication refused"):
            publication.publish(con, release_schema="release_candidate")
        assert snapshot(con) == before


def test_process_death_rolls_back_partial_publication_and_can_recover(tmp_path):
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as con:
        first = stage(con, "release_first", 4, 1)
        publication.publish(con, release_schema=first)
        before = snapshot(con)
        stage(con, "release_candidate", 7, 2)
    script = """
import os, duckdb
from taxi_platform.publication import publish
con = duckdb.connect(os.environ['CRASH_TEST_DB'])
class CrashConnection:
    def execute(self, sql, parameters=None):
        result = con.execute(sql, parameters) if parameters is not None else con.execute(sql)
        if sql.startswith('create view main."fct_trips"'):
            os._exit(37)  # No finally, connection close or rollback code runs.
        return result
publish(CrashConnection(), release_schema='release_candidate')
"""
    process = subprocess.run(
        [sys.executable, "-c", script],
        env={**os.environ, "CRASH_TEST_DB": str(database)},
        cwd=Path(__file__).resolve().parents[1],
        timeout=30,
    )
    assert process.returncode == 37
    with duckdb.connect(str(database)) as con:
        assert snapshot(con) == before
        publication.publish(con, release_schema="release_candidate")
        assert con.execute("select count(*) from main.fct_trips").fetchone()[0] == 7


def test_upgrade_replaces_old_dependent_views_transactionally(tmp_path):
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        schema = stage(con, "release_upgrade", 3, 1)
        con.execute(f"create table main.stg_trips_classified as select * from {schema}.stg_trips")
        con.execute("create view main.stg_trips as select * from main.stg_trips_classified")
        con.execute("create view main.trips_quarantine as select * from main.stg_trips_classified where false")
        publication.publish(con, release_schema=schema)
        assert con.execute("select count(*) from main.stg_trips").fetchone()[0] == 3


@pytest.mark.parametrize("original_order", [True, False])
def test_pointer_swap_preserves_rows_and_caller_setting(tmp_path, original_order):
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        first = stage(con, "release_first", 9, 5)
        publication.publish(con, release_schema=first)
        schema = stage(con, "release_second", 17, 8)
        con.execute("set preserve_insertion_order = ?", [original_order])
        result = publication.publish(con, release_schema=schema)
        assert result["release_schema"] == schema
        assert "swap_seconds" in result and "copy_seconds" not in result
        for table in TABLES:
            differences = con.execute(f'''select * from (
                (select * from main."{table}" except all select * from {schema}."{table}")
                union all
                (select * from {schema}."{table}" except all select * from main."{table}")
            )''').fetchall()
            assert not differences
        assert con.execute("select current_setting('preserve_insertion_order')").fetchone()[0] is original_order


def test_all_eight_published_objects_are_views_to_one_release(tmp_path):
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        schema = stage(con, "release_atomic", 6, 4)
        publication.publish(con, release_schema=schema)
        relations = dict(
            con.execute("""select table_name, table_type from information_schema.tables
            where table_schema = 'main' and table_name <> 'publication'""").fetchall()
        )
        assert set(relations) == set(TABLES)
        assert set(relations.values()) == {"VIEW"}
        definitions = dict(
            con.execute("""select table_name, view_definition from information_schema.views
            where table_schema = 'main'""").fetchall()
        )
        assert all(schema in definitions[name] for name in TABLES)


def test_previous_release_can_be_rolled_back_and_rollback_is_reversible(tmp_path):
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        first = stage(con, "release_first", 4, 1)
        publication.publish(con, release_schema=first)
        first_rows = {name: con.execute(f'select * from main."{name}"').fetchall() for name in TABLES}
        second = stage(con, "release_second", 7, 2)
        publication.publish(con, release_schema=second)
        result = publication.rollback_previous(con)
        assert result["release_schema"] == first
        assert result["rolled_back_from"] == second
        assert con.execute("select release_schema from main.publication").fetchone()[0] == first
        assert {name: con.execute(f'select * from main."{name}"').fetchall() for name in TABLES} == first_rows
        reverse = publication.rollback_previous(con)
        assert reverse["release_schema"] == second
        assert con.execute("select count(*) from main.fct_trips").fetchone()[0] == 7


def test_rollback_command_restores_previous_release(tmp_path):
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as con:
        first = stage(con, "release_first", 4, 1)
        publication.publish(con, release_schema=first)
        second = stage(con, "release_second", 7, 2)
        publication.publish(con, release_schema=second)
    process = subprocess.run(
        [sys.executable, "-m", "taxi_platform.publication", "--rollback", "--database", str(database)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert process.returncode == 0, process.stdout + process.stderr
    with duckdb.connect(str(database), read_only=True) as con:
        assert con.execute("select release_schema, action from main.publication").fetchone() == (first, "rollback")
        assert con.execute("select count(*) from main.fct_trips").fetchone()[0] == 4


def test_old_release_schemas_are_pruned_to_retention_limit(tmp_path):
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        for index in range(publication.RETAINED_RELEASES + 2):
            schema = f"release_{index}"
            stage(con, schema, index + 2, index + 1)
            publication.publish(con, release_schema=schema)
        retained = {
            row[0]
            for row in con.execute("""select schema_name from information_schema.schemata
            where schema_name like 'release_%'""").fetchall()
        }
        assert retained == {"release_2", "release_3"}


def test_pointer_swap_time_stays_small_for_tenfold_candidate(tmp_path):
    timings = []
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        for schema, size in (("release_small", 250), ("release_large", 2500)):
            stage(con, schema, size, 1)
            result = publication.publish(con, release_schema=schema)
            timings.append(result["swap_seconds"])
    assert max(timings) < 2.0
    assert max(timings) < min(timings) + 1.0


def test_existing_reader_keeps_complete_version_across_publication(tmp_path):
    database = str(tmp_path / "warehouse.duckdb")
    with duckdb.connect(database) as writer:
        first = stage(writer, "release_first", 4, 1)
        publication.publish(writer, release_schema=first)
        with duckdb.connect(database) as reader:
            reader.execute("begin")
            before = snapshot(reader)
            second = stage(writer, "release_second", 7, 2)
            publication.publish(writer, release_schema=second)
            assert snapshot(reader) == before
            reader.execute("commit")
            assert reader.execute("select count(*) from main.fct_trips").fetchone()[0] == 7
            assert reader.execute("select sum(trips) from main.mart_hourly_demand").fetchone()[0] == 7
