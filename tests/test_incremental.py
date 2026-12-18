import duckdb
import pytest

from taxi_platform import incremental


@pytest.fixture()
def con():
    c = duckdb.connect(":memory:")
    for schema in ("raw", "build", "audit"):
        c.execute(f"create schema {schema}")
    c.execute("create table raw.trips (_source_month varchar)")
    c.execute("create table build.stg_trips (_source_month varchar)")
    c.execute("create table build.trips_quarantine (_source_month varchar)")
    c.execute("""create table audit.source_loads (source_month varchar, source_sha256 varchar,
        loaded_at timestamp)""")
    yield c
    c.close()


def load(con, month, sha, raw, valid, quarantined, at):
    """Simulate one month load plus its build outputs."""
    con.execute("delete from raw.trips where _source_month = ?", [month])
    con.execute("delete from build.stg_trips where _source_month = ?", [month])
    con.execute("delete from build.trips_quarantine where _source_month = ?", [month])
    for table, n in (("raw.trips", raw), ("build.stg_trips", valid), ("build.trips_quarantine", quarantined)):
        if n:
            con.executemany(f"insert into {table} values (?)", [(month,)] * n)
    con.execute("insert into audit.source_loads values (?, ?, ?::timestamp)", [month, sha, at])


def test_first_run_checks_every_month_and_second_run_skips_all(con):
    load(con, "2023-01", "a", 10, 8, 2, "2026-01-01 00:00:00")
    load(con, "2023-02", "b", 5, 5, 0, "2026-01-01 00:00:01")
    first = incremental.validate_changed(con)
    assert first == {"checked": ["2023-01", "2023-02"], "skipped": [], "mismatches": []}
    second = incremental.validate_changed(con)
    assert second == {"checked": [], "skipped": ["2023-01", "2023-02"], "mismatches": []}


def test_changed_month_is_checked_again_and_unchanged_month_is_not(con):
    load(con, "2023-01", "a", 10, 8, 2, "2026-01-01 00:00:00")
    load(con, "2023-02", "b", 5, 5, 0, "2026-01-01 00:00:01")
    incremental.validate_changed(con)
    load(con, "2023-02", "c", 6, 6, 0, "2026-01-02 00:00:00")
    result = incremental.validate_changed(con)
    assert result["checked"] == ["2023-02"]
    assert result["skipped"] == ["2023-01"]
    assert result["mismatches"] == []


def test_changed_month_that_stops_reconciling_is_reported_and_not_recorded(con):
    load(con, "2023-01", "a", 10, 8, 2, "2026-01-01 00:00:00")
    incremental.validate_changed(con)
    load(con, "2023-01", "b", 10, 7, 2, "2026-01-02 00:00:00")  # one row lost
    result = incremental.validate_changed(con)
    assert result["mismatches"] == [("2023-01", 10, 7, 2)]
    # Not recorded as validated, so the next run checks it again.
    assert incremental.months_to_validate(con) == ["2023-01"]
    assert incremental.validate_changed(con)["mismatches"] == [("2023-01", 10, 7, 2)]


def test_unchanged_month_is_not_rechecked_even_if_outputs_drift(con):
    """Documents the trade-off: skipping trusts the source hash, not the build outputs."""
    load(con, "2023-01", "a", 10, 8, 2, "2026-01-01 00:00:00")
    incremental.validate_changed(con)
    con.execute("delete from build.stg_trips")
    result = incremental.validate_changed(con)
    assert result["skipped"] == ["2023-01"] and result["mismatches"] == []


def test_orphan_month_without_raw_rows_is_always_checked(con):
    load(con, "2023-01", "a", 10, 10, 0, "2026-01-01 00:00:00")
    con.execute("insert into build.stg_trips values ('2023-09')")
    for _ in range(2):
        result = incremental.validate_changed(con)
        assert result["mismatches"] == [("2023-09", 0, 1, 0)]
