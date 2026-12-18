"""Incremental reconciliation: skip months whose source file has not changed.

The first slice of incremental validation. A month is validated once per source
hash. Later runs re-check it only when its latest load in audit.source_loads
carries a different sha256, or when it has never passed. Months that appear in the
staging or quarantine tables but not in raw.trips (orphans) have no recorded
validation, so they are always checked.
"""

from .quality import reconciliation_sql

STATE_DDL = """create table if not exists audit.validated_months (
    source_month varchar primary key, source_sha256 varchar, validated_at timestamp)"""


def _latest_loads(con) -> dict[str, str]:
    rows = con.execute("""select source_month, arg_max(source_sha256, loaded_at)
        from audit.source_loads group by 1""").fetchall()
    return dict(rows)


def months_to_validate(con) -> list[str]:
    """Months whose latest loaded source hash differs from the last validated one."""
    con.execute("create schema if not exists audit")
    con.execute(STATE_DDL)
    validated = dict(con.execute("select source_month, source_sha256 from audit.validated_months").fetchall())
    return sorted(m for m, sha in _latest_loads(con).items() if validated.get(m) != sha)


def validate_changed(con, schema: str = "build") -> dict:
    """Reconcile only changed or unvalidated months; record the ones that pass.

    Returns {"checked": [...], "skipped": [...], "mismatches": [...]} where each
    mismatch is (month, raw_rows, valid_rows, quarantined_rows).
    """
    changed = set(months_to_validate(con))
    validated = {r[0] for r in con.execute("select source_month from audit.validated_months").fetchall()}
    latest = _latest_loads(con)
    skipped = sorted(m for m in latest if m not in changed and m in validated)
    rows = con.execute(f"select * from ({reconciliation_sql(schema)}) as t(m, raw_n, valid_n, quarantine_n)").fetchall()
    # Orphan months (no raw rows) were never validated, so they are always in scope.
    mismatches = [r for r in rows if r[0] in changed or r[0] not in validated]
    failed = {r[0] for r in mismatches}
    for month in sorted(changed - failed):
        con.execute("delete from audit.validated_months where source_month = ?", [month])
        con.execute("insert into audit.validated_months values (?, ?, now()::timestamp)",
                    [month, latest[month]])
    return {"checked": sorted(changed), "skipped": skipped, "mismatches": sorted(mismatches)}
