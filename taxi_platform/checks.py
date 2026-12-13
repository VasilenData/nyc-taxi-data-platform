"""Blocking checks read candidate tables; consumers stay on the last publication."""

import dagster as dg
import duckdb

from . import config
from .quality import evaluate, reconciliation_sql
from .schema import release_schema_for_run


def reconciliation_mismatches(schema: str = "build") -> list[tuple]:
    with duckdb.connect(str(config.DB_PATH), read_only=True) as con:
        return con.execute(reconciliation_sql(schema)).fetchall()


def _check(name: str, schema: str = "build") -> dg.AssetCheckResult:
    with duckdb.connect(str(config.DB_PATH), read_only=True) as con:
        passed, metadata = evaluate(con, config.MAX_REJECT_RATE, schema)[name]
    return dg.AssetCheckResult(passed=passed, metadata=metadata, severity=dg.AssetCheckSeverity.ERROR)


@dg.asset_check(
    asset=dg.AssetKey("fct_trips"),
    blocking=True,
    description="Candidate raw rows = valid + quarantined rows, including output-only months.",
)
def reconciliation(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    return _check("reconciliation", release_schema_for_run(context.run.run_id))


@dg.asset_check(
    asset=dg.AssetKey("fct_trips"),
    blocking=True,
    description=f"No candidate month may reject more than {config.MAX_REJECT_RATE:.0%} of rows.",
)
def reject_rate(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    return _check("reject_rate", release_schema_for_run(context.run.run_id))


@dg.asset_check(
    asset=dg.AssetKey("fct_trips"),
    blocking=True,
    description="Candidate fact table is not empty and covers every raw month.",
)
def coverage(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    return _check("coverage", release_schema_for_run(context.run.run_id))
