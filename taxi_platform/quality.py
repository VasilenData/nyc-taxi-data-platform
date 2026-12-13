"""Quality predicates shared by Dagster and publication validation."""

from .schema import quote_schema


def reconciliation_sql(schema: str = "build") -> str:
    candidate = quote_schema(schema)
    return f"""select coalesce(r.m, v.m, q.m), coalesce(r.n,0), coalesce(v.n,0), coalesce(q.n,0) from
    (select _source_month m, count(*) n from raw.trips group by 1) r
    full outer join (select _source_month m, count(*) n from {candidate}.stg_trips group by 1) v using (m)
    full outer join (select _source_month m, count(*) n from {candidate}.trips_quarantine group by 1) q using (m)
    where coalesce(r.n,0) <> coalesce(v.n,0) + coalesce(q.n,0)"""


RECONCILIATION_SQL = reconciliation_sql()


def evaluate(con, max_reject_rate: float, schema: str = "build") -> dict:
    candidate = quote_schema(schema)
    mismatches = con.execute(reconciliation_sql(schema)).fetchall()
    rates = con.execute(f"""select source_month, sum(rejected_rows) * 1.0 / max(raw_rows)
        from {candidate}.mart_data_quality group by 1 order by 1""").fetchall()
    worst = max(rates, key=lambda r: r[1], default=("none", 0.0))
    raw = {r[0] for r in con.execute("select distinct _source_month from raw.trips").fetchall()}
    fact = {r[0] for r in con.execute(f"select distinct source_month from {candidate}.fct_trips").fetchall()}
    return {
        "reconciliation": (not mismatches, {"mismatched_months": len(mismatches)}),
        "reject_rate": (
            worst[1] <= max_reject_rate,
            {"worst_month": worst[0], "worst_reject_rate": float(worst[1]), "months_checked": len(rates)},
        ),
        "coverage": (raw == fact and bool(fact), {"raw_months": len(raw), "fact_months": len(fact)}),
    }
