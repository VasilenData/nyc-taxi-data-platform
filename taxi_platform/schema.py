"""Schema names used for isolated, immutable publication releases."""

import re

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def quote_schema(schema: str) -> str:
    """Validate and quote a DuckDB schema identifier."""
    if not isinstance(schema, str) or not _IDENTIFIER.fullmatch(schema):
        raise ValueError(f"Invalid schema name: {schema!r}")
    return f'"{schema}"'


def release_schema_for_run(run_id: str) -> str:
    """Return a stable, SQL-safe release schema name for one Dagster run."""
    safe_id = re.sub(r"[^A-Za-z0-9_]", "", str(run_id)).lower()
    if not safe_id:
        raise ValueError("Run ID must contain at least one letter or digit")
    return f"release_{safe_id}"
