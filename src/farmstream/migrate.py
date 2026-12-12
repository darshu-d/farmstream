"""Apply the TimescaleDB schema. Idempotent: every statement uses IF NOT EXISTS.

Runs as a one-off job (docker compose `migrate` service, Kubernetes Job) before the
processors and API start.
"""

from __future__ import annotations

import logging
import time
from importlib import resources

import psycopg

from .config import get_settings
from .logging_setup import setup_logging

log = logging.getLogger("farmstream.migrate")


def statements(sql: str) -> list[str]:
    # Continuous aggregates cannot be created inside a transaction block, so each
    # statement is sent on its own in autocommit mode. The schema has no function
    # bodies, so splitting on ';' at the end of a line is safe.
    lines = [ln for ln in sql.splitlines() if not ln.strip().startswith("--")]
    parts = "\n".join(lines).split(";\n")
    return [p.strip().rstrip(";") for p in parts if p.strip()]


def main() -> None:
    setup_logging()
    url = get_settings().database_url
    sql = resources.files("farmstream").joinpath("sql/schema.sql").read_text()
    for attempt in range(60):
        try:
            conn = psycopg.connect(url, autocommit=True)
            break
        except psycopg.OperationalError as exc:
            log.warning("database not ready (%s), retry %d", exc, attempt + 1)
            time.sleep(2)
    else:
        raise SystemExit("database never became ready")
    with conn:
        for stmt in statements(sql):
            conn.execute(stmt)
    log.info("schema applied (%d statements)", len(statements(sql)))


if __name__ == "__main__":
    main()
