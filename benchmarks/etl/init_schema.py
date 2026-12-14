"""Initialize or reset Iceberg (Trino) and ClickHouse schemas."""

from __future__ import annotations

import argparse
from pathlib import Path

import clickhouse_connect
import trino

from benchmarks.config import CLICKHOUSE_CONFIG, DDL_DIR, TRINO_CONFIG


def _split_sql(sql_text: str) -> list[str]:
    statements: list[str] = []
    current: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        current.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(current).rstrip(";").strip()
            if stmt:
                statements.append(stmt)
            current = []
    if current:
        stmt = "\n".join(current).strip()
        if stmt:
            statements.append(stmt)
    return statements


def init_clickhouse(reset: bool = False) -> None:
    client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
    if reset:
        for obj, kind in [
            ("bench.mv_agg_daily_sc_zone", "VIEW"),
            ("bench.agg_daily_sc_zone", "TABLE"),
            ("bench.shipment_state", "TABLE"),
            ("bench.cargo_movements", "TABLE"),
            ("bench.dim_pvz", "TABLE"),
        ]:
            client.command(f"DROP {kind} IF EXISTS {obj}")
    sql_text = (DDL_DIR / "clickhouse.sql").read_text(encoding="utf-8")
    for stmt in _split_sql(sql_text):
        client.command(stmt)
    print("ClickHouse schema initialized.")


def init_iceberg(reset: bool = False) -> None:
    conn = trino.dbapi.connect(**TRINO_CONFIG)
    cur = conn.cursor()
    if reset:
        for tbl in ["shipment_state", "cargo_movements", "dim_pvz"]:
            cur.execute(f"DROP TABLE IF EXISTS iceberg.bench.{tbl}")
            cur.fetchall()
    sql_text = (DDL_DIR / "iceberg.sql").read_text(encoding="utf-8")
    for stmt in _split_sql(sql_text):
        cur.execute(stmt)
        cur.fetchall()
    print("Iceberg schema initialized via Trino.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize benchmark schemas.")
    parser.add_argument("--reset", action="store_true", help="Drop existing tables before creating.")
    args = parser.parse_args()
    init_clickhouse(reset=args.reset)
    init_iceberg(reset=args.reset)


if __name__ == "__main__":
    main()
