"""Initialize or reset Iceberg (MinIO + REST catalog + Trino) and ClickHouse schemas."""

from __future__ import annotations

import argparse
import subprocess
import time

import boto3
import clickhouse_connect
import trino

from benchmarks.config import CLICKHOUSE_CONFIG, DDL_DIR, MINIO_CONFIG, ROOT_DIR, TRINO_CONFIG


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
            ("bench.agg_daily_sc_zone_staging", "TABLE"),
            ("bench.agg_daily_sc_zone_3b", "TABLE"),
            ("bench.agg_daily_sc_zone", "TABLE"),
            ("bench.shipment_state_staging", "TABLE"),
            ("bench.shipment_state_2b", "TABLE"),
            ("bench.shipment_state_samekey", "TABLE"),
            ("bench.shipment_state", "TABLE"),
            ("bench.cargo_movements", "TABLE"),
            ("bench.dim_pvz", "TABLE"),
        ]:
            client.command(f"DROP {kind} IF EXISTS {obj}")
    sql_text = (DDL_DIR / "clickhouse.sql").read_text(encoding="utf-8")
    for stmt in _split_sql(sql_text):
        client.command(stmt)
    print("ClickHouse schema initialized.")


def _wipe_s3_warehouse_and_restart_catalog() -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_CONFIG["endpoint_url"],
        aws_access_key_id=MINIO_CONFIG["aws_access_key_id"],
        aws_secret_access_key=MINIO_CONFIG["aws_secret_access_key"],
        region_name=MINIO_CONFIG["region_name"],
    )
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=MINIO_CONFIG["bucket"]):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=MINIO_CONFIG["bucket"], Delete={"Objects": objs})
            deleted += len(objs)
    compose_file = ROOT_DIR / "config" / "docker-compose.yml"
    subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "up", "-d", "--force-recreate", "iceberg-rest"],
        check=True,
        capture_output=True,
    )
    time.sleep(4.0)
    print(f"Cleared {deleted} S3 objects from warehouse and recreated bench-iceberg-rest.")


def init_iceberg(reset: bool = False) -> None:
    if reset:
        _wipe_s3_warehouse_and_restart_catalog()
    conn = trino.dbapi.connect(**TRINO_CONFIG)
    cur = conn.cursor()
    sql_text = (DDL_DIR / "iceberg.sql").read_text(encoding="utf-8")
    for stmt in _split_sql(sql_text):
        cur.execute(stmt)
        cur.fetchall()
    print("Iceberg schema initialized via Trino.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize benchmark schemas.")
    parser.add_argument("--reset", action="store_true", help="Drop existing tables and S3 objects before creating.")
    args = parser.parse_args()
    init_clickhouse(reset=args.reset)
    init_iceberg(reset=args.reset)


if __name__ == "__main__":
    main()
