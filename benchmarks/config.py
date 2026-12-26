"""Shared configuration and presets for the BI compute boundary benchmarks."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
BENCHMARKS_DIR = Path(__file__).resolve().parent
DDL_DIR = BENCHMARKS_DIR / "ddl"
RESULTS_DIR = BENCHMARKS_DIR / "results"


@dataclass(frozen=True)
class ScalePreset:
    name: str
    num_pvz: int
    num_shipments: int
    num_movements: int
    num_days: int
    batch_size: int


SCALE_PRESETS: dict[str, ScalePreset] = {
    "smoke": ScalePreset(
        name="smoke",
        num_pvz=500,
        num_shipments=20_000,
        num_movements=100_000,
        num_days=7,
        batch_size=50_000,
    ),
    "medium": ScalePreset(
        name="medium",
        num_pvz=5_000,
        num_shipments=500_000,
        num_movements=2_500_000,
        num_days=14,
        batch_size=250_000,
    ),
    "full": ScalePreset(
        name="full",
        num_pvz=10_000,
        num_shipments=2_000_000,
        num_movements=15_000_000,
        num_days=30,
        batch_size=500_000,
    ),
}

DEFAULT_SEED = 42

TRINO_CONFIG = {
    "host": os.environ.get("BENCH_TRINO_HOST", "127.0.0.1"),
    "port": 8080,
    "user": "bench",
    "catalog": "iceberg",
    "schema": "bench",
}

CLICKHOUSE_CONFIG = {
    "host": os.environ.get("BENCH_CH_HOST", "127.0.0.1"),
    "port": 8123,
    "username": "bench",
    "password": "bench_password",
    "database": "bench",
}

MINIO_CONFIG = {
    "endpoint_url": os.environ.get("BENCH_MINIO_ENDPOINT", "http://127.0.0.1:9000"),
    "aws_access_key_id": "admin",
    "aws_secret_access_key": "password123",
    "region_name": "us-east-1",
    "bucket": "warehouse",
}
