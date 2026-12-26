"""Deterministic synthetic data generator and dual loader (ClickHouse + Iceberg via Spark)."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import clickhouse_connect
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from benchmarks.config import (
    BENCHMARKS_DIR,
    CLICKHOUSE_CONFIG,
    DEFAULT_SEED,
    ROOT_DIR,
    SCALE_PRESETS,
    ScalePreset,
)


def _zipf_weights(n: int, alpha: float = 1.15) -> np.ndarray:
    ranks = np.arange(1, n + 1, dtype=np.float64)
    weights = 1.0 / np.power(ranks, alpha)
    return weights / weights.sum()


def generate_dim_pvz(rng: np.random.Generator, num_pvz: int) -> pa.Table:
    pvz_ids = np.arange(1, num_pvz + 1, dtype=np.int64)
    pvz_codes = [f"PVZ-{i:05d}" for i in pvz_ids]
    region_ids = rng.integers(1, 31, size=num_pvz, dtype=np.int32)
    cities = np.array(["Moscow", "SPb", "Kazan", "Novosibirsk", "Ekaterinburg", "Krasnodar", "Samara"])
    city_names = rng.choice(cities, size=num_pvz, p=[0.30, 0.18, 0.12, 0.12, 0.10, 0.10, 0.08])
    pvz_types = rng.choice(["pickup", "hub", "partner"], size=num_pvz, p=[0.65, 0.15, 0.20])
    is_active = rng.random(num_pvz) > 0.03

    return pa.table(
        {
            "pvz_id": pa.array(pvz_ids, type=pa.int64()),
            "pvz_code": pa.array(pvz_codes, type=pa.string()),
            "region_id": pa.array(region_ids, type=pa.int32()),
            "city_name": pa.array(city_names, type=pa.string()),
            "pvz_type": pa.array(pvz_types, type=pa.string()),
            "is_active": pa.array(is_active, type=pa.bool_()),
        }
    )


def generate_shipment_state(
    rng: np.random.Generator,
    preset: ScalePreset,
    pvz_probs: np.ndarray,
    base_ts: datetime,
) -> pa.Table:
    n = preset.num_shipments
    shipment_ids = np.arange(1, n + 1, dtype=np.int64)
    sc_ids = rng.integers(1, 13, size=n, dtype=np.int32)
    pvz_ids = rng.choice(np.arange(1, preset.num_pvz + 1, dtype=np.int64), size=n, p=pvz_probs)
    flow_types = rng.choice(["forward", "return"], size=n, p=[0.82, 0.18])
    statuses = rng.choice(
        ["received", "sorted", "dispatched", "delivered", "returned"],
        size=n,
        p=[0.10, 0.20, 0.25, 0.35, 0.10],
    )
    is_misrouted = rng.random(n) < 0.015
    is_lost = rng.random(n) < 0.003
    weights = np.round(rng.lognormal(mean=0.8, sigma=0.7, size=n), 2)

    created_offsets = rng.integers(0, preset.num_days * 86400, size=n, dtype=np.int64)
    updated_offsets = created_offsets + rng.integers(60, 14400, size=n, dtype=np.int64)
    base_us = int(base_ts.timestamp() * 1_000_000)
    created_at = pa.array(base_us + created_offsets * 1_000_000, type=pa.timestamp("us", tz="UTC"))
    updated_at = pa.array(base_us + updated_offsets * 1_000_000, type=pa.timestamp("us", tz="UTC"))
    batch_ids = np.ones(n, dtype=np.int64)

    return pa.table(
        {
            "shipment_id": pa.array(shipment_ids, type=pa.int64()),
            "sc_id": pa.array(sc_ids, type=pa.int32()),
            "pvz_id": pa.array(pvz_ids, type=pa.int64()),
            "flow_type": pa.array(flow_types, type=pa.string()),
            "current_status": pa.array(statuses, type=pa.string()),
            "is_misrouted": pa.array(is_misrouted, type=pa.bool_()),
            "is_lost": pa.array(is_lost, type=pa.bool_()),
            "total_weight_kg": pa.array(weights, type=pa.float64()),
            "created_at": created_at,
            "updated_at": updated_at,
            "batch_id": pa.array(batch_ids, type=pa.int64()),
        }
    )


def generate_movements_batch(
    rng: np.random.Generator,
    start_event_id: int,
    batch_len: int,
    preset: ScalePreset,
    pvz_probs: np.ndarray,
    base_ts: datetime,
) -> pa.Table:
    event_ids = np.arange(start_event_id, start_event_id + batch_len, dtype=np.int64)
    shipment_ids = rng.integers(1, preset.num_shipments + 1, size=batch_len, dtype=np.int64)

    day_weights = np.ones(preset.num_days, dtype=np.float64)
    if preset.num_days >= 3:
        day_weights[-2:] = 1.8
    day_weights /= day_weights.sum()
    day_offsets = rng.choice(np.arange(preset.num_days, dtype=np.int64), size=batch_len, p=day_weights)
    sec_in_day = rng.integers(0, 86400, size=batch_len, dtype=np.int64)

    base_us = int(base_ts.timestamp() * 1_000_000)
    ts_us = base_us + (day_offsets * 86400 + sec_in_day) * 1_000_000
    event_ts = pa.array(ts_us, type=pa.timestamp("us", tz="UTC"))
    event_date = pa.array(((base_ts.date().toordinal() - 719163) + day_offsets).astype(np.int32), type=pa.date32())

    sc_ids = rng.integers(1, 13, size=batch_len, dtype=np.int32)
    zone_ids = rng.integers(1, 25, size=batch_len, dtype=np.int32)
    shift_ids = ((sec_in_day // 28800) + 1 + day_offsets * 3).astype(np.int32)
    flow_types = rng.choice(["forward", "return"], size=batch_len, p=[0.82, 0.18])
    pvz_ids = rng.choice(np.arange(1, preset.num_pvz + 1, dtype=np.int64), size=batch_len, p=pvz_probs)
    op_types = rng.choice(
        ["scan_in", "sort", "dispatch", "return_check"],
        size=batch_len,
        p=[0.30, 0.35, 0.25, 0.10],
    )
    lead_time_sec = rng.lognormal(mean=7.2, sigma=0.85, size=batch_len).astype(np.int32)
    weight_kg = np.round(rng.lognormal(mean=0.8, sigma=0.7, size=batch_len), 2)
    batch_ids = np.ones(batch_len, dtype=np.int64)

    return pa.table(
        {
            "event_id": pa.array(event_ids, type=pa.int64()),
            "shipment_id": pa.array(shipment_ids, type=pa.int64()),
            "event_ts": event_ts,
            "event_date": event_date,
            "sc_id": pa.array(sc_ids, type=pa.int32()),
            "zone_id": pa.array(zone_ids, type=pa.int32()),
            "shift_id": pa.array(shift_ids, type=pa.int32()),
            "flow_type": pa.array(flow_types, type=pa.string()),
            "pvz_id": pa.array(pvz_ids, type=pa.int64()),
            "operation_type": pa.array(op_types, type=pa.string()),
            "lead_time_sec": pa.array(lead_time_sec, type=pa.int32()),
            "weight_kg": pa.array(weight_kg, type=pa.float64()),
            "batch_id": pa.array(batch_ids, type=pa.int64()),
        }
    )


def _to_clickhouse_arrow(table: pa.Table, bool_cols: tuple[str, ...] = (), add_is_deleted: bool = False) -> pa.Table:
    """Cast Arrow types to match ClickHouse schema cleanly (bool -> uint8, tz-naive/UTC ms)."""
    arrays = []
    fields = []
    for name in table.column_names:
        col = table[name]
        if name in bool_cols:
            col = col.cast(pa.uint8())
            fields.append(pa.field(name, pa.uint8()))
        elif pa.types.is_timestamp(col.type):
            col = col.cast(pa.timestamp("ms", tz="UTC"))
            fields.append(pa.field(name, pa.timestamp("ms", tz="UTC")))
        else:
            fields.append(table.schema.field(name))
        arrays.append(col)
        if add_is_deleted and name == "is_lost" and "is_deleted" not in table.column_names:
            z = pa.array(np.zeros(table.num_rows, dtype=np.uint8()), type=pa.uint8())
            fields.append(pa.field("is_deleted", pa.uint8()))
            arrays.append(z)
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def _load_iceberg_via_spark(staging_dir: Path, mode: str = "overwrite") -> None:
    compose_file = ROOT_DIR / "config" / "docker-compose.yml"
    subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "--profile", "etl", "up", "-d", "spark"],
        check=True,
    )
    try:
        rel = staging_dir.relative_to(BENCHMARKS_DIR).as_posix()
        container_staging = f"/workspace/benchmarks/{rel}"
        subprocess.run(
            [
                "docker",
                "exec",
                "bench-spark",
                "spark-submit",
                "/workspace/benchmarks/etl/spark_load.py",
                "--staging-dir",
                container_staging,
                "--mode",
                mode,
            ],
            check=True,
        )
    finally:
        subprocess.run(
            ["docker", "compose", "-f", str(compose_file), "--profile", "etl", "stop", "spark"],
            check=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate deterministic dataset and load into ClickHouse + Iceberg.")
    parser.add_argument("--scale", choices=list(SCALE_PRESETS), default="smoke")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--reuse-staging", action="store_true", help="Reuse existing Parquet files in .staging/<scale>")
    parser.add_argument("--skip-iceberg", action="store_true")
    parser.add_argument("--skip-clickhouse", action="store_true")
    args = parser.parse_args()

    preset = SCALE_PRESETS[args.scale]
    base_ts = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    staging_dir = BENCHMARKS_DIR / ".staging" / preset.name

    can_reuse = (
        args.reuse_staging
        and (staging_dir / "dim_pvz" / "part-000.parquet").exists()
        and (staging_dir / "shipment_state" / "part-000.parquet").exists()
        and any((staging_dir / "cargo_movements").glob("part-*.parquet"))
    )

    if not can_reuse:
        rng = np.random.default_rng(args.seed)
        pvz_probs = _zipf_weights(preset.num_pvz, alpha=1.15)
        if staging_dir.exists():
            shutil.rmtree(staging_dir)
        for sub in ("dim_pvz", "shipment_state", "cargo_movements"):
            (staging_dir / sub).mkdir(parents=True, exist_ok=True)

        dim_pvz = generate_dim_pvz(rng, preset.num_pvz)
        pq.write_table(dim_pvz, staging_dir / "dim_pvz" / "part-000.parquet")

        state_tbl = generate_shipment_state(rng, preset, pvz_probs, base_ts)
        pq.write_table(state_tbl, staging_dir / "shipment_state" / "part-000.parquet")

        batch_idx = 0
        for start_id in range(1, preset.num_movements + 1, preset.batch_size):
            b_len = min(preset.batch_size, preset.num_movements - start_id + 1)
            mov_tbl = generate_movements_batch(rng, start_id, b_len, preset, pvz_probs, base_ts)
            pq.write_table(mov_tbl, staging_dir / "cargo_movements" / f"part-{batch_idx:04d}.parquet")
            batch_idx += 1
        print(f"Generated staging Parquet files in {staging_dir}")
    else:
        print(f"Reusing staged Parquet files from {staging_dir}")

    dim_pvz = pq.read_table(staging_dir / "dim_pvz" / "part-000.parquet")
    state_tbl = pq.read_table(staging_dir / "shipment_state" / "part-000.parquet")
    mov_files = sorted((staging_dir / "cargo_movements").glob("part-*.parquet"))

    ch_client = None if args.skip_clickhouse else clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)

    if ch_client:
        ch_client.insert_arrow("bench.dim_pvz", _to_clickhouse_arrow(dim_pvz, bool_cols=("is_active",)))
        ch_state = _to_clickhouse_arrow(state_tbl, bool_cols=("is_misrouted", "is_lost"), add_is_deleted=True)
        chunk_sz = 500_000
        for offset in range(0, ch_state.num_rows, chunk_sz):
            sl = ch_state.slice(offset, min(chunk_sz, ch_state.num_rows - offset))
            ch_client.insert_arrow("bench.shipment_state", sl)
            ch_client.insert_arrow("bench.shipment_state_samekey", sl)
            ch_client.insert_arrow("bench.shipment_state_2b", sl)
        ch_client.command("OPTIMIZE TABLE bench.shipment_state FINAL")
        ch_client.command("OPTIMIZE TABLE bench.shipment_state_samekey FINAL")
        ch_client.command("OPTIMIZE TABLE bench.shipment_state_2b FINAL")
        print(f"Loaded dim_pvz ({dim_pvz.num_rows}) and shipment_state tables ({state_tbl.num_rows}) into ClickHouse.")

    total_mov_rows = 0
    total_mov_weight = 0.0
    for mf in mov_files:
        mt = pq.read_table(mf)
        total_mov_rows += mt.num_rows
        total_mov_weight += float(np.sum(mt["weight_kg"].to_numpy()))
        if ch_client:
            ch_client.insert_arrow("bench.cargo_movements", _to_clickhouse_arrow(mt))
    if ch_client:
        ch_client.command("OPTIMIZE TABLE bench.agg_daily_sc_zone FINAL")
        ch_client.command("TRUNCATE TABLE bench.agg_daily_sc_zone_3b")
        ch_client.command("INSERT INTO bench.agg_daily_sc_zone_3b SELECT * FROM bench.agg_daily_sc_zone")
        ch_client.command("OPTIMIZE TABLE bench.agg_daily_sc_zone_3b FINAL")
        print(f"Loaded cargo_movements ({total_mov_rows}) and optimized agg tables in ClickHouse.")

    gt_path = BENCHMARKS_DIR / f"ground_truth_{preset.name}.json"
    gt_data = {
        "scale": preset.name,
        "seed": args.seed,
        "base_date": base_ts.date().isoformat(),
        "num_days": preset.num_days,
        "dim_pvz_rows": dim_pvz.num_rows,
        "shipment_state_rows": state_tbl.num_rows,
        "shipment_state_misrouted": int(np.sum(state_tbl["is_misrouted"].to_numpy())),
        "shipment_state_lost": int(np.sum(state_tbl["is_lost"].to_numpy())),
        "shipment_state_total_weight": round(float(np.sum(state_tbl["total_weight_kg"].to_numpy())), 2),
        "cargo_movements_rows": total_mov_rows,
        "cargo_movements_total_weight": round(total_mov_weight, 2),
    }
    gt_path.write_text(json.dumps(gt_data, indent=2), encoding="utf-8")

    if not args.skip_iceberg:
        _load_iceberg_via_spark(staging_dir, mode="overwrite")
        print("Iceberg sorted load complete and Spark stopped.")


if __name__ == "__main__":
    main()
