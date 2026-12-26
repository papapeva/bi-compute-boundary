"""Stream anomaly emulator (late data, duplicate batches, CDC mutations with tombstones) and Iceberg maintenance."""

from __future__ import annotations

import argparse
import subprocess
from datetime import datetime, timezone

import clickhouse_connect
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from benchmarks.config import BENCHMARKS_DIR, CLICKHOUSE_CONFIG, DEFAULT_SEED, ROOT_DIR, SCALE_PRESETS
from benchmarks.etl.generate_and_load import _to_clickhouse_arrow, _zipf_weights, generate_movements_batch


def _run_spark_anomaly(action: str, extra_args: list[str] | None = None) -> None:
    compose_file = ROOT_DIR / "config" / "docker-compose.yml"
    subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "--profile", "etl", "up", "-d", "spark"],
        check=True,
    )
    try:
        cmd = [
            "docker",
            "exec",
            "bench-spark",
            "spark-submit",
            "/workspace/benchmarks/etl/spark_anomalies.py",
            "--action",
            action,
        ]
        if extra_args:
            cmd.extend(extra_args)
        subprocess.run(cmd, check=True)
    finally:
        subprocess.run(
            ["docker", "compose", "-f", str(compose_file), "--profile", "etl", "stop", "spark"],
            check=True,
        )


def apply_late_data(scale: str, rows: int, seed: int) -> None:
    preset = SCALE_PRESETS[scale]
    rng = np.random.default_rng(seed + 101)
    pvz_probs = _zipf_weights(preset.num_pvz)
    base_ts = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    late_tbl = generate_movements_batch(
        rng=rng,
        start_event_id=preset.num_movements + 1,
        batch_len=rows,
        preset=preset,
        pvz_probs=pvz_probs,
        base_ts=base_ts,
    )
    day0 = pa.array([base_ts.date()] * rows, type=pa.date32())
    late_tbl = late_tbl.set_column(late_tbl.schema.get_field_index("event_date"), "event_date", day0)

    out_dir = BENCHMARKS_DIR / ".staging" / "anomalies"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "late_data.parquet"
    pq.write_table(late_tbl, out_file)

    ch_client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
    ch_client.insert_arrow("bench.cargo_movements", _to_clickhouse_arrow(late_tbl))
    print(f"Inserted {rows} late_data rows into ClickHouse.")

    _run_spark_anomaly("late_data", ["--staging-file", "/workspace/benchmarks/.staging/anomalies/late_data.parquet"])


def apply_duplicate_batch(scale: str, rows: int) -> None:
    src_file = BENCHMARKS_DIR / ".staging" / scale / "cargo_movements" / "part-0000.parquet"
    tbl = pq.read_table(src_file).slice(0, rows)
    # Reverse row order to simulate re-batched retry with altered physical block hash (defeating CH block window)
    rev_idx = pa.array(np.arange(tbl.num_rows - 1, -1, -1, dtype=np.int64))
    tbl = tbl.take(rev_idx)

    out_dir = BENCHMARKS_DIR / ".staging" / "anomalies"
    out_dir.mkdir(parents=True, exist_ok=True)
    dup_file = out_dir / "duplicate_batch.parquet"
    pq.write_table(tbl, dup_file)

    ch_client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
    ch_client.insert_arrow("bench.cargo_movements", _to_clickhouse_arrow(tbl))
    print(f"Inserted {tbl.num_rows} re-batched duplicate rows into ClickHouse (raw/MV will reflect duplicates).")

    _run_spark_anomaly(
        "duplicate_batch",
        ["--staging-file", "/workspace/benchmarks/.staging/anomalies/duplicate_batch.parquet"],
    )


def apply_mutations(max_shipment_id: int, freeze_merges: bool = True) -> None:
    """Apply CDC updates (ver=t+10s, is_deleted=0) and tombstone deletes (ver=t+20s, is_deleted=1)."""
    ch_client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
    for tbl in ("bench.shipment_state", "bench.shipment_state_samekey"):
        if freeze_merges:
            ch_client.command(f"SYSTEM STOP MERGES {tbl}")
        # Wave 1: retrospective UPDATE (shipment_id % 5 == 0)
        ch_client.command(f"""
            INSERT INTO {tbl}
            SELECT
                shipment_id, sc_id, pvz_id, flow_type,
                'returned' AS current_status,
                1 AS is_misrouted,
                is_lost,
                0 AS is_deleted,
                total_weight_kg,
                created_at,
                toDateTime64('2026-12-15 12:00:00', 3, 'UTC') AS updated_at,
                batch_id + 1 AS batch_id
            FROM {tbl} FINAL
            WHERE shipment_id <= {max_shipment_id} AND shipment_id % 5 = 0 AND is_deleted = 0
        """)
        # Wave 2: retrospective DELETE encoded as CDC tombstone (shipment_id % 17 == 0, strictly newer version)
        ch_client.command(f"""
            INSERT INTO {tbl}
            SELECT
                shipment_id, sc_id, pvz_id, flow_type,
                current_status,
                is_misrouted,
                is_lost,
                1 AS is_deleted,
                total_weight_kg,
                created_at,
                toDateTime64('2026-12-15 12:00:10', 3, 'UTC') AS updated_at,
                batch_id + 2 AS batch_id
            FROM {tbl} FINAL
            WHERE shipment_id <= {max_shipment_id} AND shipment_id % 17 = 0
        """)
    print(f"Applied CDC UPDATE + tombstone DELETE batches in ClickHouse (id <= {max_shipment_id}, freeze_merges={freeze_merges}).")

    _run_spark_anomaly("mutations", ["--max-shipment-id", str(max_shipment_id)])


def main() -> None:
    parser = argparse.ArgumentParser(description="Emulate stream anomalies or run Iceberg compaction.")
    parser.add_argument("--action", choices=["late_data", "duplicate_batch", "mutations", "compact"], required=True)
    parser.add_argument("--scale", choices=list(SCALE_PRESETS), default="smoke")
    parser.add_argument("--rows", type=int, default=2000)
    parser.add_argument("--max-shipment-id", type=int, default=500)
    parser.add_argument("--no-freeze-merges", action="store_true")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    args = parser.parse_args()

    if args.action == "late_data":
        apply_late_data(args.scale, args.rows, args.seed)
    elif args.action == "duplicate_batch":
        apply_duplicate_batch(args.scale, args.rows)
    elif args.action == "mutations":
        apply_mutations(args.max_shipment_id, freeze_merges=not args.no_freeze_merges)
    elif args.action == "compact":
        _run_spark_anomaly("compact")


if __name__ == "__main__":
    main()
