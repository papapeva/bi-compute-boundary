"""Reconciliation check across Level 1 (Iceberg/Trino), Level 2 (ClickHouse), Level 3 (CH Agg), and ground truth."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import clickhouse_connect
import trino

from benchmarks.config import BENCHMARKS_DIR, CLICKHOUSE_CONFIG, RESULTS_DIR, TRINO_CONFIG


def _query_trino(sql: str) -> tuple:
    conn = trino.dbapi.connect(**TRINO_CONFIG)
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    return tuple(rows[0]) if rows else ()


def _query_ch(client: clickhouse_connect.driver.Client, sql: str) -> tuple:
    res = client.query(sql)
    return tuple(res.result_rows[0]) if res.result_rows else ()


def run_reconciliation(scale: str | None = None) -> dict:
    ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)

    l1_mov = _query_trino(
        "SELECT COUNT(*), COUNT(DISTINCT shipment_id), ROUND(SUM(weight_kg), 2) FROM iceberg.bench.cargo_movements"
    )
    l2_mov = _query_ch(
        ch,
        "SELECT count(), uniqExact(shipment_id), round(sum(weight_kg), 2) FROM bench.cargo_movements",
    )
    l3_mov = _query_ch(
        ch,
        "SELECT countMerge(events_cnt), uniqExactMerge(unique_shipments), round(sumMerge(total_weight_kg), 2) FROM bench.agg_daily_sc_zone",
    )

    l1_state = _query_trino(
        """
        SELECT
            COUNT(*),
            SUM(CASE WHEN is_misrouted THEN 1 ELSE 0 END),
            SUM(CASE WHEN is_lost THEN 1 ELSE 0 END),
            ROUND(SUM(total_weight_kg), 2)
        FROM iceberg.bench.shipment_state
        """
    )
    l2_state = _query_ch(
        ch,
        """
        SELECT
            count(),
            sum(is_misrouted),
            sum(is_lost),
            round(sum(total_weight_kg), 2)
        FROM bench.shipment_state FINAL
        """,
    )

    report: dict = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "cargo_movements": {
            "level1_iceberg": {"rows": l1_mov[0], "unique_shipments": l1_mov[1], "total_weight": l1_mov[2]},
            "level2_clickhouse": {"rows": l2_mov[0], "unique_shipments": l2_mov[1], "total_weight": l2_mov[2]},
            "level3_ch_agg": {"rows": l3_mov[0], "unique_shipments": l3_mov[1], "total_weight": l3_mov[2]},
            "all_levels_match": (l1_mov[0] == l2_mov[0] == l3_mov[0])
            and (l1_mov[1] == l2_mov[1] == l3_mov[1])
            and (abs(float(l1_mov[2]) - float(l2_mov[2])) < 1.0)
            and (abs(float(l2_mov[2]) - float(l3_mov[2])) < 1.0),
        },
        "shipment_state": {
            "level1_iceberg": {
                "rows": l1_state[0],
                "misrouted": l1_state[1],
                "lost": l1_state[2],
                "total_weight": l1_state[3],
            },
            "level2_clickhouse_final": {
                "rows": l2_state[0],
                "misrouted": l2_state[1],
                "lost": l2_state[2],
                "total_weight": l2_state[3],
            },
            "levels_match": (l1_state[0] == l2_state[0])
            and (l1_state[1] == l2_state[1])
            and (l1_state[2] == l2_state[2])
            and (abs(float(l1_state[3]) - float(l2_state[3])) < 1.0),
        },
    }

    if scale:
        gt_file = BENCHMARKS_DIR / f"ground_truth_{scale}.json"
        if gt_file.exists():
            gt = json.loads(gt_file.read_text(encoding="utf-8"))
            report["ground_truth"] = gt
            report["matches_ground_truth"] = (
                l1_mov[0] == gt["cargo_movements_rows"]
                and l1_state[0] == gt["shipment_state_rows"]
            )

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_file = RESULTS_DIR / f"reconciliation_{ts_tag}.json"
    out_file.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"Saved reconciliation report to {out_file}")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Reconcile row counts and checksums across all levels.")
    parser.add_argument("--scale", help="Optional scale name to compare against ground_truth_<scale>.json")
    args = parser.parse_args()
    run_reconciliation(scale=args.scale)


if __name__ == "__main__":
    main()
