"""Independent ground-truth & multi-dimensional reconciliation across Level 1, Level 2 (2a/2b), and Level 3 (3a/3b)."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone

import clickhouse_connect
import numpy as np
import pyarrow.parquet as pq
import trino

from benchmarks.config import BENCHMARKS_DIR, CLICKHOUSE_CONFIG, RESULTS_DIR, TRINO_CONFIG


def _query_trino_rows(sql: str) -> list[tuple]:
    conn = trino.dbapi.connect(**TRINO_CONFIG)
    cur = conn.cursor()
    cur.execute(sql)
    return [tuple(r) for r in cur.fetchall()]


def _query_ch_rows(client: clickhouse_connect.driver.Client, sql: str) -> list[tuple]:
    return [tuple(r) for r in client.query(sql).result_rows]


def compute_independent_oracle(scale: str, with_anomalies: bool, max_mut_shipment_id: int = 1_000_000) -> dict:
    """Compute exact per-revision ground truth directly in Python/NumPy from raw staging Parquet + formal rules.

    Completely independent of Iceberg MERGE INTO, Spark SQL, Trino, and ClickHouse.
    Uses compact NumPy bitmaps (~4 MB RAM) to avoid Python set memory overhead.
    """
    staging = BENCHMARKS_DIR / ".staging" / scale
    anom_dir = BENCHMARKS_DIR / ".staging" / "anomalies"

    # 1. Shipment state oracle: apply deterministic (id, ver, is_deleted) semantics
    st_tbl = pq.read_table(staging / "shipment_state" / "part-000.parquet")
    sids = st_tbl["shipment_id"].to_numpy().copy()
    scs = st_tbl["sc_id"].to_numpy().copy()
    misrouted = st_tbl["is_misrouted"].to_numpy().astype(np.int64).copy()
    lost = st_tbl["is_lost"].to_numpy().astype(np.int64).copy()
    weights = st_tbl["total_weight_kg"].to_numpy().copy()
    alive = np.ones(len(sids), dtype=bool)
    max_ship_id = int(np.max(sids)) if len(sids) else 2_000_000

    if with_anomalies:
        upd_mask = (sids <= max_mut_shipment_id) & (sids % 5 == 0)
        misrouted[upd_mask] = 1
        del_mask = (sids <= max_mut_shipment_id) & (sids % 17 == 0)
        alive[del_mask] = False

    state_per_sc = {}
    for sc in range(1, 13):
        m = alive & (scs == sc)
        state_per_sc[sc] = {
            "rows": int(np.sum(m)),
            "misrouted": int(np.sum(misrouted[m])),
            "lost": int(np.sum(lost[m])),
            "weight": round(float(np.sum(weights[m])), 2),
        }

    # 2. Cargo movements oracle: exact deduplication by event_id using compact NumPy bitmaps
    seen_shipments = np.zeros(max_ship_id + 10, dtype=bool)
    base_event_ids_part0: np.ndarray | None = None
    mov_per_sc = {sc: {"rows": 0, "weight": 0.0} for sc in range(1, 13)}

    files = list(sorted((staging / "cargo_movements").glob("part-*.parquet")))
    if with_anomalies:
        if (anom_dir / "late_data.parquet").exists():
            files.append(anom_dir / "late_data.parquet")
        if (anom_dir / "duplicate_batch.parquet").exists():
            files.append(anom_dir / "duplicate_batch.parquet")

    total_rows = 0
    total_weight = 0.0
    for f in files:
        t = pq.read_table(f, columns=["event_id", "shipment_id", "sc_id", "weight_kg"])
        eids = t["event_id"].to_numpy()
        shps = t["shipment_id"].to_numpy()
        mscs = t["sc_id"].to_numpy()
        mwts = t["weight_kg"].to_numpy()

        if f.name == "part-0000.parquet":
            base_event_ids_part0 = np.sort(eids.copy())
        elif f.name == "duplicate_batch.parquet" and base_event_ids_part0 is not None:
            # Exact set difference against already ingested event_ids
            dup_mask = np.isin(eids, base_event_ids_part0, assume_unique=False)
            keep = ~dup_mask
            eids, shps, mscs, mwts = eids[keep], shps[keep], mscs[keep], mwts[keep]

        if len(eids) == 0:
            continue

        total_rows += int(len(eids))
        total_weight += float(np.sum(mwts))
        seen_shipments[shps] = True
        for sc in range(1, 13):
            sm = mscs == sc
            if np.any(sm):
                mov_per_sc[sc]["rows"] += int(np.sum(sm))
                mov_per_sc[sc]["weight"] += float(np.sum(mwts[sm]))

    for sc in range(1, 13):
        mov_per_sc[sc]["weight"] = round(mov_per_sc[sc]["weight"], 2)

    return {
        "with_anomalies": with_anomalies,
        "cargo_movements_oracle": {
            "rows": total_rows,
            "distinct_event_ids": total_rows,
            "unique_shipments": int(np.sum(seen_shipments)),
            "total_weight": round(total_weight, 2),
            "per_sc": mov_per_sc,
        },
        "shipment_state_oracle": {
            "rows": int(np.sum(alive)),
            "distinct_shipment_ids": int(np.sum(alive)),
            "misrouted": int(np.sum(misrouted[alive])),
            "lost": int(np.sum(lost[alive])),
            "total_weight": round(float(np.sum(weights[alive])), 2),
            "per_sc": state_per_sc,
        },
    }


def _max_sc_delta(oracle_per_sc: dict[int, dict], rows: list[tuple], check_misrouted: bool = False) -> dict:
    by_sc = {int(r[0]): r for r in rows}
    max_row_delta = 0
    max_wt_delta = 0.0
    max_mis_delta = 0
    for sc, ref in oracle_per_sc.items():
        got = by_sc.get(sc)
        if got is None:
            max_row_delta = max(max_row_delta, ref["rows"])
            continue
        max_row_delta = max(max_row_delta, abs(int(got[1]) - ref["rows"]))
        if check_misrouted:
            max_mis_delta = max(max_mis_delta, abs(int(got[2]) - ref["misrouted"]))
            max_wt_delta = max(max_wt_delta, abs(float(got[3]) - ref["weight"]))
        else:
            max_wt_delta = max(max_wt_delta, abs(float(got[2]) - ref["weight"]))
    res = {"max_sc_row_abs_delta": max_row_delta, "max_sc_weight_abs_delta": round(max_wt_delta, 3)}
    if check_misrouted:
        res["max_sc_misrouted_abs_delta"] = max_mis_delta
    return res


def run_reconciliation(scale: str = "full", with_anomalies: bool = False, max_mut_id: int = 1_000_000) -> dict:
    oracle = compute_independent_oracle(scale=scale, with_anomalies=with_anomalies, max_mut_shipment_id=max_mut_id)
    mov_ref = oracle["cargo_movements_oracle"]
    st_ref = oracle["shipment_state_oracle"]

    ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)

    l1_mov_base = _query_trino_rows(
        "SELECT COUNT(*), COUNT(DISTINCT shipment_id), ROUND(SUM(weight_kg), 2) "
        "FROM iceberg.bench.cargo_movements"
    )[0]
    # Check exact event_id uniqueness in 5-day slices to stay well below Trino's 921 MB per-query memory cap
    l1_distinct_eids = 0
    for d0 in range(0, 30, 5):
        d1 = min(29, d0 + 4)
        c_slice = _query_trino_rows(
            f"SELECT COUNT(DISTINCT event_id) FROM iceberg.bench.cargo_movements "
            f"WHERE event_date BETWEEN DATE '2026-11-01' + INTERVAL '{d0}' DAY "
            f"AND DATE '2026-11-01' + INTERVAL '{d1}' DAY"
        )[0][0]
        l1_distinct_eids += int(c_slice)
    l1_mov = (l1_mov_base[0], l1_distinct_eids, l1_mov_base[1], l1_mov_base[2])
    l2_mov = _query_ch_rows(
        ch,
        "SELECT count(), uniqExact(event_id), uniqExact(shipment_id), round(sum(weight_kg), 2) "
        "FROM bench.cargo_movements",
    )[0]
    l3a_mov = _query_ch_rows(
        ch,
        "SELECT countMerge(events_cnt), uniqMerge(unique_shipments), round(sumMerge(total_weight_kg), 2) "
        "FROM bench.agg_daily_sc_zone",
    )[0]
    l3b_mov = _query_ch_rows(
        ch,
        "SELECT countMerge(events_cnt), uniqMerge(unique_shipments), round(sumMerge(total_weight_kg), 2) "
        "FROM bench.agg_daily_sc_zone_3b",
    )[0]

    l1_mov_sc = _query_trino_rows(
        "SELECT sc_id, COUNT(*), ROUND(SUM(weight_kg), 2) FROM iceberg.bench.cargo_movements GROUP BY sc_id"
    )
    l2_mov_sc = _query_ch_rows(
        ch, "SELECT sc_id, count(), round(sum(weight_kg), 2) FROM bench.cargo_movements GROUP BY sc_id"
    )
    l3a_mov_sc = _query_ch_rows(
        ch,
        "SELECT sc_id, countMerge(events_cnt), round(sumMerge(total_weight_kg), 2) "
        "FROM bench.agg_daily_sc_zone GROUP BY sc_id",
    )
    l3b_mov_sc = _query_ch_rows(
        ch,
        "SELECT sc_id, countMerge(events_cnt), round(sumMerge(total_weight_kg), 2) "
        "FROM bench.agg_daily_sc_zone_3b GROUP BY sc_id",
    )

    approx_rows = _query_ch_rows(
        ch,
        """
        SELECT
            a.sc_id,
            e.exact_uniq,
            a.approx_uniq,
            e.exact_p95,
            a.approx_p95
        FROM (
            SELECT sc_id, uniqExact(shipment_id) AS exact_uniq, quantileExact(0.95)(lead_time_sec) AS exact_p95
            FROM bench.cargo_movements
            WHERE event_id <= 15020000
            GROUP BY sc_id
        ) e
        INNER JOIN (
            SELECT
                sc_id,
                uniqMerge(unique_shipments) AS approx_uniq,
                quantilesMerge(0.5, 0.95)(lead_time_quantiles)[2] AS approx_p95
            FROM bench.agg_daily_sc_zone_3b
            GROUP BY sc_id
        ) a ON e.sc_id = a.sc_id
        ORDER BY a.sc_id
        """,
    )
    uniq_sc_errs = [abs(r[2] - r[1]) / max(r[1], 1) for r in approx_rows]
    p95_sc_errs = [abs(float(r[4]) - float(r[3])) / max(float(r[3]), 1.0) for r in approx_rows]

    l1_st = _query_trino_rows(
        "SELECT COUNT(*), COUNT(DISTINCT shipment_id), SUM(CASE WHEN is_misrouted THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN is_lost THEN 1 ELSE 0 END), ROUND(SUM(total_weight_kg), 2) FROM iceberg.bench.shipment_state"
    )[0]
    l2a_nofinal = _query_ch_rows(
        ch,
        "SELECT count(), uniqExact(shipment_id), sum(is_misrouted), sum(is_lost), round(sum(total_weight_kg), 2) "
        "FROM bench.shipment_state WHERE is_deleted = 0",
    )[0]
    l2a_raw_physical_rows = _query_ch_rows(ch, "SELECT count() FROM bench.shipment_state")[0][0]
    l2a_final = _query_ch_rows(
        ch,
        "SELECT count(), uniqExact(shipment_id), sum(is_misrouted), sum(is_lost), round(sum(total_weight_kg), 2) "
        "FROM bench.shipment_state FINAL WHERE is_deleted = 0",
    )[0]
    l2a_samekey_final = _query_ch_rows(
        ch,
        "SELECT count(), uniqExact(shipment_id), sum(is_misrouted), sum(is_lost), round(sum(total_weight_kg), 2) "
        "FROM bench.shipment_state_samekey FINAL WHERE is_deleted = 0",
    )[0]
    l2b_st = _query_ch_rows(
        ch,
        "SELECT count(), uniqExact(shipment_id), sum(is_misrouted), sum(is_lost), round(sum(total_weight_kg), 2) "
        "FROM bench.shipment_state_2b WHERE is_deleted = 0",
    )[0]

    l1_st_sc = _query_trino_rows(
        "SELECT sc_id, COUNT(*), SUM(CASE WHEN is_misrouted THEN 1 ELSE 0 END), ROUND(SUM(total_weight_kg), 2) "
        "FROM iceberg.bench.shipment_state GROUP BY sc_id"
    )
    l2a_final_sc = _query_ch_rows(
        ch,
        "SELECT sc_id, count(), sum(is_misrouted), round(sum(total_weight_kg), 2) "
        "FROM bench.shipment_state FINAL WHERE is_deleted = 0 GROUP BY sc_id",
    )
    l2b_st_sc = _query_ch_rows(
        ch,
        "SELECT sc_id, count(), sum(is_misrouted), round(sum(total_weight_kg), 2) "
        "FROM bench.shipment_state_2b WHERE is_deleted = 0 GROUP BY sc_id",
    )

    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "with_anomalies": with_anomalies,
        "independent_oracle_summary": {
            "cargo_movements_rows": mov_ref["rows"],
            "cargo_movements_unique_shipments": mov_ref["unique_shipments"],
            "cargo_movements_total_weight": mov_ref["total_weight"],
            "shipment_state_rows": st_ref["rows"],
            "shipment_state_misrouted": st_ref["misrouted"],
            "shipment_state_lost": st_ref["lost"],
            "shipment_state_total_weight": st_ref["total_weight"],
        },
        "cargo_movements": {
            "level1_iceberg": {
                "rows": l1_mov[0],
                "distinct_event_id": l1_mov[1],
                "unique_shipments": l1_mov[2],
                "total_weight": l1_mov[3],
                "row_delta_vs_oracle": int(l1_mov[0] - mov_ref["rows"]),
                **_max_sc_delta(mov_ref["per_sc"], l1_mov_sc),
            },
            "level2_ch_direct": {
                "rows": l2_mov[0],
                "distinct_event_id": l2_mov[1],
                "unique_shipments": l2_mov[2],
                "total_weight": l2_mov[3],
                "row_delta_vs_oracle": int(l2_mov[0] - mov_ref["rows"]),
                **_max_sc_delta(mov_ref["per_sc"], l2_mov_sc),
            },
            "level3a_ch_mv": {
                "rows": l3a_mov[0],
                "unique_shipments_approx": l3a_mov[1],
                "unique_rel_err_vs_oracle": round(abs(l3a_mov[1] - mov_ref["unique_shipments"]) / mov_ref["unique_shipments"], 5),
                "total_weight": l3a_mov[2],
                "row_delta_vs_oracle": int(l3a_mov[0] - mov_ref["rows"]),
                **_max_sc_delta(mov_ref["per_sc"], l3a_mov_sc),
            },
            "level3b_ch_agg": {
                "rows": l3b_mov[0],
                "unique_shipments_approx": l3b_mov[1],
                "unique_rel_err_vs_oracle": round(abs(l3b_mov[1] - mov_ref["unique_shipments"]) / mov_ref["unique_shipments"], 5),
                "total_weight": l3b_mov[2],
                "row_delta_vs_oracle": int(l3b_mov[0] - mov_ref["rows"]),
                **_max_sc_delta(mov_ref["per_sc"], l3b_mov_sc),
                "per_sc_uniq_rel_err_max": round(max(uniq_sc_errs), 5) if uniq_sc_errs else None,
                "per_sc_p95_rel_err_max": round(max(p95_sc_errs), 5) if p95_sc_errs else None,
            },
        },
        "shipment_state": {
            "level1_iceberg": {
                "rows": l1_st[0],
                "distinct_keys": l1_st[1],
                "misrouted": l1_st[2],
                "lost": l1_st[3],
                "total_weight": l1_st[4],
                "row_delta_vs_oracle": int(l1_st[0] - st_ref["rows"]),
                **_max_sc_delta(st_ref["per_sc"], l1_st_sc, check_misrouted=True),
            },
            "level2a_nofinal": {
                "physical_rows_with_tombstones": int(l2a_raw_physical_rows),
                "rows_is_deleted_0": l2a_nofinal[0],
                "distinct_keys": l2a_nofinal[1],
                "misrouted": l2a_nofinal[2],
                "lost": l2a_nofinal[3],
                "total_weight": l2a_nofinal[4],
                "row_delta_vs_oracle": int(l2a_nofinal[0] - st_ref["rows"]),
                "misrouted_delta_vs_oracle": int(l2a_nofinal[2] - st_ref["misrouted"]),
            },
            "level2a_final": {
                "rows": l2a_final[0],
                "distinct_keys": l2a_final[1],
                "misrouted": l2a_final[2],
                "lost": l2a_final[3],
                "total_weight": l2a_final[4],
                "row_delta_vs_oracle": int(l2a_final[0] - st_ref["rows"]),
                **_max_sc_delta(st_ref["per_sc"], l2a_final_sc, check_misrouted=True),
            },
            "level2a_samekey_final": {
                "rows": l2a_samekey_final[0],
                "distinct_keys": l2a_samekey_final[1],
                "misrouted": l2a_samekey_final[2],
                "lost": l2a_samekey_final[3],
                "total_weight": l2a_samekey_final[4],
                "row_delta_vs_oracle": int(l2a_samekey_final[0] - st_ref["rows"]),
            },
            "level2b_replace_partition": {
                "rows": l2b_st[0],
                "distinct_keys": l2b_st[1],
                "misrouted": l2b_st[2],
                "lost": l2b_st[3],
                "total_weight": l2b_st[4],
                "row_delta_vs_oracle": int(l2b_st[0] - st_ref["rows"]),
                **_max_sc_delta(st_ref["per_sc"], l2b_st_sc, check_misrouted=True),
            },
        },
    }

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    tag = "post_anom" if with_anomalies else "clean"
    out_file = RESULTS_DIR / f"reconciliation_{tag}_{ts_tag}.json"
    out_file.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"Saved independent reconciliation report to {out_file}")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Independent multi-dimensional reconciliation across all levels.")
    parser.add_argument("--scale", default="full")
    parser.add_argument("--with-anomalies", action="store_true")
    parser.add_argument("--max-mut-id", type=int, default=1_000_000)
    args = parser.parse_args()
    run_reconciliation(scale=args.scale, with_anomalies=args.with_anomalies, max_mut_id=args.max_mut_id)


if __name__ == "__main__":
    main()
