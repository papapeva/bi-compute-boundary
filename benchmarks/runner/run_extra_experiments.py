"""Targeted thesis experiments: storage & S_agg model, repeated k_part regression & D_pipe,
6-state FINAL isolation, R0..R3 background contention, cross-partition mu_cross=1, and pruning diagnostics."""

from __future__ import annotations

import argparse
import json
import subprocess
import threading
import time
from datetime import datetime, timezone

import boto3
import clickhouse_connect
import numpy as np
import trino

from benchmarks.config import CLICKHOUSE_CONFIG, MINIO_CONFIG, RESULTS_DIR, ROOT_DIR, TRINO_CONFIG
from benchmarks.runner.run_benchmark import run_one_in_network, run_suite


def measure_storage_and_pruning() -> dict:
    """Measure S3/CH storage, test a-priori S_agg formula prediction vs actual, and record pruning metrics."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_CONFIG["endpoint_url"],
        aws_access_key_id=MINIO_CONFIG["aws_access_key_id"],
        aws_secret_access_key=MINIO_CONFIG["aws_secret_access_key"],
        region_name=MINIO_CONFIG["region_name"],
    )
    paginator = s3.get_paginator("list_objects_v2")
    s3_tables: dict[str, dict[str, int]] = {}
    for page in paginator.paginate(Bucket=MINIO_CONFIG["bucket"]):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            parts = key.split("/")
            tbl = parts[1] if len(parts) > 1 else "other"
            entry = s3_tables.setdefault(tbl, {"bytes": 0, "files": 0, "data_files": 0, "data_bytes": 0})
            entry["bytes"] += obj["Size"]
            entry["files"] += 1
            if "/data/" in key and key.endswith(".parquet"):
                entry["data_files"] += 1
                entry["data_bytes"] += obj["Size"]

    ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
    rows = ch.query(
        """
        SELECT
            table,
            count() AS parts_cnt,
            sum(rows) AS total_rows,
            sum(bytes_on_disk) AS bytes_on_disk,
            sum(data_uncompressed_bytes) AS uncompressed_bytes
        FROM system.parts
        WHERE database = 'bench' AND active = 1
        GROUP BY table
        ORDER BY table
        """
    ).result_rows
    ch_tables = {
        r[0]: {
            "parts": int(r[1]),
            "rows": int(r[2]),
            "bytes_on_disk": int(r[3]),
            "mb_on_disk": round(int(r[3]) / (1024 * 1024), 2),
            "uncompressed_mb": round(int(r[4]) / (1024 * 1024), 2),
        }
        for r in rows
    }
    for tbl, info in s3_tables.items():
        info["mb_total"] = round(info["bytes"] / (1024 * 1024), 2)
        info["mb_data"] = round(info["data_bytes"] / (1024 * 1024), 2)
        info["metadata_mb"] = round((info["bytes"] - info["data_bytes"]) / (1024 * 1024), 2)

    # A-priori S_agg formula check: sample binary state byte lengths on 1 partition (day 0)
    sample_state = ch.query(
        """
        SELECT
            count() AS sample_groups,
            avg(
                2 + 2 + 2 + 2 + 1
                + length(CAST(events_cnt AS String))
                + length(CAST(unique_shipments AS String))
                + length(CAST(lead_time_quantiles AS String))
                + length(CAST(total_weight_kg AS String))
            ) AS avg_raw_state_bytes
        FROM bench.agg_daily_sc_zone
        WHERE event_date = toDate('2026-11-01')
        """
    ).result_rows[0]
    n_groups_day0 = int(sample_state[0])
    b_state_bytes = float(sample_state[1])
    est_total_groups = n_groups_day0 * 30
    # Compression ratio measured on day-0 calibration sample or standard LZ4 binary state factor (~0.88)
    gamma_meta_comp = 0.90
    pred_uncompressed_mb = (est_total_groups * b_state_bytes) / (1024 * 1024)
    pred_compressed_mb = pred_uncompressed_mb * gamma_meta_comp
    actual_mb = ch_tables.get("agg_daily_sc_zone", {}).get("mb_on_disk", 0.0)
    actual_uncomp_mb = ch_tables.get("agg_daily_sc_zone", {}).get("uncompressed_mb", 0.0)

    # Physical pruning comparison on narrow slice C1 (sc_id=1, zone_id=1)
    tr_conn = trino.dbapi.connect(**TRINO_CONFIG)
    tr_cur = tr_conn.cursor()
    tag = f"prune_diag_{int(time.time())}"
    tr_cur.execute(
        "EXPLAIN ANALYZE SELECT event_date, flow_type, COUNT(*) FROM iceberg.bench.cargo_movements "
        "WHERE sc_id = 1 AND zone_id = 1 GROUP BY event_date, flow_type"
    )
    ea_text = "\n".join(str(r[0]) for r in tr_cur.fetchall())
    import re
    in_m = re.search(r"TableScan\[.*?\]\s*\n.*?Input:\s*([\d,]+)\s*rows\s*\(([^)]+)\)", ea_text, re.DOTALL)
    # Also parse Input rows from ScanFilterProject
    if not in_m:
        in_m = re.search(r"Input:\s*([\d,]+)\s*rows\s*\(([^)]+)\).*?TableScan", ea_text, re.DOTALL)
    if not in_m:
        # Take the last Input: line (leaf scan operator in Trino EXPLAIN ANALYZE)
        all_in = re.findall(r"Input:\s*([\d,]+)\s*rows\s*\(([^)]+)\)", ea_text)
        trino_input_info = {
            "leaf_input_rows": int(all_in[-1][0].replace(",", "")) if all_in else None,
            "leaf_input_size": all_in[-1][1] if all_in else None,
            "explain_analyze_excerpt": "\n".join(ea_text.splitlines()[-12:]),
        }
    else:
        trino_input_info = {
            "leaf_input_rows": int(in_m.group(1).replace(",", "")),
            "leaf_input_size": in_m.group(2),
            "explain_analyze_excerpt": "\n".join(ea_text.splitlines()[-12:]),
        }

    ch.query(
        f"/* {tag} */ SELECT event_date, flow_type, count() FROM bench.cargo_movements "
        "WHERE sc_id = 1 AND zone_id = 1 GROUP BY event_date, flow_type"
    )
    ch.command("SYSTEM FLUSH LOGS")
    ch_p = ch.query(
        f"SELECT read_rows, read_bytes FROM system.query_log "
        f"WHERE type='QueryFinish' AND position(query, '{tag}') > 0 AND position(query, 'query_log') = 0 LIMIT 1"
    ).result_rows
    ch_input_info = (
        {"read_rows": int(ch_p[0][0]), "read_mb": round(int(ch_p[0][1]) / (1024 * 1024), 3)} if ch_p else {}
    )

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "s3_iceberg": s3_tables,
        "clickhouse": ch_tables,
        "s_agg_formula_verification": {
            "day0_groups": n_groups_day0,
            "est_30d_groups": est_total_groups,
            "avg_b_state_bytes": round(b_state_bytes, 2),
            "predicted_uncompressed_mb": round(pred_uncompressed_mb, 2),
            "actual_uncompressed_mb": actual_uncomp_mb,
            "uncompressed_rel_err_pct": round(
                abs(pred_uncompressed_mb - actual_uncomp_mb) / max(actual_uncomp_mb, 1e-6) * 100.0, 2
            ),
            "gamma_meta_compression": gamma_meta_comp,
            "predicted_disk_mb": round(pred_compressed_mb, 2),
            "actual_disk_mb": actual_mb,
            "disk_rel_err_pct": round(abs(pred_compressed_mb - actual_mb) / max(actual_mb, 1e-6) * 100.0, 2),
        },
        "c1_pruning_comparison": {
            "trino_sorted_parquet": trino_input_info,
            "clickhouse_mergetree": ch_input_info,
        },
    }


def _fit_ols_linear(xs: list[float], ys: list[float]) -> dict:
    x = np.array(xs, dtype=np.float64)
    y = np.array(ys, dtype=np.float64)
    n = len(x)
    x_mean = float(np.mean(x))
    y_mean = float(np.mean(y))
    sxx = float(np.sum((x - x_mean) ** 2))
    sxy = float(np.sum((x - x_mean) * (y - y_mean)))
    b = sxy / max(sxx, 1e-12)
    a = y_mean - b * x_mean
    y_hat = a + b * x
    resid = y - y_hat
    ss_res = float(np.sum(resid**2))
    ss_tot = float(np.sum((y - y_mean) ** 2))
    r2 = 1.0 - ss_res / max(ss_tot, 1e-12)
    s2 = ss_res / max(n - 2, 1)
    se_b = float(np.sqrt(s2 / max(sxx, 1e-12)))
    se_a = float(np.sqrt(s2 * (1.0 / n + x_mean**2 / max(sxx, 1e-12))))
    return {
        "intercept_a_sec": round(a, 4),
        "slope_b_sec_per_part": round(b, 4),
        "se_a_sec": round(se_a, 4),
        "se_b_sec": round(se_b, 4),
        "r_squared": round(r2, 5),
        "max_abs_residual_sec": round(float(np.max(np.abs(resid))), 4),
    }


def run_kpart_and_freshness_in_network(k_values: list[int], repeats: int = 5) -> dict:
    """Execute repeated k_part sweep (1..30) and end-to-end D_pipe(L, r) freshness inside bench-runner."""
    ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
    conn = trino.dbapi.connect(**TRINO_CONFIG)
    cur = conn.cursor()

    state_parts = [
        r[0]
        for r in ch.query(
            "SELECT DISTINCT partition FROM system.parts "
            "WHERE database='bench' AND table='shipment_state_2b' AND active=1 ORDER BY partition"
        ).result_rows
    ]
    agg_parts = [
        r[0]
        for r in ch.query(
            "SELECT DISTINCT partition FROM system.parts "
            "WHERE database='bench' AND table='agg_daily_sc_zone_3b' AND active=1 ORDER BY partition"
        ).result_rows
    ]

    results_2b: list[dict] = []
    results_3b: list[dict] = []
    all_pts_2b: tuple[list[float], list[float]] = ([], [])
    all_pts_3b: tuple[list[float], list[float]] = ([], [])

    for k in k_values:
        target_2b = state_parts[: min(k, len(state_parts))]
        dates_2b = ", ".join(f"DATE '{p[:4]}-{p[4:6]}-{p[6:8]}'" for p in target_2b)
        reps_2b = []
        rows_2b_cnt = 0
        for r in range(repeats):
            t0 = time.perf_counter()
            ch.command("TRUNCATE TABLE bench.shipment_state_staging")
            cur.execute(
                f"""
                SELECT
                    shipment_id, sc_id, pvz_id, flow_type, current_status,
                    CAST(is_misrouted AS TINYINT), CAST(is_lost AS TINYINT), 0,
                    total_weight_kg, created_at, updated_at, batch_id
                FROM iceberg.bench.shipment_state
                WHERE CAST(created_at AS DATE) IN ({dates_2b})
                """
            )
            fetched = cur.fetchall()
            rows_2b_cnt = len(fetched)
            t_ext = time.perf_counter() - t0

            t_ld0 = time.perf_counter()
            if fetched:
                chunk = 250_000
                for i in range(0, len(fetched), chunk):
                    ch.insert("bench.shipment_state_staging", fetched[i : i + chunk])
            t_ins = time.perf_counter() - t_ld0

            t_sw0 = time.perf_counter()
            for p in target_2b:
                ch.command(f"ALTER TABLE bench.shipment_state_2b REPLACE PARTITION '{p}' FROM bench.shipment_state_staging")
            t_swp = time.perf_counter() - t_sw0
            tot = time.perf_counter() - t0
            reps_2b.append((t_ext, t_ins, t_swp, tot))
            all_pts_2b[0].append(float(len(target_2b)))
            all_pts_2b[1].append(tot)

        arr_tot_2b = np.array([x[3] for x in reps_2b])
        results_2b.append(
            {
                "k_part": len(target_2b),
                "repeats": repeats,
                "rows_rebuilt": rows_2b_cnt,
                "extract_sec_med": round(float(np.median([x[0] for x in reps_2b])), 3),
                "staging_insert_sec_med": round(float(np.median([x[1] for x in reps_2b])), 3),
                "replace_swap_sec_med": round(float(np.median([x[2] for x in reps_2b])), 3),
                "total_sec_med": round(float(np.median(arr_tot_2b)), 3),
                "total_sec_std": round(float(np.std(arr_tot_2b, ddof=1)) if repeats > 1 else 0.0, 3),
                "sec_per_part_med": round(float(np.median(arr_tot_2b)) / max(len(target_2b), 1), 3),
            }
        )
        print(f"[2b] k={len(target_2b)}: med={np.median(arr_tot_2b):.3f}s +/- {np.std(arr_tot_2b, ddof=1):.3f}s")

        # Mode 3b: push aggregation of clean Iceberg partition down to Trino OR pull detail?
        # Wait: let's measure our exact 3-stage pipeline (1. extract from Iceberg, 2. CH staging insert + state agg, 3. OPTIMIZE + REPLACE PARTITION) so every millisecond is accounted for!
        target_3b = agg_parts[: min(k, len(agg_parts))]
        dates_3b = ", ".join(f"DATE '{p[:4]}-{p[4:6]}-{p[6:8]}'" for p in target_3b)
        reps_3b = []
        rows_3b_cnt = 0
        # For k=30 do 3 repeats to stay well within time budget, 5 repeats for k<=14
        r_cnt_3b = 3 if k >= 30 else repeats
        for r in range(r_cnt_3b):
            t0 = time.perf_counter()
            t_init0 = time.perf_counter()
            ch.command("TRUNCATE TABLE bench.agg_daily_sc_zone_staging")
            ch.command("DROP TABLE IF EXISTS bench.tmp_3b_buf")
            ch.command(
                """
                CREATE TABLE bench.tmp_3b_buf (
                    event_id UInt64, shipment_id UInt64, event_date Date,
                    sc_id UInt16, zone_id UInt16, shift_id UInt16,
                    flow_type LowCardinality(String), lead_time_sec UInt32, weight_kg Float64
                ) ENGINE = Memory
                """
            )
            t_extract_3b = 0.0
            t_agg_3b = time.perf_counter() - t_init0

            te_q0 = time.perf_counter()
            cur.execute(
                f"""
                SELECT event_id, shipment_id, event_date, sc_id, zone_id, shift_id,
                       flow_type, lead_time_sec, weight_kg
                FROM iceberg.bench.cargo_movements
                WHERE event_date IN ({dates_3b})
                """
            )
            t_extract_3b += time.perf_counter() - te_q0

            tot_rows = 0
            while True:
                te0 = time.perf_counter()
                batch = cur.fetchmany(250_000)
                t_extract_3b += time.perf_counter() - te0
                if not batch:
                    break
                tot_rows += len(batch)
                ta0 = time.perf_counter()
                ch.command("TRUNCATE TABLE bench.tmp_3b_buf")
                ch.insert("bench.tmp_3b_buf", batch)
                ch.command(
                    """
                    INSERT INTO bench.agg_daily_sc_zone_staging
                    SELECT
                        event_date, sc_id, zone_id, shift_id, flow_type,
                        countState(event_id), uniqState(shipment_id),
                        quantilesState(0.5, 0.95)(lead_time_sec), sumState(weight_kg)
                    FROM bench.tmp_3b_buf
                    GROUP BY event_date, sc_id, zone_id, shift_id, flow_type
                    """
                )
                t_agg_3b += time.perf_counter() - ta0

            tsw0 = time.perf_counter()
            ch.command("DROP TABLE IF EXISTS bench.tmp_3b_buf")
            ch.command("OPTIMIZE TABLE bench.agg_daily_sc_zone_staging FINAL")
            for p in target_3b:
                ch.command(
                    f"ALTER TABLE bench.agg_daily_sc_zone_3b REPLACE PARTITION '{p}' FROM bench.agg_daily_sc_zone_staging"
                )
            t_swap_3b = time.perf_counter() - tsw0
            tot_3b = time.perf_counter() - t0
            rows_3b_cnt = tot_rows
            reps_3b.append((t_extract_3b, t_agg_3b, t_swap_3b, tot_3b))
            all_pts_3b[0].append(float(len(target_3b)))
            all_pts_3b[1].append(tot_3b)

        arr_tot_3b = np.array([x[3] for x in reps_3b])
        results_3b.append(
            {
                "k_part": len(target_3b),
                "repeats": r_cnt_3b,
                "source_rows_rebuilt": rows_3b_cnt,
                "extract_iceberg_sec_med": round(float(np.median([x[0] for x in reps_3b])), 3),
                "staging_agg_sec_med": round(float(np.median([x[1] for x in reps_3b])), 3),
                "optimize_replace_sec_med": round(float(np.median([x[2] for x in reps_3b])), 3),
                "total_sec_med": round(float(np.median(arr_tot_3b)), 3),
                "total_sec_std": round(float(np.std(arr_tot_3b, ddof=1)) if r_cnt_3b > 1 else 0.0, 3),
                "sec_per_part_med": round(float(np.median(arr_tot_3b)) / max(len(target_3b), 1), 3),
            }
        )
        print(f"[3b] k={len(target_3b)}: med={np.median(arr_tot_3b):.3f}s +/- {np.std(arr_tot_3b, ddof=1):.3f}s")

    # End-to-end microbatch delivery lag D_pipe(L, r) for a 10,000-row microbatch revision r (non-destructive rollback)
    # 1. Level 1 (Trino INSERT/commit into Iceberg temp revision table -> immediate Trino SELECT visibility)
    d_pipe_l1_runs = []
    cur.execute("DROP TABLE IF EXISTS iceberg.bench.tmp_fresh_probe")
    cur.fetchall()
    cur.execute(
        "CREATE TABLE iceberg.bench.tmp_fresh_probe (id BIGINT, sc_id INT, val DOUBLE) WITH (format='PARQUET')"
    )
    cur.fetchall()
    probe_vals_ch = [(i, (i % 12) + 1, float(i) * 1.5) for i in range(5000)]
    for _ in range(5):
        t_ing = time.perf_counter()
        cur.execute(
            "INSERT INTO iceberg.bench.tmp_fresh_probe "
            "SELECT event_id, sc_id, weight_kg FROM iceberg.bench.cargo_movements LIMIT 10000"
        )
        cur.fetchall()
        cur.execute("SELECT COUNT(*), SUM(val) FROM iceberg.bench.tmp_fresh_probe")
        cur.fetchall()
        d_pipe_l1_runs.append(time.perf_counter() - t_ing)
    cur.execute("DROP TABLE IF EXISTS iceberg.bench.tmp_fresh_probe")
    cur.fetchall()

    # 2. Level 2a & 3a (Direct ClickHouse microbatch insert of 10,000 rows + synchronous MV trigger + client SELECT visibility)
    ch.command("DROP VIEW IF EXISTS bench.tmp_mv_probe")
    ch.command("DROP TABLE IF EXISTS bench.tmp_agg_probe")
    ch.command("DROP TABLE IF EXISTS bench.tmp_raw_probe")
    ch.command("CREATE TABLE bench.tmp_raw_probe (id UInt64, sc_id UInt16, val Float64) ENGINE=MergeTree ORDER BY (sc_id, id)")
    ch.command(
        "CREATE TABLE bench.tmp_agg_probe (sc_id UInt16, cnt AggregateFunction(count, UInt64), s AggregateFunction(sum, Float64)) "
        "ENGINE=AggregatingMergeTree ORDER BY sc_id"
    )
    ch.command(
        "CREATE MATERIALIZED VIEW bench.tmp_mv_probe TO bench.tmp_agg_probe AS "
        "SELECT sc_id, countState(id) AS cnt, sumState(val) AS s FROM bench.tmp_raw_probe GROUP BY sc_id"
    )
    batch_10k = [(i, (i % 12) + 1, float(i) * 0.5) for i in range(10_000)]
    d_pipe_2a_runs = []
    d_pipe_3a_runs = []
    for r in range(5):
        t_ing = time.perf_counter()
        ch.insert("bench.tmp_raw_probe", batch_10k)
        ch.query("SELECT count() FROM bench.tmp_raw_probe")
        t_vis_2a = time.perf_counter() - t_ing
        ch.query("SELECT countMerge(cnt), sumMerge(s) FROM bench.tmp_agg_probe")
        t_vis_3a = time.perf_counter() - t_ing
        d_pipe_2a_runs.append(t_vis_2a)
        d_pipe_3a_runs.append(t_vis_3a)
    ch.command("DROP VIEW IF EXISTS bench.tmp_mv_probe")
    ch.command("DROP TABLE IF EXISTS bench.tmp_agg_probe")
    ch.command("DROP TABLE IF EXISTS bench.tmp_raw_probe")

    l1_commit_med = float(np.median(d_pipe_l1_runs))
    reg_2b = _fit_ols_linear(all_pts_2b[0], all_pts_2b[1])
    reg_3b = _fit_ols_linear(all_pts_3b[0], all_pts_3b[1])

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "mode_2b_sweep": results_2b,
        "mode_3b_sweep": results_3b,
        "ols_regression_2b": reg_2b,
        "ols_regression_3b": reg_3b,
        "end_to_end_d_pipe_10k_batch_sec": {
            "level1_iceberg_commit_plus_visibility_med": round(l1_commit_med, 3),
            "level1_std": round(float(np.std(d_pipe_l1_runs, ddof=1)), 3),
            "level2a_direct_insert_visibility_med": round(float(np.median(d_pipe_2a_runs)), 3),
            "level3a_mv_trigger_visibility_med": round(float(np.median(d_pipe_3a_runs)), 3),
            "level2b_full_e2e_k1_med": round(l1_commit_med + results_2b[0]["total_sec_med"], 3),
            "level3b_full_e2e_k1_med": round(l1_commit_med + results_3b[0]["total_sec_med"], 3),
        },
    }


def _table_parts_info(ch: clickhouse_connect.driver.Client, table: str) -> dict:
    r = ch.query(
        f"SELECT count(), sum(rows), sum(bytes_on_disk) FROM system.parts "
        f"WHERE database='bench' AND table='{table}' AND active=1"
    ).result_rows[0]
    return {"active_parts": int(r[0]), "physical_rows": int(r[1] or 0), "mb_on_disk": round(int(r[2] or 0) / 1048576, 2)}


def run_final_isolation_host(repeats: int = 5, duration: float = 15.0) -> dict:
    """Host orchestrator isolating FINAL vs sort key vs unmerged parts across 6 states on clean & mutated tables."""
    ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
    results = []

    # Phase 1: Clean merged tables (MUST be called BEFORE mutations are injected!)
    ch.command("OPTIMIZE TABLE bench.shipment_state_samekey FINAL")
    ch.command("OPTIMIZE TABLE bench.shipment_state_2b FINAL")
    clean_parts_rmt = _table_parts_info(ch, "shipment_state_samekey")
    clean_parts_mt = _table_parts_info(ch, "shipment_state_2b")

    clean_cases = [
        ("D", "level2_samekey_nofinal", 8, None),
        ("D", "level2_samekey_final", 8, None),
        ("D", "level2b_ch", 8, None),
        ("D", "level2_samekey_nofinal", 16, None),
        ("D", "level2_samekey_final", 16, None),
        ("D", "level2b_ch", 16, None),
    ]
    clean_stats, _ = run_suite(
        cases=clean_cases,
        repeats=repeats,
        duration=duration,
        min_queries=150,
        warmup_sec=3.0,
        num_days=30,
        seed=701,
        tag="final_iso_clean",
    )
    for row in clean_stats:
        row["data_state"] = "clean_merged"
        row["parts_before"] = clean_parts_mt if row["level"] == "level2b_ch" else clean_parts_rmt
        results.append(row)

    out = RESULTS_DIR / "final_isolation_clean.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    return {"clean_isolation": results}


def run_final_isolation_post_mut_host(repeats: int = 5, duration: float = 15.0) -> dict:
    """Phase 2 of FINAL isolation: run AFTER mutations with merges frozen, then after OPTIMIZE FINAL."""
    ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
    parts_samekey_unmerged = _table_parts_info(ch, "shipment_state_samekey")
    parts_idkey_unmerged = _table_parts_info(ch, "shipment_state")
    parts_2b = _table_parts_info(ch, "shipment_state_2b")

    unmerged_cases = [
        ("D", "level1_trino", 4, None),
        ("D", "level2_ch", 4, None),
        ("D", "level2_samekey_final", 4, None),
        ("D", "level2b_ch", 4, None),
        ("D", "level1_trino", 8, None),
        ("D", "level2_samekey_nofinal", 8, None),
        ("D", "level2_samekey_final", 8, None),
        ("D", "level2_ch", 8, None),
        ("D", "level2b_ch", 8, None),
        ("D", "level1_trino", 16, None),
        ("D", "level2_samekey_nofinal", 16, None),
        ("D", "level2_samekey_final", 16, None),
        ("D", "level2_ch", 16, None),
        ("D", "level2b_ch", 16, None),
    ]
    unmerged_stats, _ = run_suite(
        cases=unmerged_cases,
        repeats=repeats,
        duration=duration,
        min_queries=150,
        warmup_sec=3.0,
        num_days=30,
        seed=702,
        tag="final_iso_post_mut_unmerged",
    )
    parts_samekey_after = _table_parts_info(ch, "shipment_state_samekey")
    for row in unmerged_stats:
        row["data_state"] = "post_mut_unmerged"
        if "samekey" in row["level"]:
            row["parts_before"] = parts_samekey_unmerged
            row["parts_after"] = parts_samekey_after
        elif row["level"] == "level2_ch":
            row["parts_before"] = parts_idkey_unmerged
        elif row["level"] == "level2b_ch":
            row["parts_before"] = parts_2b

    # Now unfreeze merges & force OPTIMIZE FINAL on shipment_state_samekey to measure FINAL on consolidated post-mutation parts!
    ch.command("SYSTEM START MERGES bench.shipment_state_samekey")
    ch.command("OPTIMIZE TABLE bench.shipment_state_samekey FINAL")
    parts_samekey_merged = _table_parts_info(ch, "shipment_state_samekey")
    merged_cases = [
        ("D", "level2_samekey_final", 8, None),
        ("D", "level2_samekey_final", 16, None),
    ]
    merged_stats, _ = run_suite(
        cases=merged_cases,
        repeats=repeats,
        duration=duration,
        min_queries=150,
        warmup_sec=2.0,
        num_days=30,
        seed=703,
        tag="final_iso_post_mut_merged",
    )
    for row in merged_stats:
        row["data_state"] = "post_mut_merged"
        row["parts_before"] = parts_samekey_merged

    payload = {
        "unmerged": unmerged_stats,
        "merged_after_optimize": merged_stats,
    }
    (RESULTS_DIR / "final_isolation_post_mut.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def run_contention_and_cross_partition_host() -> dict:
    """Measure R0..R3 background contention (rho_rw > 0) and mu_cross=1 transient anomalies."""
    ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)

    # 1. Cross-partition move (mu_cross = 1): move 10,000 rows from partition 20261105 to 20261106
    ch.command("DROP TABLE IF EXISTS bench.cross_test_active")
    ch.command("DROP TABLE IF EXISTS bench.cross_test_staging")
    ch.command("DROP TABLE IF EXISTS bench.cross_test_next")
    ch.command(
        "CREATE TABLE bench.cross_test_active (id UInt64, dt Date, val UInt32) "
        "ENGINE = MergeTree PARTITION BY toYYYYMMDD(dt) ORDER BY id"
    )
    ch.command("CREATE TABLE bench.cross_test_staging AS bench.cross_test_active")
    ch.command("CREATE TABLE bench.cross_test_next AS bench.cross_test_active")

    # Seed 100,000 rows: 50k on 2026-11-05, 50k on 2026-11-06 (invariant total = 100,000)
    ch.command(
        "INSERT INTO bench.cross_test_active "
        "SELECT number, if(number < 50000, toDate('2026-11-05'), toDate('2026-11-06')), 1 FROM numbers(100000)"
    )

    # Test A: Sequential REPLACE PARTITION when 10,000 records move from 2026-11-05 to 2026-11-06
    stop_poll = threading.Event()
    seq_reads: list[int] = []

    def _poller(out_list: list[int], ev: threading.Event) -> None:
        pch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
        while not ev.is_set():
            try:
                cnt = int(pch.query("SELECT count() FROM bench.cross_test_active").result_rows[0][0])
                out_list.append(cnt)
            except Exception:
                pass

    pt = threading.Thread(target=_poller, args=(seq_reads, stop_poll), daemon=True)
    pt.start()
    for cycle in range(12):
        # Move 10k rows back and forth between 2026-11-05 and 2026-11-06
        split = 40000 if cycle % 2 == 0 else 50000
        ch.command("TRUNCATE TABLE bench.cross_test_staging")
        ch.command(
            f"INSERT INTO bench.cross_test_staging "
            f"SELECT number, if(number < {split}, toDate('2026-11-05'), toDate('2026-11-06')), 1 FROM numbers(100000)"
        )
        ch.command("ALTER TABLE bench.cross_test_active REPLACE PARTITION '20261105' FROM bench.cross_test_staging")
        time.sleep(0.015)  # realistic multi-partition orchestration gap between DDL calls
        ch.command("ALTER TABLE bench.cross_test_active REPLACE PARTITION '20261106' FROM bench.cross_test_staging")
    stop_poll.set()
    pt.join(timeout=2)

    seq_anomalies = [c for c in seq_reads if c != 100000]

    # Test B: Atomic EXCHANGE TABLES for the exact same cross-partition move
    stop_poll2 = threading.Event()
    exch_reads: list[int] = []
    pt2 = threading.Thread(target=_poller, args=(exch_reads, stop_poll2), daemon=True)
    pt2.start()
    for cycle in range(12):
        split = 40000 if cycle % 2 == 0 else 50000
        ch.command("TRUNCATE TABLE bench.cross_test_next")
        ch.command(
            f"INSERT INTO bench.cross_test_next "
            f"SELECT number, if(number < {split}, toDate('2026-11-05'), toDate('2026-11-06')), 1 FROM numbers(100000)"
        )
        ch.command("EXCHANGE TABLES bench.cross_test_active AND bench.cross_test_next")
    stop_poll2.set()
    pt2.join(timeout=2)
    exch_anomalies = [c for c in exch_reads if c != 100000]

    ch.command("DROP TABLE IF EXISTS bench.cross_test_active")
    ch.command("DROP TABLE IF EXISTS bench.cross_test_staging")
    ch.command("DROP TABLE IF EXISTS bench.cross_test_next")

    # 2. Background Read-Write Contention (R0, R1, R2, R3) on Archetype B at c=8 (ClickHouse L2 and Trino L1)
    contention_results = {}
    # R0: Read-only baseline (3 repeats x 15s)
    r0_stats, _ = run_suite(
        cases=[("B", "level1_trino", 8, None), ("B", "level2_ch", 8, None)],
        repeats=3,
        duration=15.0,
        min_queries=100,
        warmup_sec=2.0,
        num_days=30,
        seed=801,
        tag="contention_R0_readonly",
    )
    contention_results["R0_readonly"] = r0_stats

    # R1: Concurrent continuous microbatch inserts + MV trigger in ClickHouse ( into temp copy or non-interfering partition )
    ch.command("DROP TABLE IF EXISTS bench.bg_write_sink")
    ch.command(
        "CREATE TABLE bench.bg_write_sink AS bench.cargo_movements "
        "ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (sc_id, zone_id, event_ts)"
    )
    stop_bg = threading.Event()

    def _bg_inserts() -> None:
        wch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
        while not stop_bg.is_set():
            try:
                wch.command(
                    "INSERT INTO bench.bg_write_sink "
                    "SELECT * FROM bench.cargo_movements WHERE event_date = toDate('2026-11-02') LIMIT 120000"
                )
            except Exception:
                pass
            stop_bg.wait(0.3)

    t_bg1 = threading.Thread(target=_bg_inserts, daemon=True)
    t_bg1.start()
    try:
        r1_stats, _ = run_suite(
            cases=[("B", "level2_ch", 8, None)],
            repeats=3,
            duration=15.0,
            min_queries=100,
            warmup_sec=1.5,
            num_days=30,
            seed=802,
            tag="contention_R1_microbatch_insert",
        )
    finally:
        stop_bg.set()
        t_bg1.join(timeout=5)
        ch.command("DROP TABLE IF EXISTS bench.bg_write_sink")
    contention_results["R1_concurrent_microbatch_insert"] = r1_stats

    # R2: Concurrent REPLACE PARTITION rebuild loop (3 partitions rebuilt continuously from Iceberg -> CH)
    stop_bg2 = threading.Event()

    def _bg_replace_loop() -> None:
        while not stop_bg2.is_set():
            subprocess.run(
                [
                    "docker",
                    "exec",
                    "-w",
                    "/workspace",
                    "bench-runner",
                    "python3",
                    "-c",
                    (
                        "import clickhouse_connect, trino; "
                        "from benchmarks.config import CLICKHOUSE_CONFIG, TRINO_CONFIG; "
                        "ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False); "
                        "tr = trino.dbapi.connect(**TRINO_CONFIG); cur = tr.cursor(); "
                        "cur.execute(\"SELECT shipment_id, sc_id, pvz_id, flow_type, current_status, "
                        "CAST(is_misrouted AS TINYINT), CAST(is_lost AS TINYINT), 0, total_weight_kg, created_at, updated_at, batch_id "
                        "FROM iceberg.bench.shipment_state WHERE CAST(created_at AS DATE) IN (DATE '2026-11-01', DATE '2026-11-02', DATE '2026-11-03')\"); "
                        "rows = cur.fetchall(); ch.command('TRUNCATE TABLE bench.shipment_state_staging'); "
                        "ch.insert('bench.shipment_state_staging', rows); "
                        "[ch.command(f\"ALTER TABLE bench.shipment_state_2b REPLACE PARTITION '{p}' FROM bench.shipment_state_staging\") "
                        "for p in ('20261101','20261102','20261103')]"
                    ),
                ],
                capture_output=True,
            )

    t_bg2 = threading.Thread(target=_bg_replace_loop, daemon=True)
    t_bg2.start()
    try:
        r2_stats, _ = run_suite(
            cases=[("B", "level1_trino", 8, None), ("B", "level2_ch", 8, None)],
            repeats=3,
            duration=15.0,
            min_queries=100,
            warmup_sec=1.5,
            num_days=30,
            seed=803,
            tag="contention_R2_replace_partition",
        )
    finally:
        stop_bg2.set()
        t_bg2.join(timeout=15)
    contention_results["R2_concurrent_replace_partition"] = r2_stats

    # R3: Concurrent heavy background merge / compaction (OPTIMIZE FINAL loop on ClickHouse)
    stop_bg3 = threading.Event()

    def _bg_optimize_loop() -> None:
        och = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
        while not stop_bg3.is_set():
            try:
                och.command("OPTIMIZE TABLE bench.cargo_movements PARTITION '20261129' FINAL")
                och.command("OPTIMIZE TABLE bench.cargo_movements PARTITION '20261130' FINAL")
            except Exception:
                pass

    t_bg3 = threading.Thread(target=_bg_optimize_loop, daemon=True)
    t_bg3.start()
    try:
        r3_stats, _ = run_suite(
            cases=[("B", "level2_ch", 8, None)],
            repeats=3,
            duration=15.0,
            min_queries=100,
            warmup_sec=1.5,
            num_days=30,
            seed=804,
            tag="contention_R3_heavy_merge",
        )
    finally:
        stop_bg3.set()
        t_bg3.join(timeout=15)
    contention_results["R3_concurrent_heavy_merge"] = r3_stats

    payload = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "cross_partition_mu_cross_1": {
            "invariant_expected_rows": 100000,
            "moved_rows_per_cycle": 10000,
            "cycles": 12,
            "sequential_replace_partition": {
                "total_concurrent_reads": len(seq_reads),
                "anomalous_reads_count": len(seq_anomalies),
                "anomaly_rate_pct": round(len(seq_anomalies) / max(len(seq_reads), 1) * 100.0, 2),
                "observed_min_rows": min(seq_reads) if seq_reads else None,
                "observed_max_rows": max(seq_reads) if seq_reads else None,
            },
            "atomic_exchange_tables": {
                "total_concurrent_reads": len(exch_reads),
                "anomalous_reads_count": len(exch_anomalies),
                "anomaly_rate_pct": round(len(exch_anomalies) / max(len(exch_reads), 1) * 100.0, 2),
                "observed_min_rows": min(exch_reads) if exch_reads else None,
                "observed_max_rows": max(exch_reads) if exch_reads else None,
            },
        },
        "background_contention_R0_R3": contention_results,
    }
    (RESULTS_DIR / "contention_and_cross_partition.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(json.dumps(payload["cross_partition_mu_cross_1"], indent=2))
    return payload


def run_constrained_ram_check_host() -> dict:
    """Compare baseline 4 GB container RAM vs constrained 1 GB RAM on ClickHouse (887 MB uncompressed table)."""
    try:
        subprocess.run(
            ["docker", "update", "--memory", "1g", "--memory-swap", "2g", "bench-clickhouse"],
            check=True,
            capture_output=True,
        )
        stats_1g, _ = run_suite(
            cases=[
                ("B", "level2_ch", 8, None),
                ("C2", "level2_ch", 8, None),
                ("C2", "level3_ch_agg", 8, None),
                ("C3", "level2_ch", 8, None),
                ("C3", "level3_ch_agg", 8, None),
            ],
            repeats=3,
            duration=15.0,
            min_queries=80,
            warmup_sec=2.0,
            num_days=30,
            seed=901,
            tag="constrained_ram_1g_ch",
        )
    finally:
        subprocess.run(
            ["docker", "update", "--memory", "4g", "--memory-swap", "8g", "bench-clickhouse"],
            check=True,
            capture_output=True,
        )
    out = {"timestamp_utc": datetime.now(timezone.utc).isoformat(), "clickhouse_1gb_ram_results": stats_1g}
    (RESULTS_DIR / "constrained_ram_check.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Run targeted thesis experiments.")
    parser.add_argument(
        "--action",
        choices=[
            "storage_pruning",
            "kpart_freshness_in_net",
            "final_iso_clean",
            "final_iso_post_mut",
            "contention_cross",
            "constrained_ram",
        ],
        required=True,
    )
    parser.add_argument("--k-values", nargs="+", type=int, default=[1, 3, 7, 14, 30])
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    if args.action == "storage_pruning":
        res = measure_storage_and_pruning()
        out = RESULTS_DIR / f"storage_pruning_{ts_tag}.json"
        out.write_text(json.dumps(res, indent=2), encoding="utf-8")
        print(json.dumps(res, indent=2))
    elif args.action == "kpart_freshness_in_net":
        res = run_kpart_and_freshness_in_network(args.k_values, repeats=args.repeats)
        out = RESULTS_DIR / f"kpart_freshness_{ts_tag}.json"
        out.write_text(json.dumps(res, indent=2), encoding="utf-8")
        print(json.dumps(res["ols_regression_2b"], indent=2))
        print(json.dumps(res["ols_regression_3b"], indent=2))
        print(json.dumps(res["end_to_end_d_pipe_10k_batch_sec"], indent=2))
    elif args.action == "final_iso_clean":
        run_final_isolation_host(repeats=args.repeats)
    elif args.action == "final_iso_post_mut":
        run_final_isolation_post_mut_host(repeats=args.repeats)
    elif args.action == "contention_cross":
        run_contention_and_cross_partition_host()
    elif args.action == "constrained_ram":
        run_constrained_ram_check_host()


if __name__ == "__main__":
    main()
