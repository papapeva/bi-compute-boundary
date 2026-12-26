"""Rigorous calibration, out-of-sample latency prediction audit (vs naive linear & constant baselines),
delta-shifted break-even Q_delta*(k_part) analysis, and 36-profile hold-out validation of L*(W)."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

import numpy as np

from benchmarks.config import RESULTS_DIR

# Reference cloud unit tariffs (USD, 30-day horizon T = 30 days)
C_CPU_PER_CORE_HR = 0.04
C_RAM_PER_GB_HR = 0.005
NODE_CPUS = 4.0
NODE_RAM_GB = 4.0
C_COMP_PER_HR = C_CPU_PER_CORE_HR * NODE_CPUS + C_RAM_PER_GB_HR * NODE_RAM_GB  # $0.18 / container-hour
C_S3_PER_GB_MONTH = 0.023
C_SSD_PER_GB_MONTH = 0.12
DELTA_DEFAULT = 0.10

LEVEL_RANK = {"1": 1, "2a": 2, "2b": 2, "3a": 3, "3b": 3}
ALL_CONFIGS = ["1", "2a", "2b", "3a", "3b"]


@dataclass(frozen=True)
class ValidationProfile:
    pid: str
    category: str
    archetype: str  # A | B | C | C2 | C3 | D
    n_conc: int
    q_total_month: int
    sla_p95_ms: float | None
    sla_p99_ms: float | None
    sla_fresh_sec: float
    sync_interval_sec: float
    q_type: str  # flat-add | flat-state | flat-exact | join
    theta_cov: float
    has_fallback: bool
    stream_rows_month_m: float  # millions of incoming rows/month for U_ingest
    lambda_retry: float
    lambda_mut: float
    k_part: int
    mu_cross: int
    eps_max: float
    s_max_gb: float = 2.0


def _load_latest_json(pattern: str) -> dict:
    files = sorted(RESULTS_DIR.glob(pattern))
    if not files:
        raise FileNotFoundError(f"No files matching {pattern} in {RESULTS_DIR}")
    return json.loads(files[-1].read_text(encoding="utf-8"))


def load_rev2_records() -> dict[tuple[str, str, int], dict]:
    """Load all rev2 repeated benchmark statistical summaries keyed by (archetype, level, concurrency)."""
    records: dict[tuple[str, str, int], dict] = {}
    for d in sorted(RESULTS_DIR.glob("*_rev2_*")):
        sf = d / "summary_stats.json"
        if not sf.exists():
            continue
        for row in json.loads(sf.read_text(encoding="utf-8")):
            if row.get("open_loop_rate") is not None:
                continue
            key = (row["archetype"], row["level"], int(row["concurrency"]))
            records[key] = row

    # Load post-mutation unmerged D records from final_isolation_post_mut.json
    post_mut_file = RESULTS_DIR / "final_isolation_post_mut.json"
    if post_mut_file.exists():
        pm = json.loads(post_mut_file.read_text(encoding="utf-8"))
        for row in pm.get("unmerged", []):
            key = (row["archetype"], row["level"], int(row["concurrency"]))
            records[key] = row
    return records


def unit_query_hours(rec: dict, use_full_arch: bool = False) -> float:
    """Operational definition: u_query(L) = CPU_util / (3600 * X_tput)."""
    qps = max(float(rec["qps"]), 1e-6)
    cpu_key = "full_arch_cpu_pct" if use_full_arch else "sql_engine_cpu_pct"
    cpu_pct = float(rec.get(cpu_key, rec.get("sql_engine_cpu_pct", 100.0)))
    util = max(cpu_pct / (NODE_CPUS * 100.0), 0.02)
    return util / (qps * 3600.0)


def predict_quantile_ms(t_n0_ms: float, u0: float, n_target: int, n0: int = 4) -> float:
    """Semi-empirical two-regime quantile extrapolation from reference concurrency N0=4."""
    u_sat = 0.70
    beta = 0.25
    rho_hat = u0 * (n_target / float(n0))

    if n_target == n0:
        return t_n0_ms

    def _load_curve(rho: float) -> float:
        if rho <= u_sat:
            return 1.0 + beta * (rho / u_sat)
        return (1.0 + beta) * (rho / u_sat)

    return t_n0_ms * (_load_curve(rho_hat) / _load_curve(u0))


def calibrate_from_n0(records: dict, storage_clean: dict, storage_post: dict, kpart_fresh: dict) -> dict:
    s3_clean_gb = sum(v["bytes"] for v in storage_clean["s3_iceberg"].values()) / (1024**3)
    s3_post_gb = sum(v["bytes"] for v in storage_post["s3_iceberg"].values()) / (1024**3)
    ch_l2_mov_gb = storage_clean["clickhouse"]["cargo_movements"]["bytes_on_disk"] / (1024**3)
    ch_l2_state_gb = storage_clean["clickhouse"]["shipment_state_2b"]["bytes_on_disk"] / (1024**3)
    ch_l3_agg_gb = storage_clean["clickhouse"]["agg_daily_sc_zone_3b"]["bytes_on_disk"] / (1024**3)

    reg_2b = kpart_fresh["ols_regression_2b"]
    reg_3b = kpart_fresh["ols_regression_3b"]
    e2e_fresh = kpart_fresh["end_to_end_d_pipe_10k_batch_sec"]

    cal_n0 = {}
    for arch in ("A", "B", "C", "C2", "C2_exact", "C3", "D"):
        for lvl in ("level1_trino", "level2_ch", "level2_samekey_final", "level2b_ch", "level3_ch_agg"):
            if (arch, lvl, 4) in records:
                r = records[(arch, lvl, 4)]
                u0 = min(1.25, max(0.02, float(r.get("sql_engine_cpu_pct", 50.0)) / (NODE_CPUS * 100.0)))
                cal_n0[f"{arch}:{lvl}"] = {
                    "qps_c4": r["qps"],
                    "p95_c4_ms": r["client_p95_ms"],
                    "p99_c4_ms": r["client_p99_ms"],
                    "mem_peak_c4_mb": float(r.get("engine_mem_peak_mb", 10.0)),
                    "err_c4": int(r.get("total_queries_err", 0)),
                    "u0_cpu_util": round(u0, 4),
                    "u_query_sql_hr": unit_query_hours(r, use_full_arch=False),
                    "u_query_full_hr": unit_query_hours(r, use_full_arch=True),
                }

    return {
        "s3_clean_gb": round(s3_clean_gb, 4),
        "s3_post_compacted_gb": round(s3_post_gb, 4),
        "ch_l2_mov_gb": round(ch_l2_mov_gb, 4),
        "ch_l2_state_gb": round(ch_l2_state_gb, 4),
        "ch_l2_total_gb": round(ch_l2_mov_gb + ch_l2_state_gb, 4),
        "ch_l3_agg_gb": round(ch_l3_agg_gb, 4),
        "reg_2b": reg_2b,
        "reg_3b": reg_3b,
        "d_pipe_e2e_sec": e2e_fresh,
        "cal_n0": cal_n0,
    }


def evaluate_prediction_accuracy(records: dict, cal: dict) -> dict:
    """Compare two-regime model against naive linear T(N0)*(N/N0) and constant T(N0) across all N != 4."""
    rows = []
    ape_p95, ape_p99 = [], []
    lin_p95, lin_p99 = [], []
    cst_p95, cst_p99 = [], []

    for (arch, lvl, n_conc), rec in sorted(records.items()):
        if n_conc == 4 or arch.startswith("F_"):
            continue
        if int(rec.get("total_queries_err", 0)) > 0:
            continue
        c_info = cal["cal_n0"].get(f"{arch}:{lvl}")
        if not c_info or c_info.get("err_c4", 0) > 0:
            continue
        pred_p95 = predict_quantile_ms(c_info["p95_c4_ms"], c_info["u0_cpu_util"], n_conc, n0=4)
        pred_p99 = predict_quantile_ms(c_info["p99_c4_ms"], c_info["u0_cpu_util"], n_conc, n0=4)
        naive_lin_95 = float(c_info["p95_c4_ms"]) * (n_conc / 4.0)
        naive_lin_99 = float(c_info["p99_c4_ms"]) * (n_conc / 4.0)
        const_95 = float(c_info["p95_c4_ms"])
        const_99 = float(c_info["p99_c4_ms"])

        act_p95 = float(rec["client_p95_ms"])
        act_p99 = float(rec["client_p99_ms"])

        e95 = abs(pred_p95 - act_p95) / max(act_p95, 1e-6) * 100.0
        e99 = abs(pred_p99 - act_p99) / max(act_p99, 1e-6) * 100.0
        l95 = abs(naive_lin_95 - act_p95) / max(act_p95, 1e-6) * 100.0
        l99 = abs(naive_lin_99 - act_p99) / max(act_p99, 1e-6) * 100.0
        c95 = abs(const_95 - act_p95) / max(act_p95, 1e-6) * 100.0
        c99 = abs(const_99 - act_p99) / max(act_p99, 1e-6) * 100.0

        ape_p95.append(e95)
        ape_p99.append(e99)
        lin_p95.append(l95)
        lin_p99.append(l99)
        cst_p95.append(c95)
        cst_p99.append(c99)

        rows.append(
            {
                "archetype": arch,
                "level": lvl,
                "n_conc": n_conc,
                "u0_c4": c_info["u0_cpu_util"],
                "pred_p95_ms": round(pred_p95, 2),
                "linear_p95_ms": round(naive_lin_95, 2),
                "actual_p95_ms": round(act_p95, 2),
                "ape_p95_pct": round(e95, 1),
                "linear_ape_p95_pct": round(l95, 1),
                "pred_p99_ms": round(pred_p99, 2),
                "linear_p99_ms": round(naive_lin_99, 2),
                "actual_p99_ms": round(act_p99, 2),
                "ape_p99_pct": round(e99, 1),
                "linear_ape_p99_pct": round(l99, 1),
            }
        )
    return {
        "total_out_of_sample_points": len(rows),
        "two_regime_model": {
            "median_ape_p95_pct": round(float(np.median(ape_p95)), 2) if ape_p95 else None,
            "mape_p95_pct": round(float(np.mean(ape_p95)), 2) if ape_p95 else None,
            "median_ape_p99_pct": round(float(np.median(ape_p99)), 2) if ape_p99 else None,
            "mape_p99_pct": round(float(np.mean(ape_p99)), 2) if ape_p99 else None,
        },
        "naive_linear_baseline": {
            "median_ape_p95_pct": round(float(np.median(lin_p95)), 2) if lin_p95 else None,
            "mape_p95_pct": round(float(np.mean(lin_p95)), 2) if lin_p95 else None,
            "median_ape_p99_pct": round(float(np.median(lin_p99)), 2) if lin_p99 else None,
            "mape_p99_pct": round(float(np.mean(lin_p99)), 2) if lin_p99 else None,
        },
        "constant_n0_baseline": {
            "median_ape_p95_pct": round(float(np.median(cst_p95)), 2) if cst_p95 else None,
            "mape_p95_pct": round(float(np.mean(cst_p95)), 2) if cst_p95 else None,
            "median_ape_p99_pct": round(float(np.median(cst_p99)), 2) if cst_p99 else None,
            "mape_p99_pct": round(float(np.mean(cst_p99)), 2) if cst_p99 else None,
        },
        "points": rows,
    }


def _bench_arch_and_level(cfg: str, prof: ValidationProfile) -> tuple[str, str | None]:
    """Map configuration and profile (including exact distinct requirement eps_max==0 on C2) to benchmark record key."""
    eff_arch = prof.archetype
    if prof.archetype == "C2" and prof.eps_max == 0.0 and cfg in ("1", "2a", "2b"):
        eff_arch = "C2_exact"

    if cfg == "1":
        return eff_arch, "level1_trino"
    if cfg == "2a":
        if prof.archetype == "D":
            return eff_arch, "level2_samekey_final"
        return eff_arch, "level2_ch"
    if cfg == "2b":
        return eff_arch, ("level2b_ch" if prof.archetype == "D" else "level2_ch")
    if cfg in ("3a", "3b"):
        if prof.archetype in ("C", "C2", "C3"):
            return prof.archetype, "level3_ch_agg"
        return prof.archetype, None
    return prof.archetype, None


def evaluate_config_for_profile(
    cfg: str,
    prof: ValidationProfile,
    cal: dict,
    records: dict,
    empirical: bool,
) -> dict:
    """Evaluate Stage 1 feasibility (with explicit rejection code) and Stage 2 30-day marginal cost."""
    eff_arch, bench_lvl = _bench_arch_and_level(cfg, prof)
    if bench_lvl is None:
        return {
            "config": cfg,
            "feasible": False,
            "code": "x_str",
            "reason": "structural_no_l3_agg_for_mart",
            "c_total_usd": None,
        }

    # Stage 1 items 3 & 4: Structural, storage budget & correctness filters
    if cfg == "2a" and prof.archetype != "D":
        # Plain MergeTree direct at-least-once stream without FINAL cannot guarantee eps_max == 0 under retries/mutations
        if prof.eps_max == 0.0 and (prof.lambda_retry > 0.0 or prof.lambda_mut > 0.0):
            return {"config": cfg, "feasible": False, "code": "x_err", "reason": "2a_mergetree_no_dedup_under_retries", "c_total_usd": None}
    if cfg in ("3a", "3b"):
        if cal["ch_l3_agg_gb"] > prof.s_max_gb:
            return {"config": cfg, "feasible": False, "code": "x_stor", "reason": "s_agg_exceeds_s_max", "c_total_usd": None}
    if cfg == "3a":
        if prof.q_type in ("join", "flat-exact"):
            return {"config": cfg, "feasible": False, "code": "x_str", "reason": "3a_no_join_or_exact", "c_total_usd": None}
        if prof.eps_max == 0.0 and (prof.lambda_retry > 0.0 or prof.lambda_mut > 0.0):
            return {"config": cfg, "feasible": False, "code": "x_err", "reason": "3a_corrupted_by_anomalies", "c_total_usd": None}
        if prof.eps_max == 0.0 and prof.q_type == "flat-state":
            return {"config": cfg, "feasible": False, "code": "x_err", "reason": "approx_state_exceeds_zero_eps", "c_total_usd": None}
    if cfg == "3b":
        if prof.q_type == "flat-exact":
            return {"config": cfg, "feasible": False, "code": "x_err", "reason": "3b_no_exact_distinct_state", "c_total_usd": None}
        if prof.eps_max == 0.0 and prof.q_type == "flat-state":
            return {"config": cfg, "feasible": False, "code": "x_err", "reason": "approx_state_exceeds_zero_eps", "c_total_usd": None}
    if cfg in ("3a", "3b") and prof.theta_cov < 1.0 and not prof.has_fallback:
        return {"config": cfg, "feasible": False, "code": "x_cov", "reason": "partial_coverage_without_fallback", "c_total_usd": None}

    # Latency & runtime error evaluation
    fb_lvl = "level2b_ch" if prof.archetype == "D" else "level2_ch"
    if empirical:
        rec = records.get((eff_arch, bench_lvl, prof.n_conc))
        if rec is None:
            return {"config": cfg, "feasible": False, "code": "x_miss", "reason": "missing_empirical_point", "c_total_usd": None}
        if int(rec.get("total_queries_err", 0)) > 0:
            return {"config": cfg, "feasible": False, "code": "x_oom", "reason": "engine_runtime_error_or_oom", "c_total_usd": None}
        p95_cov = float(rec["client_p95_ms"])
        p99_cov = float(rec["client_p99_ms"])
        u_cov = unit_query_hours(rec, use_full_arch=(cfg == "1"))
        if cfg in ("3a", "3b") and prof.theta_cov < 1.0:
            fb_rec = records[(prof.archetype, fb_lvl, prof.n_conc)]
            p95_fb = float(fb_rec["client_p95_ms"])
            p99_fb = float(fb_rec["client_p99_ms"])
            u_fb = unit_query_hours(fb_rec, use_full_arch=False)
        else:
            p95_fb, p99_fb, u_fb = p95_cov, p99_cov, u_cov
    else:
        c_info = cal["cal_n0"].get(f"{eff_arch}:{bench_lvl}")
        if c_info is None:
            return {"config": cfg, "feasible": False, "code": "x_miss", "reason": "missing_cal_point", "c_total_usd": None}
        if int(c_info.get("err_c4", 0)) > 0:
            return {"config": cfg, "feasible": False, "code": "x_oom", "reason": "cal_runtime_error_or_oom", "c_total_usd": None}
        # Concurrent query memory capacity check against 4 GB container available query RAM (~0.75 * 4096 MB = 3072 MB after base server RSS)
        if float(c_info.get("mem_peak_c4_mb", 10.0)) * float(prof.n_conc) > 3072.0:
            return {"config": cfg, "feasible": False, "code": "x_oom", "reason": "projected_query_mem_exceeds_ram", "c_total_usd": None}
        p95_cov = predict_quantile_ms(c_info["p95_c4_ms"], c_info["u0_cpu_util"], prof.n_conc, n0=4)
        p99_cov = predict_quantile_ms(c_info["p99_c4_ms"], c_info["u0_cpu_util"], prof.n_conc, n0=4)
        u_cov = c_info["u_query_full_hr"] if cfg == "1" else c_info["u_query_sql_hr"]
        if cfg in ("3a", "3b") and prof.theta_cov < 1.0:
            fb_info = cal["cal_n0"][f"{prof.archetype}:{fb_lvl}"]
            p95_fb = predict_quantile_ms(fb_info["p95_c4_ms"], fb_info["u0_cpu_util"], prof.n_conc, n0=4)
            p99_fb = predict_quantile_ms(fb_info["p99_c4_ms"], fb_info["u0_cpu_util"], prof.n_conc, n0=4)
            u_fb = fb_info["u_query_sql_hr"]
        else:
            p95_fb, p99_fb, u_fb = p95_cov, p99_cov, u_cov

    if cfg in ("3a", "3b") and prof.theta_cov < 1.0:
        un_cov = 1.0 - prof.theta_cov
        p95_eff = max(p95_cov, p95_fb) if un_cov >= 0.05 else (prof.theta_cov * p95_cov + un_cov * p95_fb)
        p99_eff = max(p99_cov, p99_fb) if un_cov >= 0.01 else (prof.theta_cov * p99_cov + un_cov * p99_fb)
        u_read_unit = prof.theta_cov * u_cov + un_cov * u_fb
    else:
        p95_eff = p95_cov
        p99_eff = p99_cov
        u_read_unit = u_cov

    # Conservative upper bound D_pipe^upp(L) = med + 2*std / max_residual (controlling tail freshness risk)
    eff_k = 30 if (prof.mu_cross == 1 and cfg in ("2b", "3b")) else prof.k_part
    e2e = cal["d_pipe_e2e_sec"]
    l1_upp = float(e2e["level1_iceberg_commit_plus_visibility_med"]) + 2.0 * float(e2e.get("level1_std", 0.23))
    if cfg == "1":
        d_pipe_upp = l1_upp
        fresh_sec = min(prof.sync_interval_sec, 15.0) + d_pipe_upp
    elif cfg == "2a":
        d_pipe_upp = float(e2e["level2a_direct_insert_visibility_med"]) * 2.0
        fresh_sec = min(prof.sync_interval_sec, 5.0) + d_pipe_upp
    elif cfg == "3a":
        d_pipe_upp = float(e2e["level3a_mv_trigger_visibility_med"]) * 2.0
        fresh_sec = min(prof.sync_interval_sec, 5.0) + d_pipe_upp
    elif cfg == "2b":
        r2b = cal["reg_2b"]
        reb_upp = max(0.2, r2b["intercept_a_sec"] + r2b["slope_b_sec_per_part"] * eff_k) + float(
            r2b.get("max_abs_residual_sec", 0.34)
        )
        d_pipe_upp = l1_upp + reb_upp
        fresh_sec = prof.sync_interval_sec + d_pipe_upp
    else:  # 3b
        r3b = cal["reg_3b"]
        reb_upp = max(0.5, r3b["intercept_a_sec"] + r3b["slope_b_sec_per_part"] * eff_k) + float(
            r3b.get("max_abs_residual_sec", 0.87)
        )
        d_pipe_upp = l1_upp + reb_upp
        fresh_sec = prof.sync_interval_sec + d_pipe_upp

    # Stage 1 checks: SLA latency & SLA freshness
    if prof.sla_p95_ms is not None and p95_eff > prof.sla_p95_ms:
        return {
            "config": cfg,
            "feasible": False,
            "code": "x_lat",
            "reason": f"sla_p95_breach({p95_eff:.1f}>{prof.sla_p95_ms:.0f}ms)",
            "p95_ms": round(p95_eff, 2),
            "p99_ms": round(p99_eff, 2),
            "fresh_sec": round(fresh_sec, 2),
            "c_total_usd": None,
        }
    if prof.sla_p99_ms is not None and p99_eff > prof.sla_p99_ms:
        return {
            "config": cfg,
            "feasible": False,
            "code": "x_lat",
            "reason": f"sla_p99_breach({p99_eff:.1f}>{prof.sla_p99_ms:.0f}ms)",
            "p95_ms": round(p95_eff, 2),
            "p99_ms": round(p99_eff, 2),
            "fresh_sec": round(fresh_sec, 2),
            "c_total_usd": None,
        }
    if fresh_sec > prof.sla_fresh_sec:
        return {
            "config": cfg,
            "feasible": False,
            "code": "x_fresh",
            "reason": f"sla_fresh_breach({fresh_sec:.1f}>{prof.sla_fresh_sec:.0f}s)",
            "p95_ms": round(p95_eff, 2),
            "p99_ms": round(p99_eff, 2),
            "fresh_sec": round(fresh_sec, 2),
            "c_total_usd": None,
        }

    # Stage 2 Cost model C_total(L, W; T) = C_read + C_maint + C_storage
    u_read_hr = prof.q_total_month * u_read_unit
    n_sync = (30.0 * 86400.0) / max(prof.sync_interval_sec, 60.0)

    u_comp_l1 = 0.30 if (prof.lambda_mut > 0 or prof.lambda_retry > 0) else 0.08
    s3_gb = cal["s3_post_compacted_gb"] if prof.lambda_mut > 0 else cal["s3_clean_gb"]
    l2_gb = cal["ch_l2_state_gb"] if prof.archetype == "D" else cal["ch_l2_mov_gb"]
    l3_gb = cal["ch_l3_agg_gb"]

    if cfg == "1":
        u_ingest_merge = 0.015 * prof.stream_rows_month_m
        u_rebuild = 0.0
        u_maint_hr = u_ingest_merge + u_comp_l1
        storage_usd = C_S3_PER_GB_MONTH * s3_gb
    elif cfg == "2a":
        merge_mult = 1.8 if (prof.lambda_mut > 0 or prof.lambda_retry > 0) else 1.0
        u_ingest_merge = (0.015 + 0.008 * merge_mult) * prof.stream_rows_month_m
        u_rebuild = 0.0
        u_maint_hr = u_ingest_merge + u_comp_l1
        storage_usd = C_S3_PER_GB_MONTH * s3_gb + C_SSD_PER_GB_MONTH * l2_gb
    elif cfg == "2b":
        u_ingest_merge = 0.015 * prof.stream_rows_month_m
        r2b = cal["reg_2b"]
        sec_per_sync = max(0.2, r2b["intercept_a_sec"] + r2b["slope_b_sec_per_part"] * eff_k)
        u_rebuild = n_sync * (sec_per_sync * 0.55 / 3600.0)
        u_maint_hr = u_ingest_merge + u_rebuild + u_comp_l1
        storage_usd = C_S3_PER_GB_MONTH * s3_gb + C_SSD_PER_GB_MONTH * l2_gb
    elif cfg == "3a":
        u_ingest_merge = (0.015 + 0.022) * prof.stream_rows_month_m
        u_rebuild = 0.0
        u_maint_hr = u_ingest_merge + u_comp_l1
        storage_usd = C_S3_PER_GB_MONTH * s3_gb + C_SSD_PER_GB_MONTH * (l2_gb + l3_gb)
    else:  # 3b
        u_ingest_merge = 0.015 * prof.stream_rows_month_m
        r3b = cal["reg_3b"]
        sec_per_sync = max(0.5, r3b["intercept_a_sec"] + r3b["slope_b_sec_per_part"] * eff_k)
        u_rebuild = n_sync * (sec_per_sync * 0.65 / 3600.0)
        u_maint_hr = u_ingest_merge + u_rebuild + u_comp_l1
        ssd_gb = (l2_gb + l3_gb) if (prof.theta_cov < 1.0 and prof.has_fallback) else l3_gb
        storage_usd = C_S3_PER_GB_MONTH * s3_gb + C_SSD_PER_GB_MONTH * ssd_gb

    c_read = C_COMP_PER_HR * u_read_hr
    c_maint = C_COMP_PER_HR * u_maint_hr
    c_total = c_read + c_maint + storage_usd

    return {
        "config": cfg,
        "feasible": True,
        "code": "ok",
        "reason": "ok",
        "p95_ms": round(p95_eff, 2),
        "p99_ms": round(p99_eff, 2),
        "fresh_sec": round(fresh_sec, 2),
        "u_read_hr": round(u_read_hr, 4),
        "u_ingest_merge_hr": round(u_ingest_merge, 4),
        "u_rebuild_hr": round(u_rebuild, 4),
        "u_comp_l1_hr": round(u_comp_l1, 4),
        "u_maint_hr": round(u_maint_hr, 4),
        "c_read_usd": round(c_read, 6),
        "c_maint_usd": round(c_maint, 6),
        "c_storage_usd": round(storage_usd, 6),
        "c_total_usd": round(c_total, 6),
    }


def choose_l_star(evals: list[dict], delta: float = DELTA_DEFAULT) -> str | None:
    feasible = [e for e in evals if e["feasible"]]
    if not feasible:
        return None
    c_min = min(e["c_total_usd"] for e in feasible)
    near_opt = [e for e in feasible if e["c_total_usd"] <= (1.0 + delta) * c_min + 1e-12]
    chosen = min(near_opt, key=lambda e: (LEVEL_RANK[e["config"]], e["c_total_usd"]))
    return chosen["config"]


def choose_baseline(strategy: str, prof: ValidationProfile, pred_evals: list[dict]) -> str | None:
    if strategy == "Always_L1":
        return "1"
    if strategy == "Always_L2b":
        return "2b"
    if strategy == "Min_Latency":
        feas = [e for e in pred_evals if e["feasible"]]
        if not feas:
            return None
        return min(feas, key=lambda e: (e["p95_ms"], e["p99_ms"]))["config"]
    if strategy == "Simple_Heuristic":
        if prof.n_conc <= 2 and (prof.sla_p95_ms or 9999) >= 1000:
            return "1"
        if prof.q_type not in ("join", "flat-exact") and prof.theta_cov >= 0.85 and prof.archetype in ("C", "C2", "C3"):
            if prof.lambda_mut == 0 and prof.lambda_retry == 0 and not (prof.eps_max == 0 and prof.q_type == "flat-state"):
                return "3a"
            if not (prof.eps_max == 0 and prof.q_type == "flat-state"):
                return "3b"
        if prof.lambda_mut == 0 and prof.lambda_retry == 0:
            return "2a"
        if prof.sla_fresh_sec <= 45:
            return "2a"
        return "2b"
    raise ValueError(strategy)


def _q_delta_rank_up(b1: float, a1: float, b2: float, a2: float, delta: float) -> int | None:
    """Exact threshold Q_delta* = ((1 + delta)*b2 - b1) / (a1 - (1 + delta)*a2) when rank(L1) < rank(L2)."""
    denom = a1 - (1.0 + delta) * a2
    if denom <= 1e-15:
        return None
    return int(round(max(0.0, (1.0 + delta) * b2 - b1) / denom))


def compute_breakeven_points(cal: dict, records: dict) -> dict:
    """Compute closed-form analytical break-even monthly query volumes Q* and Q_delta*."""
    n_sync_15m = (30.0 * 86400.0) / 900.0  # 2880 syncs/month
    r2b = cal["reg_2b"]
    r3b = cal["reg_3b"]

    out: dict = {}
    for arch in ("A", "B"):
        a_l1 = C_COMP_PER_HR * cal["cal_n0"][f"{arch}:level1_trino"]["u_query_full_hr"]
        a_l2 = C_COMP_PER_HR * cal["cal_n0"][f"{arch}:level2_ch"]["u_query_sql_hr"]
        b_1 = C_COMP_PER_HR * (0.015 * 15.0 + 0.08) + C_S3_PER_GB_MONTH * cal["s3_clean_gb"]
        b_2a = b_1 + C_SSD_PER_GB_MONTH * cal["ch_l2_mov_gb"] + C_COMP_PER_HR * (0.008 * 15.0)
        sec_k1 = max(0.2, r2b["intercept_a_sec"] + r2b["slope_b_sec_per_part"] * 1)
        b_2b = b_1 + C_SSD_PER_GB_MONTH * cal["ch_l2_mov_gb"] + C_COMP_PER_HR * n_sync_15m * (sec_k1 * 0.55 / 3600.0)
        out[f"L1_to_L2a_clean_{arch}"] = {
            "a_L1_usd_per_100k_q": round(a_l1 * 100_000, 4),
            "a_L2_usd_per_100k_q": round(a_l2 * 100_000, 4),
            "b_1_usd_month": round(b_1, 4),
            "b_2a_usd_month": round(b_2a, 4),
            "b_diff_usd_month": round(b_2a - b_1, 4),
            "q_star_delta0": _q_delta_rank_up(b_1, a_l1, b_2a, a_l2, 0.0),
            "q_star_delta5": _q_delta_rank_up(b_1, a_l1, b_2a, a_l2, 0.05),
            "q_star_delta10": _q_delta_rank_up(b_1, a_l1, b_2a, a_l2, 0.10),
        }
        out[f"L1_to_L2b_15min_k1_{arch}"] = {
            "a_L1_usd_per_100k_q": round(a_l1 * 100_000, 4),
            "a_L2_usd_per_100k_q": round(a_l2 * 100_000, 4),
            "b_1_usd_month": round(b_1, 4),
            "b_2b_usd_month": round(b_2b, 4),
            "b_diff_usd_month": round(b_2b - b_1, 4),
            "q_star_delta0": _q_delta_rank_up(b_1, a_l1, b_2b, a_l2, 0.0),
            "q_star_delta5": _q_delta_rank_up(b_1, a_l1, b_2b, a_l2, 0.05),
            "q_star_delta10": _q_delta_rank_up(b_1, a_l1, b_2b, a_l2, 0.10),
        }

    # Exact H1.2 verification on Archetype A at Q_total = 30,000 queries/month (c=2, 15-min sync, k=1)
    h12_prof = ValidationProfile(
        "H12_A_30k", "H1.2 exact check", "A", 2, 30_000, 10_000, None, 3600, 900, "join", 0.1, False, 15.0, 0.0, 0.0, 1, 0, 0.0
    )
    out["H12_exact_A_30k_emp"] = {
        cfg: evaluate_config_for_profile(cfg, h12_prof, cal, records, empirical=True)["c_total_usd"]
        for cfg in ("1", "2a", "2b")
    }

    # Same-rank transition 2a (FINAL) -> 2b (REPLACE PARTITION): rank(2a)=rank(2b)=2, so Q* is independent of delta!
    a_2a = C_COMP_PER_HR * cal["cal_n0"]["D:level2_samekey_final"]["u_query_sql_hr"]
    a_2b = C_COMP_PER_HR * cal["cal_n0"]["D:level2b_ch"]["u_query_sql_hr"]
    b_2a_extra = C_COMP_PER_HR * (0.008 * 1.8 * 2.0)
    k_grid = []
    for sync_min in (10, 30, 60):
        ns = (30.0 * 86400.0) / (sync_min * 60.0)
        for k in (1, 2, 3, 7, 14, 30):
            sec_k = max(0.2, r2b["intercept_a_sec"] + r2b["slope_b_sec_per_part"] * k)
            b_2b_reb = C_COMP_PER_HR * ns * (sec_k * 0.55 / 3600.0)
            b_diff = max(0.0, b_2b_reb - b_2a_extra)
            q_star = int(round(b_diff / max(a_2a - a_2b, 1e-12)))
            k_grid.append(
                {
                    "sync_interval_min": sync_min,
                    "k_part": k,
                    "a_2a_usd_per_100k_q": round(a_2a * 100_000, 4),
                    "a_2b_usd_per_100k_q": round(a_2b * 100_000, 4),
                    "b_diff_usd_month": round(b_diff, 4),
                    "q_star_queries_month": q_star,
                    "q_star_queries_per_day": int(round(q_star / 30.0)),
                }
            )
    out["L2a_FINAL_to_L2b_by_kpart"] = k_grid

    # Rank-increasing transition 2b -> 3b on C3 (30-min sync)
    a_l2_c3 = C_COMP_PER_HR * cal["cal_n0"]["C3:level2_ch"]["u_query_sql_hr"]
    a_l3_c3 = C_COMP_PER_HR * cal["cal_n0"]["C3:level3_ch_agg"]["u_query_sql_hr"]
    ns_30m = (30.0 * 86400.0) / 1800.0
    b_base_c3 = C_COMP_PER_HR * (0.015 * 15.0 + 0.30) + C_S3_PER_GB_MONTH * cal["s3_post_compacted_gb"]
    c3_grid = []
    for k in (1, 3, 7, 14):
        sec_3b = max(0.5, r3b["intercept_a_sec"] + r3b["slope_b_sec_per_part"] * k)
        sec_2b = max(0.2, r2b["intercept_a_sec"] + r2b["slope_b_sec_per_part"] * k)
        b_3b = b_base_c3 + C_SSD_PER_GB_MONTH * cal["ch_l3_agg_gb"] + C_COMP_PER_HR * ns_30m * (sec_3b * 0.65 / 3600.0)
        b_2b = b_base_c3 + C_SSD_PER_GB_MONTH * cal["ch_l2_mov_gb"] + C_COMP_PER_HR * ns_30m * (sec_2b * 0.55 / 3600.0)
        c3_grid.append(
            {
                "k_part": k,
                "a_L2_usd_per_100k_q": round(a_l2_c3 * 100_000, 4),
                "a_L3_usd_per_100k_q": round(a_l3_c3 * 100_000, 4),
                "b_2b_usd_month": round(b_2b, 4),
                "b_3b_usd_month": round(b_3b, 4),
                "q_star_delta0": _q_delta_rank_up(b_2b, a_l2_c3, b_3b, a_l3_c3, 0.0),
                "q_star_delta10": _q_delta_rank_up(b_2b, a_l2_c3, b_3b, a_l3_c3, 0.10),
            }
        )
    out["L2b_to_L3b_C3_30min"] = c3_grid
    return out


def build_36_holdout_profiles() -> list[ValidationProfile]:
    """Construct 36 stratified out-of-sample (N_conc != 4) hold-out profiles covering all regimes & edge cases."""
    return [
        # --- Group 1: Ad-hoc & JOIN marts (Archetype A, N in {1, 2, 8, 16}) ---
        ValidationProfile("W01", "Ad-hoc rare", "A", 1, 15_000, 5000, None, 3600, 1800, "join", 0.1, False, 15.0, 0.0, 0.0, 1, 0, 0.0),
        ValidationProfile("W02", "Ad-hoc moderate", "A", 2, 45_000, 3000, None, 3600, 1800, "join", 0.1, False, 15.0, 0.02, 0.0, 1, 0, 0.0),
        ValidationProfile("W03", "Ad-hoc delta-tie", "A", 2, 200_000, 2000, None, 3600, 1800, "join", 0.2, False, 15.0, 0.0, 0.0, 1, 0, 0.0),
        ValidationProfile("W04", "JOIN heavy-volume", "A", 8, 2_500_000, 1000, None, 1800, 900, "join", 0.2, False, 15.0, 0.0, 0.0, 1, 0, 0.0),
        ValidationProfile("W05", "JOIN tight-SLA c8", "A", 8, 800_000, 250, None, 1800, 900, "join", 0.2, False, 15.0, 0.05, 0.0, 2, 0, 0.0),
        ValidationProfile("W06", "JOIN high-conc c16", "A", 16, 4_000_000, 500, None, 30, 10, "join", 0.1, False, 15.0, 0.0, 0.0, 1, 0, 0.0),

        # --- Group 2: Operational marts (Archetype B, N in {2, 8, 16, 32, 48}) ---
        ValidationProfile("W07", "Oper low-Q c2", "B", 2, 30_000, 2000, None, 1800, 900, "flat-state", 0.3, False, 15.0, 0.02, 0.0, 1, 0, 0.02),
        ValidationProfile("W08", "Oper borderline-cost", "B", 2, 235_000, 2000, None, 1800, 900, "flat-state", 0.3, False, 15.0, 0.0, 0.0, 1, 0, 0.02),
        ValidationProfile("W09", "Oper clean stream c8", "B", 8, 3_000_000, 400, None, 60, 15, "flat-state", 0.3, False, 15.0, 0.0, 0.0, 1, 0, 0.02),
        ValidationProfile("W10", "Oper borderline-SLA L1 c16", "B", 16, 120_000, 820, None, 1800, 900, "flat-state", 0.3, False, 15.0, 0.03, 0.0, 1, 0, 0.02),
        ValidationProfile("W11", "Oper high-conc c32", "B", 32, 6_000_000, 1500, None, 1800, 900, "flat-state", 0.3, False, 15.0, 0.05, 0.0, 2, 0, 0.02),
        ValidationProfile("W12", "Oper extreme-conc c48", "B", 48, 10_000_000, 1000, None, 900, 600, "flat-state", 0.3, False, 15.0, 0.05, 0.0, 1, 0, 0.02),

        # --- Group 3: Pure additive executive dashboards (Archetype C3, flat-add, full & partial coverage) ---
        ValidationProfile("W13", "Exec C3 clean high-Q", "C3", 16, 12_000_000, None, 100, 60, 10, "flat-add", 1.0, False, 15.0, 0.0, 0.0, 1, 0, 0.0),
        ValidationProfile("W14", "Exec C3 anom k=1", "C3", 16, 12_000_000, None, 100, 1800, 900, "flat-add", 1.0, False, 15.0, 0.05, 0.02, 1, 0, 0.0),
        ValidationProfile("W15", "Exec C3 anom k=7", "C3", 16, 8_000_000, None, 150, 3600, 1800, "flat-add", 1.0, False, 15.0, 0.05, 0.05, 7, 0, 0.0),
        ValidationProfile("W16", "Exec C3 partial cov 0.90 fb", "C3", 16, 10_000_000, 1300, 1650, 1800, 900, "flat-add", 0.90, True, 15.0, 0.05, 0.02, 2, 0, 0.0),
        ValidationProfile("W17", "Exec C3 partial cov 0.60 fb", "C3", 16, 1_500_000, 1500, None, 1800, 900, "flat-add", 0.60, True, 15.0, 0.05, 0.05, 14, 0, 0.0),
        ValidationProfile("W18", "Exec C3 low-Q c16 rare", "C3", 16, 20_000, 2000, None, 3600, 1800, "flat-add", 1.0, False, 15.0, 0.02, 0.0, 3, 0, 0.0),

        # --- Group 4: Approximate & exact distinct/quantile state dashboards (C2, C2_exact, C1) ---
        ValidationProfile("W19", "Wide uniq C2 eps=2% clean", "C2", 16, 5_000_000, None, 3800, 120, 15, "flat-state", 1.0, False, 15.0, 0.0, 0.0, 1, 0, 0.02),
        ValidationProfile("W20", "Wide uniq C2 exact eps=0!", "C2", 6, 3_000_000, None, 3500, 1800, 900, "flat-state", 1.0, False, 15.0, 0.04, 0.0, 2, 0, 0.0),
        ValidationProfile("W21", "Wide uniq C2 border p99!", "C2", 16, 6_000_000, None, 3500, 3600, 1800, "flat-state", 1.0, False, 15.0, 0.05, 0.02, 3, 0, 0.02),
        ValidationProfile("W22", "Narrow quant C1 trap c16!", "C", 16, 5_000_000, None, 500, 1800, 900, "flat-state", 1.0, True, 15.0, 0.03, 0.0, 2, 0, 0.02),
        ValidationProfile("W23", "Narrow quant C1 clean c16!", "C", 16, 8_000_000, None, 450, 60, 10, "flat-state", 1.0, True, 15.0, 0.0, 0.0, 1, 0, 0.02),
        ValidationProfile("W24", "Narrow quant C1 low-Q c16", "C", 16, 25_000, 1500, None, 3600, 1800, "flat-state", 1.0, True, 15.0, 0.02, 0.0, 2, 0, 0.02),

        # --- Group 5: Mutable CDC marts (Archetype D: 2a FINAL vs 2b REPLACE PARTITION vs L1 across k_part & mu_cross) ---
        ValidationProfile("W25", "Mutable D high-Q local k=1", "D", 16, 8_000_000, 250, None, 1800, 900, "flat-add", 0.4, False, 2.0, 0.05, 0.15, 1, 0, 0.0),
        ValidationProfile("W26", "Mutable D high-Q local k=2", "D", 8, 5_000_000, 250, None, 1800, 900, "flat-add", 0.4, False, 2.0, 0.05, 0.15, 2, 0, 0.0),
        ValidationProfile("W27", "Mutable D realtime fresh=20s", "D", 8, 600_000, 350, None, 20, 5, "flat-add", 0.4, False, 2.0, 0.05, 0.15, 7, 0, 0.0),
        ValidationProfile("W28", "Mutable D wide k=30 low-Q", "D", 8, 120_000, 350, None, 1800, 600, "flat-add", 0.4, False, 2.0, 0.05, 0.15, 30, 0, 0.0),
        ValidationProfile("W29", "Mutable D cross-part mu=1 low-Q", "D", 8, 150_000, 350, None, 1200, 600, "flat-add", 0.4, False, 2.0, 0.05, 0.15, 2, 1, 0.0),
        ValidationProfile("W30", "Mutable D cross-part mu=1 high-Q", "D", 16, 12_000_000, 250, None, 3600, 1800, "flat-add", 0.4, False, 2.0, 0.05, 0.15, 2, 1, 0.0),
        ValidationProfile("W31", "Mutable D rare audit L1 c8", "D", 8, 20_000, 2000, None, 3600, 1800, "flat-add", 0.2, False, 2.0, 0.05, 0.15, 7, 0, 0.0),
        ValidationProfile("W32", "Mutable D delta-pref L1 vs 2a", "D", 8, 180_000, 400, None, 1800, 900, "flat-add", 0.3, False, 2.0, 0.05, 0.15, 14, 0, 0.0),

        # --- Group 6: Borderline & Infeasible Stress Cases ---
        ValidationProfile("W33", "Borderline C3 partial no-fb", "C3", 16, 6_000_000, 1400, None, 1800, 900, "flat-add", 0.85, False, 15.0, 0.0, 0.0, 1, 0, 0.0),
        ValidationProfile("W34", "Borderline D c16 L1-beats-2a", "D", 16, 90_000, 530, None, 3600, 1800, "flat-add", 0.3, False, 2.0, 0.05, 0.15, 30, 0, 0.0),
        ValidationProfile("W35", "Infeasible C2 ultra-tight SLA", "C2", 16, 5_000_000, 100, 150, 60, 15, "flat-state", 1.0, False, 15.0, 0.0, 0.0, 1, 0, 0.02),
        ValidationProfile("W36", "Infeasible D tight SLA+fresh", "D", 16, 5_000_000, 180, None, 10, 5, "flat-add", 0.4, False, 2.0, 0.05, 0.15, 14, 0, 0.0),
    ]


def score_strategy(
    name: str,
    choices: dict[str, str | None],
    emp_matrix: dict[str, dict[str, dict]],
    profiles: list[ValidationProfile],
    common_pids: set[str] | None = None,
) -> dict:
    n_total = len(profiles)
    n_emp_feasible = 0
    valid_recommendations = 0
    true_rejections = 0
    false_rejections = 0
    false_admissions = 0
    issued_recommendations = 0
    regrets = []
    common_regrets = []
    exact_matches_delta0 = 0
    exact_matches_lstar = 0

    for p in profiles:
        emp_evals = list(emp_matrix[p.pid].values())
        feas_emp = [e for e in emp_evals if e["feasible"]]
        chosen = choices[p.pid]
        if chosen is not None:
            issued_recommendations += 1

        if not feas_emp:
            if chosen is None:
                true_rejections += 1
            else:
                false_admissions += 1
            continue

        n_emp_feasible += 1
        c_min_emp = min(e["c_total_usd"] for e in feas_emp)
        emp_opt_d0 = choose_l_star(emp_evals, delta=0.0)
        emp_opt_d10 = choose_l_star(emp_evals, delta=DELTA_DEFAULT)

        if chosen is None:
            false_rejections += 1
        elif not emp_matrix[p.pid][chosen]["feasible"]:
            false_admissions += 1
        else:
            valid_recommendations += 1
            c_chosen = emp_matrix[p.pid][chosen]["c_total_usd"]
            reg = (c_chosen - c_min_emp) / max(c_min_emp, 1e-12)
            regrets.append(reg)
            if common_pids is not None and p.pid in common_pids:
                common_regrets.append(reg)
            if chosen == emp_opt_d0:
                exact_matches_delta0 += 1
            if chosen == emp_opt_d10:
                exact_matches_lstar += 1

    total_decision_errors = false_admissions + false_rejections
    return {
        "strategy": name,
        "profiles_total": n_total,
        "feasible_profiles": n_emp_feasible,
        "valid_recommendations": valid_recommendations,
        "true_rejections": true_rejections,
        "false_rejections": false_rejections,
        "false_admissions_sla_breach": false_admissions,
        "issued_recommendations": issued_recommendations,
        "sla_breach_among_issued_pct": round(false_admissions / max(issued_recommendations, 1) * 100.0, 2),
        "err_dec_total": total_decision_errors,
        "err_dec_rate_pct": round(total_decision_errors / max(n_total, 1) * 100.0, 2),
        "err_fa_rate_pct": round(false_admissions / max(n_total, 1) * 100.0, 2),
        "err_fr_rate_pct": round(false_rejections / max(n_total, 1) * 100.0, 2),
        "regret_n_ok": len(regrets),
        "mean_regret_pct": round(float(np.mean(regrets)) * 100.0, 2) if regrets else None,
        "common_n_ok": len(common_regrets),
        "mean_regret_common_pct": round(float(np.mean(common_regrets)) * 100.0, 2) if common_regrets else None,
        "median_regret_pct": round(float(np.median(regrets)) * 100.0, 2) if regrets else None,
        "p95_regret_pct": round(float(np.percentile(regrets, 95)) * 100.0, 2) if regrets else None,
        "max_regret_pct": round(float(np.max(regrets)) * 100.0, 2) if regrets else None,
        "exact_match_emp_lstar_pct": round(exact_matches_lstar / max(n_emp_feasible, 1) * 100.0, 2),
        "exact_match_strict_cmin_pct": round(exact_matches_delta0 / max(n_emp_feasible, 1) * 100.0, 2),
    }


def main() -> None:
    records = load_rev2_records()
    storage_files = sorted(RESULTS_DIR.glob("storage_pruning_*.json"))
    if len(storage_files) >= 2:
        storage_clean, storage_post = json.loads(storage_files[-2].read_text("utf-8")), json.loads(storage_files[-1].read_text("utf-8"))
    elif len(storage_files) == 1:
        storage_clean = storage_post = json.loads(storage_files[0].read_text("utf-8"))
    else:
        raise FileNotFoundError("No storage_pruning_*.json found")

    kpart_fresh = _load_latest_json("kpart_freshness_*.json")
    cal = calibrate_from_n0(records, storage_clean, storage_post, kpart_fresh)
    pred_audit = evaluate_prediction_accuracy(records, cal)
    breakeven = compute_breakeven_points(cal, records)
    profiles = build_36_holdout_profiles()

    pred_matrix: dict[str, dict[str, dict]] = {}
    emp_matrix: dict[str, dict[str, dict]] = {}
    for p in profiles:
        pred_matrix[p.pid] = {
            cfg: evaluate_config_for_profile(cfg, p, cal, records, empirical=False) for cfg in ALL_CONFIGS
        }
        emp_matrix[p.pid] = {
            cfg: evaluate_config_for_profile(cfg, p, cal, records, empirical=True) for cfg in ALL_CONFIGS
        }

    all_choices: dict[str, dict[str, str | None]] = {
        "Proposed_L_star_delta10": {p.pid: choose_l_star(list(pred_matrix[p.pid].values()), delta=DELTA_DEFAULT) for p in profiles},
        "Proposed_L_star_delta0": {p.pid: choose_l_star(list(pred_matrix[p.pid].values()), delta=0.0) for p in profiles},
    }
    for bname in ("Always_L1", "Always_L2b", "Min_Latency", "Simple_Heuristic"):
        all_choices[bname] = {p.pid: choose_baseline(bname, p, list(pred_matrix[p.pid].values())) for p in profiles}

    # Common feasible intersection between Proposed_L_star_delta10 and Simple_Heuristic
    common_lstar_heur = {
        p.pid
        for p in profiles
        if all_choices["Proposed_L_star_delta10"][p.pid] is not None
        and emp_matrix[p.pid][all_choices["Proposed_L_star_delta10"][p.pid]]["feasible"]
        and all_choices["Simple_Heuristic"][p.pid] is not None
        and emp_matrix[p.pid][all_choices["Simple_Heuristic"][p.pid]]["feasible"]
    }

    strat_scores = [
        score_strategy(name, ch, emp_matrix, profiles, common_pids=common_lstar_heur)
        for name, ch in all_choices.items()
    ]

    # Sensitivity analysis across delta in {0%, 5%, 10%, 20%}
    delta_sensitivity = []
    for d_val in (0.0, 0.05, 0.10, 0.20):
        d_choices = {p.pid: choose_l_star(list(pred_matrix[p.pid].values()), delta=d_val) for p in profiles}
        sc = score_strategy(f"delta_{int(d_val*100)}pct", d_choices, emp_matrix, profiles, common_pids=common_lstar_heur)
        dist = {c: sum(1 for v in d_choices.values() if v == c) for c in ALL_CONFIGS + [None]}
        delta_sensitivity.append(
            {
                "delta": d_val,
                "w02_choice": d_choices["W02"],
                "w31_choice": d_choices["W31"],
                "config_counts": {str(k): v for k, v in dist.items()},
                **sc,
            }
        )

    # Detailed profile-by-profile comparison table (unrounded costs + rejection codes)
    profile_details = []
    for p in profiles:
        emp_evals = list(emp_matrix[p.pid].values())
        feas_emp = [e for e in emp_evals if e["feasible"]]
        c_min_emp = min((e["c_total_usd"] for e in feas_emp), default=None)
        emp_opt_d10 = choose_l_star(emp_evals, delta=DELTA_DEFAULT)
        emp_opt_d0 = choose_l_star(emp_evals, delta=0.0)
        pred_ch = all_choices["Proposed_L_star_delta10"][p.pid]
        heur_ch = all_choices["Simple_Heuristic"][p.pid]

        c_chosen_emp = (
            emp_matrix[p.pid][pred_ch]["c_total_usd"]
            if (pred_ch and emp_matrix[p.pid][pred_ch]["feasible"])
            else None
        )
        reg_pct = (
            round((c_chosen_emp - c_min_emp) / max(c_min_emp, 1e-12) * 100.0, 4)
            if (c_chosen_emp is not None and c_min_emp is not None)
            else None
        )
        profile_details.append(
            {
                "profile": asdict(p),
                "pred_choice": pred_ch,
                "heuristic_choice": heur_ch,
                "emp_opt_delta10": emp_opt_d10,
                "emp_opt_delta0": emp_opt_d0,
                "pred_feasible_in_emp": bool(pred_ch is None and not feas_emp)
                or bool(pred_ch and emp_matrix[p.pid][pred_ch]["feasible"]),
                "c_chosen_emp_usd": c_chosen_emp,
                "c_min_emp_usd": c_min_emp,
                "regret_vs_cmin_pct": reg_pct,
                "pred_evals": pred_matrix[p.pid],
                "emp_evals": emp_matrix[p.pid],
            }
        )

    out_payload = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "calibration_n0_4": cal,
        "prediction_accuracy_audit": pred_audit,
        "analytical_breakeven_points": breakeven,
        "common_feasible_pids_lstar_vs_heuristic": sorted(common_lstar_heur),
        "strategy_comparison": strat_scores,
        "delta_sensitivity": delta_sensitivity,
        "holdout_36_profiles": profile_details,
    }
    out_path = RESULTS_DIR / "methodology_validation_rev2.json"
    out_path.write_text(json.dumps(out_payload, indent=2), encoding="utf-8")
    print("=== Strategy Comparison (36 Hold-Out Profiles) ===")
    print(json.dumps(strat_scores, indent=2))
    print("=== Out-of-Sample Latency Prediction Accuracy (Two-Regime vs Linear vs Constant) ===")
    print(
        json.dumps(
            {k: v for k, v in pred_audit.items() if k != "points"},
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
