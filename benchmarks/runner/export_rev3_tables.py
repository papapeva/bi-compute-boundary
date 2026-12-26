"""Export exact verified numbers for Chapter 2 and Appendix B after Rev 3 supplement runs."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np

from benchmarks.config import RESULTS_DIR


def load_all_rev2_with_minmax() -> dict[tuple[str, str, int, float | None], dict]:
    """Load latest summary_stats + reconstruct min/max from all_repeats.json where needed."""
    out: dict[tuple[str, str, int, float | None], dict] = {}
    for d in sorted(RESULTS_DIR.glob("*_rev2_*")):
        sf = d / "summary_stats.json"
        af = d / "all_repeats.json"
        if not sf.exists():
            continue
        summaries = json.loads(sf.read_text("utf-8"))
        repeats_map = json.loads(af.read_text("utf-8")) if af.exists() else {}
        for row in summaries:
            key = (row["archetype"], row["level"], int(row["concurrency"]), row.get("open_loop_rate"))
            rkey = f"{key[0]}|{key[1]}|{key[2]}|{key[3]}"
            if rkey in repeats_map:
                runs = repeats_map[rkey]
                for m in ("qps", "client_p50_ms", "client_p95_ms", "client_p99_ms", "sql_engine_cpu_pct", "full_arch_cpu_pct"):
                    vals = [float(r[m]) for r in runs if m in r and r[m] is not None and float(r[m]) >= 0]
                    if vals:
                        row[f"{m}_min"] = round(min(vals), 2)
                        row[f"{m}_max"] = round(max(vals), 2)
            out[key] = row
    return out


def main() -> None:
    recs = load_all_rev2_with_minmax()
    val = json.loads((RESULTS_DIR / "methodology_validation_rev2.json").read_text("utf-8"))

    print("=== 0. ARCHETYPE A & OPEN-LOOP B & FINAL ISOLATION ===")
    for c in (1, 2, 4, 8, 16):
        for lvl in ("level1_trino", "level2_ch"):
            r = recs.get(("A", lvl, c, None))
            if r:
                print(
                    f"  A | {lvl:13s} | c={c:2d} | n={r['total_queries_ok']:5d} | "
                    f"QPS={r['qps']:.2f} [{r.get('qps_min')}-{r.get('qps_max')}] (mean {r.get('qps_mean')}±{r.get('qps_ci95')}) | "
                    f"p50={r.get('client_p50_ms')} | p95={r.get('client_p95_ms')} [{r.get('client_p95_ms_min')}-{r.get('client_p95_ms_max')}] | "
                    f"p99={r.get('client_p99_ms')} | eng_p50={r.get('engine_p50_ms')} | CPU={r.get('sql_engine_cpu_pct')}/{r.get('full_arch_cpu_pct')}"
                )
    for ol in (15.0, 28.0, 40.0, 180.0):
        for lvl in ("level1_trino", "level2_ch"):
            r = recs.get(("B", lvl, 96, ol))
            if r:
                print(
                    f"  OL B | {lvl:13s} | lam={ol:5.1f} | n={r['total_queries_ok']:4d} | "
                    f"QPS={r['qps']:.2f} [{r.get('qps_min')}-{r.get('qps_max')}] | "
                    f"p50={r.get('client_p50_ms')} | p95={r.get('client_p95_ms')} [{r.get('client_p95_ms_min')}-{r.get('client_p95_ms_max')}] | "
                    f"p99={r.get('client_p99_ms')} | CPU={r.get('sql_engine_cpu_pct')}"
                )

    print("\n=== 1. H2.1 SCALING (Archetype B) ===")
    for lvl in ("level1_trino", "level2_ch"):
        for c in (1, 4, 16, 32, 64, 72, 80, 88, 96, 128, 160, 192, 224, 256, 320):
            r = recs.get(("B", lvl, c, None))
            if r:
                print(
                    f"  B | {lvl:13s} | c={c:3d} | n={r['total_queries_ok']:5d} err={r['total_queries_err']} | "
                    f"QPS={r['qps']:.2f} [{r.get('qps_min')}-{r.get('qps_max')}] (mean {r.get('qps_mean')}±{r.get('qps_ci95')}) | "
                    f"p95={r['client_p95_ms']:.1f} [{r.get('client_p95_ms_min')}-{r.get('client_p95_ms_max')}] (pooled {r.get('pooled_p95_ms')}) | "
                    f"p99={r['client_p99_ms']:.1f} | eng_p50={r.get('engine_p50_ms')} | CPU={r.get('sql_engine_cpu_pct')}/{r.get('full_arch_cpu_pct')}"
                )

    print("\n=== 2. C1, C2 (long), C2_exact, C3 ===")
    for arch in ("C", "C2", "C2_exact", "C3"):
        for c in (4, 6, 8, 16):
            for lvl in ("level1_trino", "level2_ch", "level3_ch_agg"):
                r = recs.get((arch, lvl, c, None))
                if r:
                    p95_v = r.get("client_p95_ms", -1.0)
                    p99_v = r.get("client_p99_ms", -1.0)
                    print(
                        f"  {arch:8s} | {lvl:14s} | c={c:2d} | n={r['total_queries_ok']:5d} err={r['total_queries_err']:3d} | "
                        f"QPS={r['qps']:.2f} [{r.get('qps_min')}-{r.get('qps_max')}] | "
                        f"p95={p95_v:.1f} [{r.get('client_p95_ms_min')}-{r.get('client_p95_ms_max')}] | "
                        f"p99={p99_v:.1f} [{r.get('client_p99_ms_min')}-{r.get('client_p99_ms_max')}] | "
                        f"mem={r.get('engine_mem_peak_mb')}MB | CPU={r.get('sql_engine_cpu_pct')}/{r.get('full_arch_cpu_pct')}"
                    )

    print("\n=== 3. 7x3 FACTORIAL GRID (c=16) ===")
    for s in ("s0035", "s0208", "s0833", "s3333", "s5000", "s7500", "s1000"):
        row_str = [s]
        for g in ("add", "quant", "uniq"):
            r2 = recs.get((f"F_{s}_{g}", "level2_ch", 16, None))
            r3 = recs.get((f"F_{s}_{g}", "level3_ch_agg", 16, None))
            if r2 and r3:
                kq = r3["qps"] / r2["qps"]
                kp = r2["client_p99_ms"] / r3["client_p99_ms"]
                row_str.append(
                    f"{g}: L2={r2['qps']:.1f}({r2['client_p99_ms']:.0f}ms) vs L3={r3['qps']:.1f}({r3['client_p99_ms']:.0f}ms) -> K_QPS={kq:.2f}x, K_p99={kp:.2f}x"
                )
        print("  " + " | ".join(row_str))

    print("\n=== 4. PREDICTION AUDIT & BREAK-EVEN & STRATEGY SCORES ===")
    pa = {k: v for k, v in val["prediction_accuracy_audit"].items() if k != "points"}
    print("  Prediction:", json.dumps(pa))
    print("  Break-even:", json.dumps(val["analytical_breakeven_points"], indent=2))
    print("  Strategies:", json.dumps(val["strategy_comparison"], indent=2))
    print("  Delta sensitivity:", json.dumps(val["delta_sensitivity"], indent=2))

    print("\n=== 5. 36 PROFILES MATRIX (UNROUNDED + CODES) ===")
    for row in val["holdout_36_profiles"]:
        p = row["profile"]
        ee = row["emp_evals"]
        cells = []
        for cfg in ("1", "2a", "2b", "3a", "3b"):
            e = ee[cfg]
            if e["feasible"]:
                cells.append(f"{e['c_total_usd']:.4f}")
            else:
                cells.append(e["code"])
        print(
            f"  {p['pid']} ({p['archetype']}, c={p['n_conc']}, Q={p['q_total_month']}, k={p['k_part']}, th={p['theta_cov']}): "
            + " | ".join(cells)
            + f" || pred={row['pred_choice']} | heur={row['heuristic_choice']} | emp_d10={row['emp_opt_delta10']} (d0={row['emp_opt_delta0']}) | reg={row['regret_vs_cmin_pct']}"
        )


if __name__ == "__main__":
    main()
