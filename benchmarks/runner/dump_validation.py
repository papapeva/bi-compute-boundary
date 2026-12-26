"""Dump complete validation tables, prediction audit, and step-by-step cost examples for Chapter 2 & Appendix."""

import json
from pathlib import Path

d = json.loads(Path("benchmarks/results/methodology_validation_rev2.json").read_text(encoding="utf-8"))

print("=== L2b -> L3b C3 ===")
print(json.dumps(d["analytical_breakeven_points"]["L2b_to_L3b_C3_30min"], indent=2))

print("\n=== DELTA SENSITIVITY ===")
for r in d["delta_sensitivity"]:
    print(
        f"delta={r['delta']:.2f} counts={r['config_counts']} err_sla={r['err_sla_rate_pct']}% "
        f"meanR={r['mean_regret_pct']}% maxR={r['max_regret_pct']}% exact_lstar={r['exact_match_emp_lstar_pct']}%"
    )

print("\n=== SELECTED PREDICTION ACCURACY POINTS ===")
for p in d["prediction_accuracy_audit"]["points"]:
    if (p["archetype"], p["level"], p["n_conc"]) in {
        ("A", "level1_trino", 2),
        ("A", "level1_trino", 8),
        ("A", "level1_trino", 16),
        ("A", "level2_ch", 8),
        ("A", "level2_ch", 16),
        ("B", "level1_trino", 8),
        ("B", "level1_trino", 16),
        ("B", "level1_trino", 32),
        ("B", "level1_trino", 48),
        ("B", "level1_trino", 64),
        ("B", "level2_ch", 16),
        ("B", "level2_ch", 32),
        ("B", "level2_ch", 64),
        ("C3", "level2_ch", 16),
        ("C3", "level3_ch_agg", 16),
        ("C2", "level3_ch_agg", 16),
        ("D", "level1_trino", 16),
        ("D", "level2_samekey_final", 8),
        ("D", "level2_samekey_final", 16),
        ("D", "level2b_ch", 8),
        ("D", "level2b_ch", 16),
    }:
        print(
            f"{p['archetype']:2s} {p['level']:20s} c={p['n_conc']:2d} u0={p['u0_c4']:.3f} | "
            f"pred95={p['pred_p95_ms']:7.1f} act95={p['actual_p95_ms']:7.1f} err95={p['ape_p95_pct']:5.1f}% | "
            f"pred99={p['pred_p99_ms']:7.1f} act99={p['actual_p99_ms']:7.1f} err99={p['ape_p99_pct']:5.1f}%"
        )

print("\n=== ALL 36 PROFILES (FULL MATRIX) ===")
for row in d["holdout_36_profiles"]:
    p = row["profile"]
    e = row["emp_evals"]
    c_str = " ".join(
        f"{k}:{e[k]['c_total_usd']:.3f}" if e[k]["feasible"] else f"{k}:X"
        for k in ("1", "2a", "2b", "3a", "3b")
    )
    print(
        f"{p['pid']} {p['category']:27s} {p['archetype']:2s} c={p['n_conc']:2d} Q={p['q_total_month']:8d} "
        f"k={p['k_part']:2d} th={p['theta_cov']:.2f} | pred={str(row['pred_choice']):4s} "
        f"heur={str(row['heuristic_choice']):4s} emp10={str(row['emp_opt_delta10']):4s} "
        f"emp0={str(row['emp_opt_delta0']):4s} reg={str(row['regret_vs_cmin_pct']):5s} | {c_str}"
    )

print("\n=== DETAILED COST BREAKDOWN FOR W02, W03, W25, W28 ===")
for row in d["holdout_36_profiles"]:
    if row["profile"]["pid"] in ("W02", "W03", "W25", "W28", "W15"):
        print(f"\n--- {row['profile']['pid']} ({row['profile']['category']}) ---")
        print(json.dumps(row["emp_evals"], indent=2))
