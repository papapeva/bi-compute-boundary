"""Compact summary printer for all rev2 benchmark outputs."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from benchmarks.config import RESULTS_DIR


def print_suite(pattern: str) -> None:
    dirs = sorted(RESULTS_DIR.glob(pattern))
    if not dirs:
        return
    d = dirs[-1]
    sf = d / "summary_stats.json"
    if not sf.exists():
        return
    print(f"\n=== {d.name} ===")
    for r in json.loads(sf.read_text(encoding="utf-8")):
        print(
            f"{r['archetype']:12s} {r['level']:22s} c={r['concurrency']:3d} "
            f"ol={str(r.get('open_loop_rate')):5s} "
            f"QPS={r['qps']:6.2f}+/-{r.get('qps_ci95', 0):5.2f} "
            f"p50={r['client_p50_ms']:7.1f} "
            f"p95={r['client_p95_ms']:7.1f}+/-{r.get('client_p95_ms_ci95', 0):5.1f} "
            f"p99={r['client_p99_ms']:7.1f} "
            f"eng50={str(r.get('engine_p50_ms')):6s} "
            f"cpu={r.get('sql_engine_cpu_pct', 0):5.1f} "
            f"fcpu={r.get('full_arch_cpu_pct', 0):5.1f} "
            f"n={r['total_queries_ok']} err={r['total_queries_err']}"
        )


def main() -> None:
    pats = sys.argv[1:] or [
        "*rev2_A_scaling_r5",
        "*rev2_B_sla_breach_r5",
        "*rev2_B_trino_breach_ext",
        "*rev2_B_open_loop_r3",
        "*rev2_C123_r5",
        "*rev2_factorial_5x3_r4",
    ]
    for p in pats:
        print_suite(p)


if __name__ == "__main__":
    main()
