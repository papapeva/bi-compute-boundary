"""Master campaign runner for rigorous thesis revision benchmarks (Phase 1: clean & Axis 1; Phase 2: Axis 2 & contention)."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from datetime import datetime, timezone

from benchmarks.config import RESULTS_DIR
from benchmarks.runner.run_benchmark import run_suite
from benchmarks.runner.run_extra_experiments import (
    run_constrained_ram_check_host,
    run_contention_and_cross_partition_host,
    run_final_isolation_host,
    run_final_isolation_post_mut_host,
)


def _log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(f"[{ts} UTC] {msg}", flush=True)


def _exec_in_runner(module: str, args: list[str]) -> None:
    cmd = ["docker", "exec", "-w", "/workspace", "bench-runner", "python3", "-m", module, *args]
    subprocess.run(cmd, check=True)


def run_phase1(skip_reload: bool = False) -> None:
    t_start = time.perf_counter()
    if not skip_reload:
        _log("=== PHASE 1 START: Schema reset + sorted clean reload (15M movements, 2M shipments) ===")
        subprocess.run(
            [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.init_schema", "--reset"],
            check=True,
        )

        # generate_and_load invokes docker compose for bench-spark, so run it from host .venv using 127.0.0.1
        subprocess.run(
            [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.generate_and_load", "--scale", "full", "--reuse-staging"],
            check=True,
        )
    else:
        _log("=== PHASE 1 START (skip_reload=True): Reusing clean sorted 15M dataset ===")

    _log("Running independent clean multi-dimensional reconciliation & storage/S_agg/pruning audit...")
    _exec_in_runner("benchmarks.runner.reconcile", ["--scale", "full"])
    _exec_in_runner("benchmarks.runner.run_extra_experiments", ["--action", "storage_pruning"])

    _log("Running clean 6-state FINAL isolation baseline (5 repeats)...")
    run_final_isolation_host(repeats=5, duration=10.0)

    _log("Running Archetype A scaling (c = 1, 2, 4, 8, 16) x 5 randomized repeats...")
    cases_a = [( "A", lvl, c, None) for c in (1, 2, 4, 8, 16) for lvl in ("level1_trino", "level2_ch")]
    run_suite(
        cases=cases_a,
        repeats=5,
        duration=10.0,
        min_queries=60,
        warmup_sec=3.0,
        num_days=30,
        seed=101,
        tag="rev2_A_scaling_r5",
    )

    _log("Running Archetype B scaling up to SLA breach (c = 1..64 for L1 & L2, plus c = 96, 128 for L2) x 5 repeats...")
    cases_b = [("B", lvl, c, None) for c in (1, 2, 4, 8, 16, 32, 48, 64) for lvl in ("level1_trino", "level2_ch")]
    cases_b.extend([("B", "level2_ch", 96, None), ("B", "level2_ch", 128, None)])
    run_suite(
        cases=cases_b,
        repeats=5,
        duration=10.0,
        min_queries=70,
        warmup_sec=3.0,
        num_days=30,
        seed=202,
        tag="rev2_B_sla_breach_r5",
    )

    _log("Running Open-Loop arrival-rate experiment on Archetype B (lambda_req = 15, 28, 40 req/s for L1 & L2; 180 req/s for L2)...")
    cases_ol = [("B", lvl, 96, rate) for rate in (15.0, 28.0, 40.0) for lvl in ("level1_trino", "level2_ch")]
    cases_ol.append(("B", "level2_ch", 96, 180.0))
    run_suite(
        cases=cases_ol,
        repeats=3,
        duration=12.0,
        min_queries=50,
        warmup_sec=2.0,
        num_days=30,
        seed=250,
        tag="rev2_B_open_loop_r3",
    )

    _log("Running Archetypes C1, C2, C3 (L1, L2, L3 at c = 4 and c = 16) x 5 randomized repeats...")
    cases_c = [
        (arch, lvl, c, None)
        for arch in ("C", "C2", "C3")
        for c in (4, 16)
        for lvl in ("level1_trino", "level2_ch", "level3_ch_agg")
    ]
    run_suite(
        cases=cases_c,
        repeats=5,
        duration=14.0,
        min_queries=75,
        warmup_sec=3.0,
        num_days=30,
        seed=303,
        tag="rev2_C123_r5",
    )

    _log("Running 2D Factorial Grid (5 selectivities x 3 aggregate classes, L2 vs L3 at c = 16) x 4 repeats...")
    sels = ("s0035", "s0208", "s0833", "s3333", "s1000")
    aggs = ("add", "uniq", "quant")
    cases_f = [
        (f"F_{s}_{g}", lvl, 16, None)
        for s in sels
        for g in aggs
        for lvl in ("level2_ch", "level3_ch_agg")
    ]
    run_suite(
        cases=cases_f,
        repeats=4,
        duration=8.0,
        min_queries=60,
        warmup_sec=2.0,
        num_days=30,
        seed=404,
        tag="rev2_factorial_5x3_r4",
    )

    _log(f"=== PHASE 1 COMPLETE in {(time.perf_counter() - t_start)/60.0:.1f} min ===")


def run_phase2() -> None:
    t_start = time.perf_counter()
    _log("=== PHASE 2 START: Constrained RAM (1 GB vs 4 GB), R0..R3 background contention & mu_cross=1 ===")
    run_constrained_ram_check_host()
    run_contention_and_cross_partition_host()

    _log("Injecting stream anomalies (late_data=20k, duplicate_batch=50k, mutations id<=1M with merges frozen)...")
    subprocess.run(
        [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.anomalies", "--action", "late_data", "--scale", "full", "--rows", "20000"],
        check=True,
    )
    subprocess.run(
        [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.anomalies", "--action", "duplicate_batch", "--scale", "full", "--rows", "50000"],
        check=True,
    )
    subprocess.run(
        [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.anomalies", "--action", "mutations", "--max-shipment-id", "1000000"],
        check=True,
    )

    _log("Running pre-recovery reconciliation against independent Python oracle...")
    _exec_in_runner("benchmarks.runner.reconcile", ["--scale", "full", "--with-anomalies", "--max-mut-id", "1000000"])

    _log("Running repeated k_part sweep (k = 1, 3, 7, 14, 30) x 5 repeats + D_pipe end-to-end freshness (also recovers all 30 partitions of 2b & 3b)...")
    _exec_in_runner(
        "benchmarks.runner.run_extra_experiments",
        ["--action", "kpart_freshness_in_net", "--k-values", "1", "3", "7", "14", "30", "--repeats", "5"],
    )

    _log("Running post-recovery reconciliation against independent Python oracle...")
    _exec_in_runner("benchmarks.runner.reconcile", ["--scale", "full", "--with-anomalies", "--max-mut-id", "1000000"])

    _log("Running post-mutation 6-state FINAL isolation (unmerged frozen parts + merged after OPTIMIZE FINAL, 5 repeats)...")
    run_final_isolation_post_mut_host(repeats=5, duration=10.0)

    _log("Running Iceberg post-anomaly compaction & final storage footprint check...")
    subprocess.run(
        [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.anomalies", "--action", "compact"],
        check=True,
    )
    _exec_in_runner("benchmarks.runner.run_extra_experiments", ["--action", "storage_pruning"])

    _log(f"=== PHASE 2 COMPLETE in {(time.perf_counter() - t_start)/60.0:.1f} min ===")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full revision benchmark campaign.")
    parser.add_argument("--phase", choices=["phase1", "phase2", "all"], required=True)
    parser.add_argument("--skip-reload", action="store_true")
    args = parser.parse_args()
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    if args.phase in ("phase1", "all"):
        run_phase1(skip_reload=args.skip_reload)
    if args.phase in ("phase2", "all"):
        run_phase2()


if __name__ == "__main__":
    main()
