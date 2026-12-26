"""Host orchestrator running repeated randomized in-network benchmarks inside bench-runner with 5-container stats."""

from __future__ import annotations

import argparse
import json
import random
import re
import subprocess
import threading
from datetime import datetime, timezone

import numpy as np

from benchmarks.config import DEFAULT_SEED, RESULTS_DIR, SCALE_PRESETS

ARCHETYPE_LEVELS: dict[str, list[str]] = {
    "A": ["level1_trino", "level2_ch"],
    "B": ["level1_trino", "level2_ch"],
    "C": ["level1_trino", "level2_ch", "level3_ch_agg"],
    "C2": ["level1_trino", "level2_ch", "level3_ch_agg"],
    "C2_exact": ["level1_trino", "level2_ch"],
    "C3": ["level1_trino", "level2_ch", "level3_ch_agg"],
    "D": ["level1_trino", "level2_ch", "level2_samekey_final", "level2_samekey_nofinal", "level2b_ch"],
}

MONITORED_CONTAINERS = [
    "bench-trino",
    "bench-clickhouse",
    "bench-minio",
    "bench-iceberg-rest",
    "bench-runner",
]


def _levels_for_archetype(arch: str) -> list[str]:
    if arch.startswith("F_"):
        return ["level2_ch", "level3_ch_agg"]
    return ARCHETYPE_LEVELS[arch]


def _parse_pct(val: str) -> float | None:
    m = re.search(r"([\d.]+)\s*%", val)
    return float(m.group(1)) if m else None


def _sample_docker_stats(stop_event: threading.Event, samples: list[dict]) -> None:
    while not stop_event.is_set():
        try:
            proc = subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
                    *MONITORED_CONTAINERS,
                ],
                capture_output=True,
                text=True,
                timeout=6,
            )
            if proc.returncode == 0:
                ts = datetime.now(timezone.utc).isoformat()
                for line in proc.stdout.strip().splitlines():
                    parts = line.split("|")
                    if len(parts) == 3:
                        samples.append(
                            {
                                "ts": ts,
                                "container": parts[0],
                                "cpu_pct": _parse_pct(parts[1]),
                                "mem_raw": parts[2].strip(),
                            }
                        )
        except Exception:
            pass
        stop_event.wait(1.5)


def _summarize_container_stats(samples: list[dict], level: str) -> dict:
    out: dict = {}
    avg_by_c: dict[str, float] = {}
    for c in MONITORED_CONTAINERS:
        cpus = [s["cpu_pct"] for s in samples if s["container"] == c and s["cpu_pct"] is not None]
        mems = [s["mem_raw"] for s in samples if s["container"] == c]
        if cpus:
            avg_c = float(np.mean(cpus))
            avg_by_c[c] = avg_c
            out[f"{c}_cpu_avg_pct"] = round(avg_c, 2)
            out[f"{c}_cpu_max_pct"] = round(float(np.max(cpus)), 2)
            out[f"{c}_mem_last"] = mems[-1] if mems else None
    if level == "level1_trino":
        sql_cpu = avg_by_c.get("bench-trino", 0.0)
        full_cpu = sql_cpu + avg_by_c.get("bench-minio", 0.0) + avg_by_c.get("bench-iceberg-rest", 0.0)
    else:
        sql_cpu = avg_by_c.get("bench-clickhouse", 0.0)
        full_cpu = sql_cpu
    out["sql_engine_cpu_pct"] = round(sql_cpu, 2)
    out["full_arch_cpu_pct"] = round(full_cpu, 2)
    out["runner_cpu_pct"] = round(avg_by_c.get("bench-runner", 0.0), 2)
    return out


def run_one_in_network(
    archetype: str,
    level: str,
    concurrency: int,
    duration: float,
    min_queries: int,
    warmup_sec: float,
    num_days: int,
    seed: int,
    open_loop_rate: float | None = None,
) -> tuple[dict, list[float]]:
    tmp_container_path = f"/tmp/bench_out_{archetype}_{level}_c{concurrency}_{seed}.json"
    stop_ev = threading.Event()
    stats_samples: list[dict] = []
    st_thread = threading.Thread(target=_sample_docker_stats, args=(stop_ev, stats_samples), daemon=True)
    st_thread.start()

    cmd = [
        "docker",
        "exec",
        "-w",
        "/workspace",
        "bench-runner",
        "python3",
        "-m",
        "benchmarks.runner.in_net_worker",
        "--archetype",
        archetype,
        "--level",
        level,
        "--concurrency",
        str(concurrency),
        "--duration",
        str(duration),
        "--min-queries",
        str(min_queries),
        "--warmup-sec",
        str(warmup_sec),
        "--num-days",
        str(num_days),
        "--seed",
        str(seed),
        "--out-json",
        tmp_container_path,
    ]
    if open_loop_rate is not None:
        cmd.extend(["--open-loop-rate", str(open_loop_rate)])

    try:
        subprocess.run(cmd, check=True, capture_output=True, text=True)
        cat_proc = subprocess.run(
            ["docker", "exec", "bench-runner", "cat", tmp_container_path],
            check=True,
            capture_output=True,
            text=True,
        )
        payload = json.loads(cat_proc.stdout)
        subprocess.run(["docker", "exec", "bench-runner", "rm", "-f", tmp_container_path], check=False)
    finally:
        stop_ev.set()
        st_thread.join(timeout=3)

    summary = payload["summary"]
    summary.update(_summarize_container_stats(stats_samples, level))
    return summary, payload["raw_latencies_ms"]


def aggregate_repeats(runs: list[dict], pooled_latencies: list[float]) -> dict:
    """Compute statistical summary across independent randomized repeats + pooled latency quantiles."""
    base = {
        "archetype": runs[0]["archetype"],
        "level": runs[0]["level"],
        "concurrency": runs[0]["concurrency"],
        "open_loop_rate": runs[0].get("open_loop_rate"),
        "repeats": len(runs),
        "total_queries_ok": int(sum(r["queries_ok"] for r in runs)),
        "total_queries_err": int(sum(r["queries_err"] for r in runs)),
    }
    metrics = [
        "qps",
        "client_p50_ms",
        "client_p95_ms",
        "client_p99_ms",
        "engine_p50_ms",
        "engine_p95_ms",
        "engine_p99_ms",
        "sql_engine_cpu_pct",
        "full_arch_cpu_pct",
        "runner_cpu_pct",
        "engine_read_rows_avg",
        "engine_read_mb_avg",
        "engine_mem_peak_mb",
        "queue_wait_p95_ms",
    ]
    n = len(runs)
    # t-critical 95% two-sided for df = n-1 (n=5 -> 2.776, n=3 -> 4.303)
    t_crit = {1: 0.0, 2: 12.706, 3: 4.303, 4: 3.182, 5: 2.776}.get(n, 1.96)
    for m in metrics:
        vals = [float(r[m]) for r in runs if m in r and r[m] is not None and float(r[m]) >= 0]
        if not vals:
            continue
        arr = np.array(vals, dtype=np.float64)
        med = float(np.median(arr))
        mean = float(np.mean(arr))
        std = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
        iqr = float(np.percentile(arr, 75) - np.percentile(arr, 25)) if len(arr) > 1 else 0.0
        ci95 = float(t_crit * std / np.sqrt(len(arr))) if len(arr) > 1 else 0.0
        base[m] = round(med, 2)
        base[f"{m}_min"] = round(float(np.min(arr)), 2)
        base[f"{m}_max"] = round(float(np.max(arr)), 2)
        base[f"{m}_mean"] = round(mean, 2)
        base[f"{m}_std"] = round(std, 2)
        base[f"{m}_iqr"] = round(iqr, 2)
        base[f"{m}_ci95"] = round(ci95, 2)

    if pooled_latencies:
        parr = np.array(pooled_latencies, dtype=np.float64)
        base["pooled_n"] = len(parr)
        base["pooled_p95_ms"] = round(float(np.percentile(parr, 95)), 2)
        base["pooled_p99_ms"] = round(float(np.percentile(parr, 99)), 2)
        # Non-parametric block bootstrap 95% CI for pooled p99 (resampling across repeats)
        if len(runs) >= 3:
            rng = np.random.default_rng(42)
            rep_p99s = np.array([float(r["client_p99_ms"]) for r in runs], dtype=np.float64)
            boots = [float(np.median(rng.choice(rep_p99s, size=len(rep_p99s), replace=True))) for _ in range(500)]
            base["boot_p99_lo_ms"] = round(float(np.percentile(boots, 2.5)), 2)
            base["boot_p99_hi_ms"] = round(float(np.percentile(boots, 97.5)), 2)
    return base


def run_suite(
    cases: list[tuple[str, str, int, float | None]],
    repeats: int,
    duration: float,
    min_queries: int,
    warmup_sec: float,
    num_days: int,
    seed: int,
    tag: str,
) -> tuple[list[dict], Path]:
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = RESULTS_DIR / f"{ts_tag}_{tag}"
    out_dir.mkdir(parents=True, exist_ok=True)

    runs_by_case: dict[tuple, list[dict]] = {c: [] for c in cases}
    lat_by_case: dict[tuple, list[float]] = {c: [] for c in cases}

    order_rng = random.Random(seed + 12345)
    for rep in range(repeats):
        shuffled = list(cases)
        order_rng.shuffle(shuffled)
        print(f"=== Repeat {rep + 1}/{repeats} ({len(shuffled)} cases, randomized order) ===")
        for arch, lvl, conc, ol_rate in shuffled:
            w_sec = warmup_sec if rep == 0 else max(1.5, warmup_sec * 0.4)
            rep_seed = seed + rep * 100_000 + conc * 100
            s, lats = run_one_in_network(
                archetype=arch,
                level=lvl,
                concurrency=conc,
                duration=duration,
                min_queries=min_queries,
                warmup_sec=w_sec,
                num_days=num_days,
                seed=rep_seed,
                open_loop_rate=ol_rate,
            )
            s["repeat_idx"] = rep
            runs_by_case[(arch, lvl, conc, ol_rate)].append(s)
            lat_by_case[(arch, lvl, conc, ol_rate)].extend(lats)
            mode_lbl = f"lambda={ol_rate}" if ol_rate else f"c={conc}"
            print(
                f"  [r{rep+1}] {arch}/{lvl} ({mode_lbl}): QPS={s['qps']}, "
                f"p95={s['client_p95_ms']}ms, p99={s['client_p99_ms']}ms, "
                f"eng_p50={s.get('engine_p50_ms')}ms, sql_cpu={s.get('sql_engine_cpu_pct')}%, n={s['queries_ok']}"
            )

    agg_summaries = [aggregate_repeats(runs_by_case[c], lat_by_case[c]) for c in cases]
    (out_dir / "summary_stats.json").write_text(json.dumps(agg_summaries, indent=2), encoding="utf-8")
    (out_dir / "all_repeats.json").write_text(
        json.dumps({f"{k[0]}|{k[1]}|{k[2]}|{k[3]}": v for k, v in runs_by_case.items()}, indent=2),
        encoding="utf-8",
    )
    print(f"Saved statistical summary ({len(agg_summaries)} cases x {repeats} repeats) to {out_dir}")
    return agg_summaries, out_dir


def main() -> None:
    parser = argparse.ArgumentParser(description="Run statistically rigorous in-network BI benchmarks.")
    parser.add_argument("--archetypes", nargs="+", default=["A", "B"])
    parser.add_argument("--levels", nargs="+", default=None)
    parser.add_argument("--concurrencies", nargs="+", type=int, default=[4])
    parser.add_argument("--open-loop-rates", nargs="+", type=float, default=None)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--duration", type=float, default=20.0)
    parser.add_argument("--min-queries", type=int, default=120)
    parser.add_argument("--warmup-sec", type=float, default=4.0)
    parser.add_argument("--scale", choices=list(SCALE_PRESETS), default="full")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--tag", default="suite")
    args = parser.parse_args()

    preset = SCALE_PRESETS[args.scale]
    cases: list[tuple[str, str, int, float | None]] = []
    for arch in args.archetypes:
        allowed = _levels_for_archetype(arch)
        lvls = [l for l in args.levels if l in allowed] if args.levels else allowed
        if args.open_loop_rates:
            for rate in args.open_loop_rates:
                for lvl in lvls:
                    cases.append((arch, lvl, 64, rate))
        else:
            for c in args.concurrencies:
                for lvl in lvls:
                    cases.append((arch, lvl, c, None))

    run_suite(
        cases=cases,
        repeats=args.repeats,
        duration=args.duration,
        min_queries=args.min_queries,
        warmup_sec=args.warmup_sec,
        num_days=preset.num_days,
        seed=args.seed,
        tag=args.tag,
    )


if __name__ == "__main__":
    main()
