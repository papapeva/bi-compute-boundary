"""Concurrent BI benchmark runner measuring client & server-side latency, QPS, and container resources."""

from __future__ import annotations

import argparse
import csv
import json
import random
import re
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import clickhouse_connect
import numpy as np
import trino

from benchmarks.config import CLICKHOUSE_CONFIG, DEFAULT_SEED, RESULTS_DIR, SCALE_PRESETS, TRINO_CONFIG
from benchmarks.queries.archetypes import get_query

ARCHETYPE_LEVELS: dict[str, list[str]] = {
    "A": ["level1_trino", "level2_ch"],
    "B": ["level1_trino", "level2_ch"],
    "C": ["level1_trino", "level2_ch", "level3_ch_agg"],
    "D": ["level1_trino", "level2_ch"],
}

_thread_local = threading.local()


def _exec_trino(sql: str) -> int:
    conn = getattr(_thread_local, "trino_conn", None)
    if conn is None:
        conn = trino.dbapi.connect(**TRINO_CONFIG)
        _thread_local.trino_conn = conn
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    return len(rows)


def _exec_ch(sql: str) -> int:
    client = getattr(_thread_local, "ch_client", None)
    if client is None:
        client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
        _thread_local.ch_client = client
    res = client.query(sql)
    return len(res.result_rows)


def _parse_pct(val: str) -> float | None:
    m = re.search(r"([\d.]+)\s*%", val)
    return float(m.group(1)) if m else None


def _sample_docker_stats(stop_event: threading.Event, samples: list[dict], archetype: str, level: str) -> None:
    while not stop_event.is_set():
        try:
            proc = subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
                    "bench-trino",
                    "bench-clickhouse",
                ],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if proc.returncode == 0:
                ts = datetime.now(timezone.utc).isoformat()
                for line in proc.stdout.strip().splitlines():
                    parts = line.split("|")
                    if len(parts) == 3:
                        samples.append(
                            {
                                "ts": ts,
                                "archetype": archetype,
                                "level": level,
                                "container": parts[0],
                                "cpu_pct": _parse_pct(parts[1]),
                                "mem_raw": parts[2].strip(),
                            }
                        )
        except Exception:
            pass
        stop_event.wait(2.0)


def _fetch_ch_engine_metrics(run_tag: str) -> dict:
    try:
        client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
        client.command("SYSTEM FLUSH LOGS")
        rows = client.query(
            f"""
            SELECT
                query_duration_ms,
                read_rows,
                read_bytes,
                memory_usage
            FROM system.query_log
            WHERE type = 'QueryFinish'
              AND position(query, '{run_tag}') > 0
              AND position(query, 'system.query_log') = 0
            """
        ).result_rows
        if not rows:
            return {}
        durs = np.array([r[0] for r in rows], dtype=np.float64)
        r_rows = np.array([r[1] for r in rows], dtype=np.float64)
        mem = np.array([r[3] for r in rows], dtype=np.float64)
        return {
            "engine_queries_logged": len(rows),
            "engine_p50_ms": round(float(np.percentile(durs, 50)), 2),
            "engine_p95_ms": round(float(np.percentile(durs, 95)), 2),
            "engine_read_rows_avg": round(float(np.mean(r_rows)), 1),
            "engine_mem_peak_mb": round(float(np.max(mem)) / (1024 * 1024), 2),
        }
    except Exception:
        return {}


def _fetch_trino_engine_metrics(run_tag: str) -> dict:
    try:
        conn = trino.dbapi.connect(**TRINO_CONFIG)
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT
                date_diff('millisecond', started, "end") AS exec_ms
            FROM system.runtime.queries
            WHERE state = 'FINISHED'
              AND strpos(query, '{run_tag}') > 0
              AND strpos(query, 'system.runtime.queries') = 0
            """
        )
        rows = cur.fetchall()
        if not rows:
            return {}
        durs = np.array([r[0] for r in rows if r[0] is not None], dtype=np.float64)
        if len(durs) == 0:
            return {}
        return {
            "engine_queries_logged": len(durs),
            "engine_p50_ms": round(float(np.percentile(durs, 50)), 2),
            "engine_p95_ms": round(float(np.percentile(durs, 95)), 2),
        }
    except Exception:
        return {}


def _summarize_stats(samples: list[dict], container_name: str) -> dict:
    cpus = [s["cpu_pct"] for s in samples if s["container"] == container_name and s["cpu_pct"] is not None]
    mems = [s["mem_raw"] for s in samples if s["container"] == container_name]
    if not cpus:
        return {}
    return {
        f"{container_name}_cpu_avg_pct": round(float(np.mean(cpus)), 2),
        f"{container_name}_cpu_max_pct": round(float(np.max(cpus)), 2),
        f"{container_name}_mem_last": mems[-1] if mems else None,
    }


def run_case(
    archetype: str,
    level: str,
    concurrency: int,
    duration_sec: int,
    warmup_queries: int,
    num_days: int,
    seed: int,
) -> tuple[dict, list[dict], list[dict]]:
    if level not in ARCHETYPE_LEVELS[archetype]:
        raise ValueError(f"Level {level} is not applicable for archetype {archetype}")

    exec_fn = _exec_trino if level == "level1_trino" else _exec_ch
    warmup_rng = random.Random(seed)

    for _ in range(warmup_queries):
        sql = get_query(archetype, level, warmup_rng, num_days=num_days)
        try:
            exec_fn(sql)
        except Exception:
            pass

    run_tag = f"bench_run_{archetype}_{level}_{uuid.uuid4().hex[:8]}"
    records: list[dict] = []
    lock = threading.Lock()
    end_time = time.perf_counter() + duration_sec

    def worker(worker_id: int) -> None:
        rng = random.Random(seed + worker_id * 1000)
        while time.perf_counter() < end_time:
            sql = f"/* {run_tag} */\n" + get_query(archetype, level, rng, num_days=num_days)
            t0 = time.perf_counter()
            ok = True
            err = ""
            row_cnt = 0
            try:
                row_cnt = exec_fn(sql)
            except Exception as exc:
                ok = False
                err = str(exc)[:200]
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            with lock:
                records.append(
                    {
                        "archetype": archetype,
                        "level": level,
                        "worker_id": worker_id,
                        "latency_ms": round(elapsed_ms, 2),
                        "rows": row_cnt,
                        "ok": ok,
                        "error": err,
                    }
                )

    stop_stats = threading.Event()
    stats_samples: list[dict] = []
    stats_thread = threading.Thread(
        target=_sample_docker_stats,
        args=(stop_stats, stats_samples, archetype, level),
        daemon=True,
    )
    stats_thread.start()

    wall_t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker, i) for i in range(concurrency)]
        for f in futures:
            f.result()
    wall_elapsed = time.perf_counter() - wall_t0

    stop_stats.set()
    stats_thread.join(timeout=3)

    ok_lat = [r["latency_ms"] for r in records if r["ok"]]
    err_cnt = sum(1 for r in records if not r["ok"])
    if ok_lat:
        arr = np.array(ok_lat, dtype=np.float64)
        p50 = float(np.percentile(arr, 50))
        p95 = float(np.percentile(arr, 95))
        p99 = float(np.percentile(arr, 99))
        avg = float(np.mean(arr))
    else:
        p50 = p95 = p99 = avg = 0.0

    engine_metrics = (
        _fetch_trino_engine_metrics(run_tag)
        if level == "level1_trino"
        else _fetch_ch_engine_metrics(run_tag)
    )

    summary = {
        "archetype": archetype,
        "level": level,
        "concurrency": concurrency,
        "duration_target_sec": duration_sec,
        "wall_elapsed_sec": round(wall_elapsed, 2),
        "total_queries": len(records),
        "ok_queries": len(ok_lat),
        "error_queries": err_cnt,
        "qps": round(len(ok_lat) / wall_elapsed, 2) if wall_elapsed > 0 else 0.0,
        "client_p50_ms": round(p50, 2),
        "client_p95_ms": round(p95, 2),
        "client_p99_ms": round(p99, 2),
        "client_avg_ms": round(avg, 2),
        **engine_metrics,
        **_summarize_stats(stats_samples, "bench-trino"),
        **_summarize_stats(stats_samples, "bench-clickhouse"),
    }
    return summary, records, stats_samples


def main() -> None:
    parser = argparse.ArgumentParser(description="Run BI compute boundary benchmarks.")
    parser.add_argument("--archetypes", nargs="+", default=["A", "B", "C", "D"], choices=["A", "B", "C", "D"])
    parser.add_argument("--levels", nargs="+", default=["level1_trino", "level2_ch", "level3_ch_agg"])
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--duration", type=int, default=15, help="Duration per (archetype, level) in seconds.")
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--scale", choices=list(SCALE_PRESETS), default="smoke")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    args = parser.parse_args()

    num_days = SCALE_PRESETS[args.scale].num_days
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"_{args.scale}_c{args.concurrency}"
    out_dir = RESULTS_DIR / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    summaries: list[dict] = []
    all_records: list[dict] = []
    all_stats: list[dict] = []

    for arch in args.archetypes:
        for lvl in args.levels:
            if lvl not in ARCHETYPE_LEVELS[arch]:
                continue
            print(f"Running Archetype {arch} on {lvl} (concurrency={args.concurrency}, duration={args.duration}s)...")
            summary, recs, stats = run_case(
                archetype=arch,
                level=lvl,
                concurrency=args.concurrency,
                duration_sec=args.duration,
                warmup_queries=args.warmup,
                num_days=num_days,
                seed=args.seed,
            )
            summaries.append(summary)
            all_records.extend(recs)
            all_stats.extend(stats)
            eng_p50 = summary.get("engine_p50_ms", "-")
            print(
                f"  -> QPS={summary['qps']}, client_p50={summary['client_p50_ms']}ms, "
                f"engine_p50={eng_p50}ms, client_p95={summary['client_p95_ms']}ms, err={summary['error_queries']}"
            )

    (out_dir / "summary.json").write_text(json.dumps(summaries, indent=2), encoding="utf-8")
    if all_records:
        with (out_dir / "latencies.csv").open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(all_records[0].keys()))
            writer.writeheader()
            writer.writerows(all_records)
    if all_stats:
        with (out_dir / "docker_stats.csv").open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(all_stats[0].keys()))
            writer.writeheader()
            writer.writerows(all_stats)

    print(f"\nBenchmark results saved to {out_dir}")


if __name__ == "__main__":
    main()
