"""In-network load worker executed inside bench-runner container (eliminating Windows-to-WSL2 NAT latency)."""

from __future__ import annotations

import argparse
import json
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import clickhouse_connect
import numpy as np
import trino

from benchmarks.config import CLICKHOUSE_CONFIG, DEFAULT_SEED, TRINO_CONFIG
from benchmarks.queries.archetypes import get_query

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
        client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
        _thread_local.ch_client = client
    res = client.query(sql)
    return len(res.result_rows)


def _fetch_ch_engine_metrics(run_tag: str) -> dict:
    try:
        client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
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
        r_bytes = np.array([r[2] for r in rows], dtype=np.float64)
        mem = np.array([r[3] for r in rows], dtype=np.float64)
        return {
            "engine_queries_logged": len(rows),
            "engine_p50_ms": round(float(np.percentile(durs, 50)), 2),
            "engine_p95_ms": round(float(np.percentile(durs, 95)), 2),
            "engine_p99_ms": round(float(np.percentile(durs, 99)), 2),
            "engine_read_rows_avg": round(float(np.mean(r_rows)), 1),
            "engine_read_mb_avg": round(float(np.mean(r_bytes)) / (1024 * 1024), 3),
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
                date_diff('millisecond', created, "end") AS total_ms,
                date_diff('millisecond', started, "end") AS exec_ms,
                date_diff('millisecond', created, started) AS queue_ms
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
        execs = np.array([r[1] for r in rows if r[1] is not None], dtype=np.float64)
        queues = np.array([r[2] for r in rows if r[2] is not None], dtype=np.float64)
        if len(durs) == 0:
            return {}
        return {
            "engine_queries_logged": len(durs),
            "engine_p50_ms": round(float(np.percentile(durs, 50)), 2),
            "engine_p95_ms": round(float(np.percentile(durs, 95)), 2),
            "engine_p99_ms": round(float(np.percentile(durs, 99)), 2),
            "engine_exec_p95_ms": round(float(np.percentile(execs, 95)), 2) if len(execs) else None,
            "engine_queue_p95_ms": round(float(np.percentile(queues, 95)), 2) if len(queues) else None,
        }
    except Exception:
        return {}


def run_single_window(
    archetype: str,
    level: str,
    concurrency: int,
    duration_sec: float,
    min_queries: int,
    warmup_sec: float,
    num_days: int,
    seed: int,
    open_loop_rate: float | None = None,
) -> dict:
    exec_fn = _exec_trino if level == "level1_trino" else _exec_ch

    # Time-based warmup across worker pool so connection pools and caches stabilize
    if warmup_sec > 0:
        w_end = time.perf_counter() + warmup_sec

        def _warm_worker(wid: int) -> None:
            wrng = random.Random(seed + 777 + wid)
            while time.perf_counter() < w_end:
                try:
                    exec_fn(get_query(archetype, level, wrng, num_days=num_days))
                except Exception:
                    pass

        with ThreadPoolExecutor(max_workers=min(concurrency, 16)) as wpool:
            for f in [wpool.submit(_warm_worker, i) for i in range(min(concurrency, 16))]:
                f.result()

    run_tag = f"bench_{archetype}_{level}_{uuid.uuid4().hex[:8]}"
    records: list[dict] = []
    lock = threading.Lock()
    completed_counter = [0]
    wall_t0 = time.perf_counter()
    end_time = wall_t0 + duration_sec

    if open_loop_rate is not None and open_loop_rate > 0:
        # Open-loop arrival process (Poisson inter-arrival times with target rate lambda_req)
        max_pool = max(concurrency, 96)
        arr_rng = random.Random(seed + 9999)

        def _one_req(req_id: int, scheduled_t: float) -> None:
            qrng = random.Random(seed + req_id)
            sql = f"/* {run_tag} */\n" + get_query(archetype, level, qrng, num_days=num_days)
            t_start = time.perf_counter()
            ok = True
            err = ""
            row_cnt = 0
            try:
                row_cnt = exec_fn(sql)
            except Exception as exc:
                ok = False
                err = str(exc)[:200]
            t_done = time.perf_counter()
            # Total response time includes client-side wait from scheduled arrival!
            total_ms = (t_done - scheduled_t) * 1000.0
            service_ms = (t_done - t_start) * 1000.0
            with lock:
                records.append(
                    {
                        "req_id": req_id,
                        "latency_ms": round(total_ms, 2),
                        "service_ms": round(service_ms, 2),
                        "queue_wait_ms": round(max(0.0, (t_start - scheduled_t) * 1000.0), 2),
                        "rows": row_cnt,
                        "ok": ok,
                        "error": err,
                    }
                )

        futures = []
        req_idx = 0
        next_t = time.perf_counter()
        with ThreadPoolExecutor(max_workers=max_pool) as pool:
            while time.perf_counter() < end_time:
                now = time.perf_counter()
                if now < next_t:
                    time.sleep(min(0.002, next_t - now))
                    continue
                futures.append(pool.submit(_one_req, req_idx, next_t))
                req_idx += 1
                next_t += arr_rng.expovariate(open_loop_rate)
            for f in futures:
                f.result()
    else:
        # Closed-loop concurrency model: keep running until BOTH duration_sec AND min_queries are satisfied
        def worker(worker_id: int) -> None:
            rng = random.Random(seed + worker_id * 1000)
            while True:
                now = time.perf_counter()
                with lock:
                    done_q = completed_counter[0]
                if now >= end_time and done_q >= min_queries:
                    break
                # Hard safety cap at 2.5x duration_sec so ultra-slow fault configs don't hang forever
                if now >= wall_t0 + max(duration_sec * 2.5, 45.0):
                    break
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
                    completed_counter[0] += 1
                    records.append(
                        {
                            "worker_id": worker_id,
                            "ts_rel_sec": round(t0 - wall_t0, 4),
                            "latency_ms": round(elapsed_ms, 2),
                            "rows": row_cnt,
                            "ok": ok,
                            "error": err,
                        }
                    )

        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [pool.submit(worker, i) for i in range(concurrency)]
            for f in futures:
                f.result()

    wall_elapsed = time.perf_counter() - wall_t0
    ok_lat = [r["latency_ms"] for r in records if r["ok"]]
    err_cnt = sum(1 for r in records if not r["ok"])
    if ok_lat:
        arr = np.array(ok_lat, dtype=np.float64)
        p50 = float(np.percentile(arr, 50))
        p95 = float(np.percentile(arr, 95))
        p99 = float(np.percentile(arr, 99))
        mean_ms = float(np.mean(arr))
        std_ms = float(np.std(arr))
    else:
        p50 = p95 = p99 = mean_ms = std_ms = -1.0

    eng = _fetch_trino_engine_metrics(run_tag) if level == "level1_trino" else _fetch_ch_engine_metrics(run_tag)
    summary = {
        "archetype": archetype,
        "level": level,
        "concurrency": concurrency,
        "open_loop_rate": open_loop_rate,
        "wall_sec": round(wall_elapsed, 3),
        "queries_ok": len(ok_lat),
        "queries_err": err_cnt,
        "qps": round(len(ok_lat) / max(wall_elapsed, 1e-6), 2),
        "client_mean_ms": round(mean_ms, 2),
        "client_std_ms": round(std_ms, 2),
        "client_p50_ms": round(p50, 2),
        "client_p95_ms": round(p95, 2),
        "client_p99_ms": round(p99, 2),
        **eng,
    }
    if open_loop_rate is not None and ok_lat:
        q_waits = [r.get("queue_wait_ms", 0.0) for r in records if r["ok"]]
        summary["queue_wait_p95_ms"] = round(float(np.percentile(q_waits, 95)), 2)
    return {"summary": summary, "raw_latencies_ms": ok_lat}


def main() -> None:
    parser = argparse.ArgumentParser(description="In-network single benchmark window worker.")
    parser.add_argument("--archetype", required=True)
    parser.add_argument("--level", required=True)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--duration", type=float, default=20.0)
    parser.add_argument("--min-queries", type=int, default=100)
    parser.add_argument("--warmup-sec", type=float, default=5.0)
    parser.add_argument("--num-days", type=int, default=30)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--open-loop-rate", type=float, default=None)
    parser.add_argument("--out-json", required=True)
    args = parser.parse_args()

    res = run_single_window(
        archetype=args.archetype,
        level=args.level,
        concurrency=args.concurrency,
        duration_sec=args.duration,
        min_queries=args.min_queries,
        warmup_sec=args.warmup_sec,
        num_days=args.num_days,
        seed=args.seed,
        open_loop_rate=args.open_loop_rate,
    )
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(res, f)
    print(json.dumps(res["summary"]))


if __name__ == "__main__":
    main()
