"""Diagnose client-side transport overhead (SELECT 1) across TCP_NODELAY, host proxy, and native ClickHouse."""

from __future__ import annotations

import json
import socket
import subprocess
import time
from datetime import datetime, timezone

import clickhouse_connect
import numpy as np
import requests
import trino
import urllib3.connection

from benchmarks.config import RESULTS_DIR


def _measure(fn, n: int = 40) -> dict:
    for _ in range(3):
        fn()
    durs = []
    for _ in range(n):
        t0 = time.perf_counter()
        fn()
        durs.append((time.perf_counter() - t0) * 1000.0)
    arr = np.array(durs, dtype=np.float64)
    return {
        "n": n,
        "p50_ms": round(float(np.percentile(arr, 50)), 2),
        "p95_ms": round(float(np.percentile(arr, 95)), 2),
        "mean_ms": round(float(np.mean(arr)), 2),
        "min_ms": round(float(np.min(arr)), 2),
    }


def main() -> None:
    report: dict = {"timestamp_utc": datetime.now(timezone.utc).isoformat()}

    # 1. Baseline without explicit TCP_NODELAY (default urllib3 on Windows -> Docker Desktop port proxy)
    ch_default = clickhouse_connect.get_client(
        host="127.0.0.1",
        port=8123,
        username="bench",
        password="bench_password",
        database="bench",
        autogenerate_session_id=False,
    )
    report["host_ch_http_default"] = _measure(lambda: ch_default.query("SELECT 1"))

    tr_default = trino.dbapi.connect(host="127.0.0.1", port=8080, user="bench", catalog="iceberg", schema="bench")
    def _tr_def():
        cur = tr_default.cursor()
        cur.execute("SELECT 1")
        cur.fetchall()
    report["host_trino_http_default"] = _measure(_tr_def, n=25)

    # 2. Enable TCP_NODELAY globally on urllib3 HTTPConnection
    orig_opts = list(urllib3.connection.HTTPConnection.default_socket_options)
    if (socket.IPPROTO_TCP, socket.TCP_NODELAY, 1) not in orig_opts:
        urllib3.connection.HTTPConnection.default_socket_options = orig_opts + [
            (socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        ]

    ch_nodelay = clickhouse_connect.get_client(
        host="127.0.0.1",
        port=8123,
        username="bench",
        password="bench_password",
        database="bench",
        autogenerate_session_id=False,
    )
    report["host_ch_http_tcp_nodelay"] = _measure(lambda: ch_nodelay.query("SELECT 1"))

    tr_nodelay = trino.dbapi.connect(host="127.0.0.1", port=8080, user="bench", catalog="iceberg", schema="bench")
    def _tr_nd():
        cur = tr_nodelay.cursor()
        cur.execute("SELECT 1")
        cur.fetchall()
    report["host_trino_http_tcp_nodelay"] = _measure(_tr_nd, n=25)

    # 3. Inside Docker network (bypassing Windows->WSL2 Docker Desktop userland NAT proxy)
    in_docker_py = (
        "import urllib.request, time, json; "
        "opener = urllib.request.build_opener(); "
        "d=[]; "
        "[opener.open('http://bench:bench_password@clickhouse:8123/?query=SELECT+1').read() for _ in range(3)]; "
        "[(t:=time.perf_counter(), opener.open('http://bench:bench_password@clickhouse:8123/?query=SELECT+1').read(), d.append((time.perf_counter()-t)*1000)) for _ in range(30)]; "
        "d.sort(); print(json.dumps({'p50_ms': round(d[15],2), 'p95_ms': round(d[28],2), 'min_ms': round(d[0],2)}))"
    )
    proc = subprocess.run(
        ["docker", "exec", "bench-clickhouse", "clickhouse-benchmark", "-i", "40", "--query", "SELECT 1"],
        capture_output=True,
        text=True,
    )
    report["inside_container_ch_native_tail"] = "\n".join((proc.stdout + "\n" + proc.stderr).strip().splitlines()[-8:])

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "client_overhead_diagnosis.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
