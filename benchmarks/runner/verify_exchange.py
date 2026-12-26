"""Quick atomic EXCHANGE TABLES concurrent reader verification."""

import json
import threading
import time
import clickhouse_connect
from benchmarks.config import CLICKHOUSE_CONFIG, RESULTS_DIR

ch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
ch.command("DROP TABLE IF EXISTS bench.cross_test_active")
ch.command("DROP TABLE IF EXISTS bench.cross_test_next")
ch.command(
    "CREATE TABLE bench.cross_test_active (id UInt64, dt Date, val UInt32) "
    "ENGINE = MergeTree PARTITION BY toYYYYMMDD(dt) ORDER BY id"
)
ch.command("CREATE TABLE bench.cross_test_next AS bench.cross_test_active")
ch.command(
    "INSERT INTO bench.cross_test_active "
    "SELECT number, if(number < 50000, toDate('2026-11-05'), toDate('2026-11-06')), 1 FROM numbers(100000)"
)

stop_ev = threading.Event()
reads: list[int] = []


def poller() -> None:
    pch = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
    while not stop_ev.is_set():
        try:
            reads.append(int(pch.query("SELECT count() FROM bench.cross_test_active").result_rows[0][0]))
        except Exception:
            pass


t = threading.Thread(target=poller, daemon=True)
t.start()
for c in range(12):
    split = 40000 if c % 2 == 0 else 50000
    ch.command("TRUNCATE TABLE bench.cross_test_next")
    ch.command(
        f"INSERT INTO bench.cross_test_next "
        f"SELECT number, if(number < {split}, toDate('2026-11-05'), toDate('2026-11-06')), 1 FROM numbers(100000)"
    )
    ch.command("EXCHANGE TABLES bench.cross_test_active AND bench.cross_test_next")
    time.sleep(0.015)

stop_ev.set()
t.join(timeout=2)
ch.command("DROP TABLE IF EXISTS bench.cross_test_active")
ch.command("DROP TABLE IF EXISTS bench.cross_test_next")

anoms = [x for x in reads if x != 100000]
p = RESULTS_DIR / "contention_and_cross_partition.json"
data = json.loads(p.read_text(encoding="utf-8"))
data["cross_partition_mu_cross_1"]["atomic_exchange_tables"] = {
    "total_concurrent_reads": len(reads),
    "anomalous_reads_count": len(anoms),
    "anomaly_rate_pct": round(len(anoms) / max(len(reads), 1) * 100.0, 2),
    "observed_min_rows": min(reads) if reads else None,
    "observed_max_rows": max(reads) if reads else None,
}
p.write_text(json.dumps(data, indent=2), encoding="utf-8")
print(json.dumps(data["cross_partition_mu_cross_1"], indent=2))
