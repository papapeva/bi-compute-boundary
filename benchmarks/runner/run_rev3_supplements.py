"""Targeted empirical supplements for Rev 3 review fixes:
1. Key-changing CDC update (sc_id change) test on 2a ReplacingMergeTree(updated_at) ORDER BY (sc_id, shipment_id).
2. Direct empirical H2.1 SLA breach test on Archetype B without extrapolation (Trino c=72..96 vs CH c=160..320, 5 repeats).
3. Intermediate factorial selectivities s=50.0% (6 SCs) and s=75.0% (9 SCs) completing a 7x3 grid (4 repeats).
4. Extended C2 (c=16, 42s x 5 repeats) for high-sample p99 + exact COUNT(DISTINCT)/uniqExact C2_exact (c=4, 16) for W20.
"""

from __future__ import annotations

import json
import subprocess
import time
from datetime import datetime, timezone

import clickhouse_connect

from benchmarks.config import CLICKHOUSE_CONFIG, RESULTS_DIR
from benchmarks.runner.run_benchmark import run_suite


def _log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(f"[{ts} UTC] {msg}", flush=True)


def run_key_change_2a_test() -> dict:
    """Verify ReplacingMergeTree behavior when prefix sorting key sc_id changes (naive vs paired tombstone+insert)."""
    _log("Running 2a ReplacingMergeTree sorting-key prefix mutation test (sc_id migration)...")
    client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG, autogenerate_session_id=False)
    client.command("DROP TABLE IF EXISTS bench.shipment_keymove_test")
    client.command(
        """
        CREATE TABLE bench.shipment_keymove_test (
            shipment_id UInt64,
            sc_id UInt16,
            is_deleted UInt8 DEFAULT 0,
            total_weight_kg Float64,
            created_at DateTime64(3, 'UTC'),
            updated_at DateTime64(3, 'UTC')
        )
        ENGINE = ReplacingMergeTree(updated_at)
        PARTITION BY toYYYYMMDD(created_at)
        ORDER BY (sc_id, shipment_id)
        """
    )
    # Seed 100,000 shipments across 12 SCs
    client.command(
        """
        INSERT INTO bench.shipment_keymove_test
        SELECT
            number + 1 AS shipment_id,
            toUInt16((number % 12) + 1) AS sc_id,
            0 AS is_deleted,
            2.5 AS total_weight_kg,
            toDateTime64('2026-11-10 08:00:00', 3, 'UTC') AS created_at,
            toDateTime64('2026-11-10 08:00:00', 3, 'UTC') AS updated_at
        FROM numbers(100000)
        """
    )
    client.command("SYSTEM STOP MERGES bench.shipment_keymove_test")

    # Migrate 1,000 shipments originally at sc_id = 1 (number % 12 == 0 -> shipment_id = 1, 13, ..., 11989) to sc_id = 2
    # Case A: Naive upsert (only inserting new row (sc_id=2, shipment_id) with newer updated_at)
    client.command(
        """
        INSERT INTO bench.shipment_keymove_test
        SELECT
            src.shipment_id,
            toUInt16(2) AS new_sc_id,
            0 AS is_deleted,
            src.total_weight_kg,
            src.created_at,
            src.updated_at + INTERVAL 30 SECOND AS updated_at
        FROM bench.shipment_keymove_test AS src FINAL
        WHERE src.sc_id = 1 AND src.shipment_id <= 12000
        """
    )
    naive_total, naive_distinct, naive_sc1, naive_sc2 = client.query(
        """
        SELECT
            count() AS rows_after_final,
            uniqExact(shipment_id) AS distinct_ids,
            countIf(sc_id = 1) AS sc1_cnt,
            countIf(sc_id = 2) AS sc2_cnt
        FROM bench.shipment_keymove_test FINAL
        WHERE is_deleted = 0
        """
    ).result_rows[0]

    # Case B: Paired CDC retraction tombstone on old key (sc_id=1, is_deleted=1, ver=t+30s)
    client.command(
        """
        INSERT INTO bench.shipment_keymove_test
        SELECT
            src.shipment_id,
            toUInt16(1) AS old_sc_id,
            1 AS is_deleted,
            src.total_weight_kg,
            src.created_at,
            toDateTime64('2026-11-10 08:00:30', 3, 'UTC') AS updated_at
        FROM bench.shipment_keymove_test AS src FINAL
        WHERE src.sc_id = 1 AND src.is_deleted = 0 AND src.shipment_id <= 12000
        """
    )
    paired_total, paired_distinct, paired_sc1, paired_sc2 = client.query(
        """
        SELECT
            count() AS rows_after_final,
            uniqExact(shipment_id) AS distinct_ids,
            countIf(sc_id = 1) AS sc1_cnt,
            countIf(sc_id = 2) AS sc2_cnt
        FROM bench.shipment_keymove_test FINAL
        WHERE is_deleted = 0
        """
    ).result_rows[0]

    client.command("DROP TABLE IF EXISTS bench.shipment_keymove_test")
    payload = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "initial_rows": 100_000,
        "migrated_shipments_sc1_to_sc2": 1_000,
        "naive_upsert_without_old_key_tombstone": {
            "rows_with_final_and_not_deleted": int(naive_total),
            "distinct_shipments": int(naive_distinct),
            "delta_rows_error": int(naive_total) - 100_000,
            "sc1_rows": int(naive_sc1),
            "sc2_rows": int(naive_sc2),
        },
        "paired_cdc_old_key_tombstone_plus_new_key": {
            "rows_with_final_and_not_deleted": int(paired_total),
            "distinct_shipments": int(paired_distinct),
            "delta_rows_error": int(paired_total) - 100_000,
            "sc1_rows": int(paired_sc1),
            "sc2_rows": int(paired_sc2),
        },
    }
    out_file = RESULTS_DIR / "key_change_2a_verification.json"
    out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    _log(f"Saved {out_file.name}: {json.dumps(payload)}")
    return payload


def main() -> None:
    t0 = time.perf_counter()

    # 1. Key-changing 2a test
    run_key_change_2a_test()

    # 2. Reset and clean sorted reload (reusing .staging/full Parquet files)
    _log("Resetting schemas and reloading clean sorted 15M dataset from .staging/full...")
    subprocess.run(
        [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.init_schema", "--reset"],
        check=True,
    )
    subprocess.run(
        [r".\.venv\Scripts\python.exe", "-m", "benchmarks.etl.generate_and_load", "--scale", "full", "--reuse-staging"],
        check=True,
    )

    # 3. Direct H2.1 SLA breach without extrapolation (5 repeats each!)
    _log("Running direct H2.1 scaling check: Trino c=72,80,88,96 & ClickHouse L2 c=160,192,224,256,320 (5 repeats)...")
    cases_h21 = [("B", "level1_trino", c, None) for c in (72, 80, 88, 96)]
    cases_h21.extend([("B", "level2_ch", c, None) for c in (160, 192, 224, 256, 320)])
    run_suite(
        cases=cases_h21,
        repeats=5,
        duration=11.0,
        min_queries=80,
        warmup_sec=3.0,
        num_days=30,
        seed=275,
        tag="rev2_B_h21_direct_r5",
    )

    # 4. Intermediate Factorial selectivities s5000 (50%) and s7500 (75%) x 4 repeats
    _log("Running intermediate factorial selectivities s=50.0% and s=75.0% (L2 vs L3, c=16, 4 repeats)...")
    cases_f_mid = [
        (f"F_{s}_{g}", lvl, 16, None)
        for s in ("s5000", "s7500")
        for g in ("add", "uniq", "quant")
        for lvl in ("level2_ch", "level3_ch_agg")
    ]
    run_suite(
        cases=cases_f_mid,
        repeats=4,
        duration=12.0,
        min_queries=70,
        warmup_sec=2.5,
        num_days=30,
        seed=455,
        tag="rev2_factorial_mid_r4",
    )

    # 5. Extended C2 (c=16, 40s x 5 repeats) for high-sample p99
    _log("Running extended C2 (c=16, 40s x 5 repeats) for stable p99 estimation...")
    cases_c2_long = [("C2", lvl, 16, None) for lvl in ("level1_trino", "level2_ch", "level3_ch_agg")]
    run_suite(
        cases=cases_c2_long,
        repeats=5,
        duration=40.0,
        min_queries=180,
        warmup_sec=3.0,
        num_days=30,
        seed=355,
        tag="rev2_C2_long_r5",
    )

    # 6. Authentic C2_exact (COUNT(DISTINCT shipment_id) vs uniqExact(shipment_id)) at c=4 and c=16 for W20 (eps_max=0)
    _log("Running authentic C2_exact (c=4 and c=16, 5 repeats) for W20 zero-tolerance distinct count...")
    cases_c2_exact = [("C2_exact", lvl, c, None) for c in (4, 16) for lvl in ("level1_trino", "level2_ch")]
    run_suite(
        cases=cases_c2_exact,
        repeats=5,
        duration=16.0,
        min_queries=50,
        warmup_sec=3.0,
        num_days=30,
        seed=377,
        tag="rev2_C2_exact_r5",
    )

    _log(f"All Rev 3 supplement experiments completed in {(time.perf_counter() - t0)/60.0:.2f} min!")


if __name__ == "__main__":
    main()
