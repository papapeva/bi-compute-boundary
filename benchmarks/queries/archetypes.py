"""SQL scenarios for BI Archetypes A, B, C, D across Levels 1, 2, and 3."""

from __future__ import annotations

import random


def get_query(archetype: str, level: str, rng: random.Random, num_days: int = 7) -> str:
    """Return an engine-specific SQL query for the given archetype and level.

    Levels:
      - level1_trino: Lakehouse on-the-fly (Trino + Iceberg)
      - level2_ch: Columnar mart on-the-fly (ClickHouse MergeTree / ReplacingMergeTree)
      - level3_ch_agg: Pre-aggregated OLAP layer (ClickHouse AggregatingMergeTree)
    """
    sc_id = rng.randint(1, 12)
    zone_id = rng.randint(1, 24)
    day_offset = rng.randint(0, max(0, num_days - 1))

    if archetype == "A":
        # Archetype A: Ad-hoc / claims reconciliation with JOIN to dim_pvz
        if level == "level1_trino":
            return f"""
                SELECT
                    p.city_name,
                    p.pvz_type,
                    m.flow_type,
                    COUNT(*) AS scans_cnt,
                    COUNT(DISTINCT m.shipment_id) AS shipments_cnt,
                    ROUND(SUM(m.weight_kg), 2) AS total_weight
                FROM iceberg.bench.cargo_movements m
                JOIN iceberg.bench.dim_pvz p ON m.pvz_id = p.pvz_id
                WHERE m.sc_id = {sc_id}
                  AND m.event_date = DATE '2026-11-01' + INTERVAL '{day_offset}' DAY
                  AND p.is_active = true
                GROUP BY p.city_name, p.pvz_type, m.flow_type
                ORDER BY scans_cnt DESC
                LIMIT 20
            """
        if level == "level2_ch":
            return f"""
                SELECT
                    p.city_name,
                    p.pvz_type,
                    m.flow_type,
                    count() AS scans_cnt,
                    uniqExact(m.shipment_id) AS shipments_cnt,
                    round(sum(m.weight_kg), 2) AS total_weight
                FROM bench.cargo_movements m
                INNER JOIN bench.dim_pvz p ON m.pvz_id = p.pvz_id
                WHERE m.sc_id = {sc_id}
                  AND m.event_date = toDate('2026-11-01') + {day_offset}
                  AND p.is_active = 1
                GROUP BY p.city_name, p.pvz_type, m.flow_type
                ORDER BY scans_cnt DESC
                LIMIT 20
            """

    elif archetype == "B":
        # Archetype B: Operational SC manager mart (zone load & forward/return split by shift)
        if level == "level1_trino":
            return f"""
                SELECT
                    zone_id,
                    shift_id,
                    SUM(CASE WHEN flow_type = 'forward' THEN 1 ELSE 0 END) AS forward_scans,
                    SUM(CASE WHEN flow_type = 'return' THEN 1 ELSE 0 END) AS return_scans,
                    APPROX_PERCENTILE(lead_time_sec, 0.95) AS p95_lead_time
                FROM iceberg.bench.cargo_movements
                WHERE sc_id = {sc_id}
                  AND event_date BETWEEN DATE '2026-11-01' AND DATE '2026-11-01' + INTERVAL '{min(3, max(1, num_days - 1))}' DAY
                GROUP BY zone_id, shift_id
                ORDER BY zone_id, shift_id
            """
        if level == "level2_ch":
            return f"""
                SELECT
                    zone_id,
                    shift_id,
                    countIf(flow_type = 'forward') AS forward_scans,
                    countIf(flow_type = 'return') AS return_scans,
                    quantile(0.95)(lead_time_sec) AS p95_lead_time
                FROM bench.cargo_movements
                WHERE sc_id = {sc_id}
                  AND event_date BETWEEN toDate('2026-11-01') AND toDate('2026-11-01') + {min(3, max(1, num_days - 1))}
                GROUP BY zone_id, shift_id
                ORDER BY zone_id, shift_id
            """

    elif archetype == "C":
        # Archetype C: High-QPS executive dashboard on fixed grid (date x sc x zone x shift x flow)
        if level == "level1_trino":
            return f"""
                SELECT
                    event_date,
                    sc_id,
                    zone_id,
                    flow_type,
                    COUNT(*) AS events_cnt,
                    COUNT(DISTINCT shipment_id) AS unique_shipments,
                    APPROX_PERCENTILE(lead_time_sec, 0.95) AS p95_lead_time,
                    ROUND(SUM(weight_kg), 2) AS total_weight
                FROM iceberg.bench.cargo_movements
                WHERE sc_id = {sc_id}
                  AND zone_id = {zone_id}
                GROUP BY event_date, sc_id, zone_id, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level2_ch":
            return f"""
                SELECT
                    event_date,
                    sc_id,
                    zone_id,
                    flow_type,
                    count() AS events_cnt,
                    uniqExact(shipment_id) AS unique_shipments,
                    quantile(0.95)(lead_time_sec) AS p95_lead_time,
                    round(sum(weight_kg), 2) AS total_weight
                FROM bench.cargo_movements
                WHERE sc_id = {sc_id}
                  AND zone_id = {zone_id}
                GROUP BY event_date, sc_id, zone_id, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level3_ch_agg":
            return f"""
                SELECT
                    event_date,
                    sc_id,
                    zone_id,
                    flow_type,
                    countMerge(events_cnt) AS events_cnt,
                    uniqExactMerge(unique_shipments) AS unique_shipments,
                    quantilesMerge(0.5, 0.95)(lead_time_quantiles)[2] AS p95_lead_time,
                    round(sumMerge(total_weight_kg), 2) AS total_weight
                FROM bench.agg_daily_sc_zone
                WHERE sc_id = {sc_id}
                  AND zone_id = {zone_id}
                GROUP BY event_date, sc_id, zone_id, flow_type
                ORDER BY event_date, flow_type
            """

    elif archetype == "D":
        # Archetype D: Mutable shipment_state stress mart
        if level == "level1_trino":
            return f"""
                SELECT
                    current_status,
                    flow_type,
                    COUNT(*) AS shipments_cnt,
                    SUM(CASE WHEN is_misrouted THEN 1 ELSE 0 END) AS misrouted_cnt,
                    SUM(CASE WHEN is_lost THEN 1 ELSE 0 END) AS lost_cnt,
                    ROUND(SUM(total_weight_kg), 2) AS total_weight
                FROM iceberg.bench.shipment_state
                WHERE sc_id = {sc_id}
                GROUP BY current_status, flow_type
                ORDER BY shipments_cnt DESC
            """
        if level == "level2_ch":
            return f"""
                SELECT
                    current_status,
                    flow_type,
                    count() AS shipments_cnt,
                    sum(is_misrouted) AS misrouted_cnt,
                    sum(is_lost) AS lost_cnt,
                    round(sum(total_weight_kg), 2) AS total_weight
                FROM bench.shipment_state FINAL
                WHERE sc_id = {sc_id}
                GROUP BY current_status, flow_type
                ORDER BY shipments_cnt DESC
            """

    raise ValueError(f"Unsupported combination: archetype={archetype}, level={level}")
