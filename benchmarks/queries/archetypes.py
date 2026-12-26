"""SQL scenarios for BI Archetypes A, B, C, D and 2D Factorial Grid across Levels 1, 2, and 3."""

from __future__ import annotations

import random

SELECTIVITY_WHERE = {
    "s0035": lambda sc_id, zone_id, engine: f"sc_id = {sc_id} AND zone_id = {zone_id}",
    "s0208": lambda sc_id, zone_id, engine: f"sc_id = {sc_id} AND zone_id BETWEEN 1 AND 6",
    "s0833": lambda sc_id, zone_id, engine: f"sc_id = {sc_id}",
    "s3333": lambda sc_id, zone_id, engine: "sc_id BETWEEN 1 AND 4",
    "s5000": lambda sc_id, zone_id, engine: "sc_id BETWEEN 1 AND 6",
    "s7500": lambda sc_id, zone_id, engine: "sc_id BETWEEN 1 AND 9",
    "s1000": lambda sc_id, zone_id, engine: "1 = 1",
}


def get_query(archetype: str, level: str, rng: random.Random, num_days: int = 30) -> str:
    """Return an engine-specific SQL query for the given archetype and level."""
    sc_id = rng.randint(1, 12)
    zone_id = rng.randint(1, 24)
    day_offset = rng.randint(0, max(0, num_days - 1))

    # 2D Factorial Grid: F_<s0035|s0208|s0833|s3333|s1000>_<add|uniq|quant>
    if archetype.startswith("F_"):
        _, sel_key, agg_key = archetype.split("_")
        where_clause = SELECTIVITY_WHERE[sel_key](sc_id, zone_id, level)
        where_sql = "" if sel_key == "s1000" else f"WHERE {where_clause}"

        if level == "level1_trino":
            if agg_key == "add":
                proj = "COUNT(*) AS events_cnt, ROUND(SUM(weight_kg), 2) AS total_weight"
            elif agg_key == "uniq":
                proj = "APPROX_DISTINCT(shipment_id) AS unique_shipments"
            elif agg_key == "quant":
                proj = "APPROX_PERCENTILE(lead_time_sec, 0.95) AS p95_lead_time"
            else:
                raise ValueError(agg_key)
            return f"""
                SELECT event_date, flow_type, {proj}
                FROM iceberg.bench.cargo_movements
                {where_sql}
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level2_ch":
            if agg_key == "add":
                proj = "count() AS events_cnt, round(sum(weight_kg), 2) AS total_weight"
            elif agg_key == "uniq":
                proj = "uniq(shipment_id) AS unique_shipments"
            elif agg_key == "quant":
                proj = "quantile(0.95)(lead_time_sec) AS p95_lead_time"
            else:
                raise ValueError(agg_key)
            return f"""
                SELECT event_date, flow_type, {proj}
                FROM bench.cargo_movements
                {where_sql}
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level3_ch_agg":
            if agg_key == "add":
                proj = "countMerge(events_cnt) AS events_cnt, round(sumMerge(total_weight_kg), 2) AS total_weight"
            elif agg_key == "uniq":
                proj = "uniqMerge(unique_shipments) AS unique_shipments"
            elif agg_key == "quant":
                proj = "quantilesMerge(0.5, 0.95)(lead_time_quantiles)[2] AS p95_lead_time"
            else:
                raise ValueError(agg_key)
            return f"""
                SELECT event_date, flow_type, {proj}
                FROM bench.agg_daily_sc_zone
                {where_sql}
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """

    if archetype == "A":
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
        if level == "level1_trino":
            return f"""
                SELECT
                    event_date, sc_id, zone_id, flow_type,
                    COUNT(*) AS events_cnt,
                    COUNT(DISTINCT shipment_id) AS unique_shipments,
                    APPROX_PERCENTILE(lead_time_sec, 0.95) AS p95_lead_time,
                    ROUND(SUM(weight_kg), 2) AS total_weight
                FROM iceberg.bench.cargo_movements
                WHERE sc_id = {sc_id} AND zone_id = {zone_id}
                GROUP BY event_date, sc_id, zone_id, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level2_ch":
            return f"""
                SELECT
                    event_date, sc_id, zone_id, flow_type,
                    count() AS events_cnt,
                    uniqExact(shipment_id) AS unique_shipments,
                    quantile(0.95)(lead_time_sec) AS p95_lead_time,
                    round(sum(weight_kg), 2) AS total_weight
                FROM bench.cargo_movements
                WHERE sc_id = {sc_id} AND zone_id = {zone_id}
                GROUP BY event_date, sc_id, zone_id, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level3_ch_agg":
            return f"""
                SELECT
                    event_date, sc_id, zone_id, flow_type,
                    countMerge(events_cnt) AS events_cnt,
                    uniqMerge(unique_shipments) AS unique_shipments,
                    quantilesMerge(0.5, 0.95)(lead_time_quantiles)[2] AS p95_lead_time,
                    round(sumMerge(total_weight_kg), 2) AS total_weight
                FROM bench.agg_daily_sc_zone
                WHERE sc_id = {sc_id} AND zone_id = {zone_id}
                GROUP BY event_date, sc_id, zone_id, flow_type
                ORDER BY event_date, flow_type
            """

    elif archetype == "C2":
        if level == "level1_trino":
            return """
                SELECT event_date, flow_type,
                    COUNT(*) AS events_cnt,
                    APPROX_DISTINCT(shipment_id) AS unique_shipments,
                    ROUND(SUM(weight_kg), 2) AS total_weight
                FROM iceberg.bench.cargo_movements
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level2_ch":
            return """
                SELECT event_date, flow_type,
                    count() AS events_cnt,
                    uniq(shipment_id) AS unique_shipments,
                    round(sum(weight_kg), 2) AS total_weight
                FROM bench.cargo_movements
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level3_ch_agg":
            return """
                SELECT event_date, flow_type,
                    countMerge(events_cnt) AS events_cnt,
                    uniqMerge(unique_shipments) AS unique_shipments,
                    round(sumMerge(total_weight_kg), 2) AS total_weight
                FROM bench.agg_daily_sc_zone
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """

    elif archetype == "C2_exact":
        if level == "level1_trino":
            return """
                SELECT event_date, flow_type,
                    COUNT(*) AS events_cnt,
                    COUNT(DISTINCT shipment_id) AS unique_shipments,
                    ROUND(SUM(weight_kg), 2) AS total_weight
                FROM iceberg.bench.cargo_movements
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level2_ch":
            return """
                SELECT event_date, flow_type,
                    count() AS events_cnt,
                    uniqExact(shipment_id) AS unique_shipments,
                    round(sum(weight_kg), 2) AS total_weight
                FROM bench.cargo_movements
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """

    elif archetype == "C3":
        if level == "level1_trino":
            return """
                SELECT event_date, flow_type,
                    COUNT(*) AS events_cnt,
                    ROUND(SUM(weight_kg), 2) AS total_weight
                FROM iceberg.bench.cargo_movements
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level2_ch":
            return """
                SELECT event_date, flow_type,
                    count() AS events_cnt,
                    round(sum(weight_kg), 2) AS total_weight
                FROM bench.cargo_movements
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """
        if level == "level3_ch_agg":
            return """
                SELECT event_date, flow_type,
                    countMerge(events_cnt) AS events_cnt,
                    round(sumMerge(total_weight_kg), 2) AS total_weight
                FROM bench.agg_daily_sc_zone
                GROUP BY event_date, flow_type
                ORDER BY event_date, flow_type
            """

    elif archetype == "D":
        if level == "level1_trino":
            return f"""
                SELECT
                    current_status, flow_type,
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
                    current_status, flow_type,
                    count() AS shipments_cnt,
                    sum(is_misrouted) AS misrouted_cnt,
                    sum(is_lost) AS lost_cnt,
                    round(sum(total_weight_kg), 2) AS total_weight
                FROM bench.shipment_state FINAL
                WHERE sc_id = {sc_id} AND is_deleted = 0
                GROUP BY current_status, flow_type
                ORDER BY shipments_cnt DESC
            """
        if level == "level2_samekey_final":
            return f"""
                SELECT
                    current_status, flow_type,
                    count() AS shipments_cnt,
                    sum(is_misrouted) AS misrouted_cnt,
                    sum(is_lost) AS lost_cnt,
                    round(sum(total_weight_kg), 2) AS total_weight
                FROM bench.shipment_state_samekey FINAL
                WHERE sc_id = {sc_id} AND is_deleted = 0
                GROUP BY current_status, flow_type
                ORDER BY shipments_cnt DESC
            """
        if level == "level2_samekey_nofinal":
            return f"""
                SELECT
                    current_status, flow_type,
                    count() AS shipments_cnt,
                    sum(is_misrouted) AS misrouted_cnt,
                    sum(is_lost) AS lost_cnt,
                    round(sum(total_weight_kg), 2) AS total_weight
                FROM bench.shipment_state_samekey
                WHERE sc_id = {sc_id} AND is_deleted = 0
                GROUP BY current_status, flow_type
                ORDER BY shipments_cnt DESC
            """
        if level == "level2b_ch":
            return f"""
                SELECT
                    current_status, flow_type,
                    count() AS shipments_cnt,
                    sum(is_misrouted) AS misrouted_cnt,
                    sum(is_lost) AS lost_cnt,
                    round(sum(total_weight_kg), 2) AS total_weight
                FROM bench.shipment_state_2b
                WHERE sc_id = {sc_id} AND is_deleted = 0
                GROUP BY current_status, flow_type
                ORDER BY shipments_cnt DESC
            """

    raise ValueError(f"Unsupported combination: archetype={archetype}, level={level}")
