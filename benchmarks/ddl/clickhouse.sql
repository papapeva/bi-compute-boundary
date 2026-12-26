CREATE DATABASE IF NOT EXISTS bench;

-- Уровень 2: справочник ПВЗ / направлений
CREATE TABLE IF NOT EXISTS bench.dim_pvz (
    pvz_id UInt64,
    pvz_code String,
    region_id UInt16,
    city_name LowCardinality(String),
    pvz_type LowCardinality(String),
    is_active UInt8
)
ENGINE = MergeTree
ORDER BY pvz_id;

-- Уровень 2: append-only поток движений грузов (расчёт на лету)
CREATE TABLE IF NOT EXISTS bench.cargo_movements (
    event_id UInt64,
    shipment_id UInt64,
    event_ts DateTime64(3, 'UTC'),
    event_date Date,
    sc_id UInt16,
    zone_id UInt16,
    shift_id UInt16,
    flow_type LowCardinality(String),
    pvz_id UInt64,
    operation_type LowCardinality(String),
    lead_time_sec UInt32,
    weight_kg Float64,
    batch_id UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (sc_id, zone_id, flow_type, event_date, event_ts, shipment_id);

-- Уровень 2а (вариант с ключом по идентификатору сущности): ReplacingMergeTree(updated_at)
CREATE TABLE IF NOT EXISTS bench.shipment_state (
    shipment_id UInt64,
    sc_id UInt16,
    pvz_id UInt64,
    flow_type LowCardinality(String),
    current_status LowCardinality(String),
    is_misrouted UInt8,
    is_lost UInt8,
    is_deleted UInt8 DEFAULT 0,
    total_weight_kg Float64,
    created_at DateTime64(3, 'UTC'),
    updated_at DateTime64(3, 'UTC'),
    batch_id UInt64
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMMDD(created_at)
ORDER BY shipment_id;

-- Уровень 2а (строго изолированный вариант с идентичным ключом сортировки (sc_id, shipment_id) для отделения эффекта FINAL)
CREATE TABLE IF NOT EXISTS bench.shipment_state_samekey (
    shipment_id UInt64,
    sc_id UInt16,
    pvz_id UInt64,
    flow_type LowCardinality(String),
    current_status LowCardinality(String),
    is_misrouted UInt8,
    is_lost UInt8,
    is_deleted UInt8 DEFAULT 0,
    total_weight_kg Float64,
    created_at DateTime64(3, 'UTC'),
    updated_at DateTime64(3, 'UTC'),
    batch_id UInt64
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMMDD(created_at)
ORDER BY (sc_id, shipment_id);

-- Уровень 2б: очищенная витрина состояния отправлений (MergeTree, подмена партиций без FINAL)
CREATE TABLE IF NOT EXISTS bench.shipment_state_2b (
    shipment_id UInt64,
    sc_id UInt16,
    pvz_id UInt64,
    flow_type LowCardinality(String),
    current_status LowCardinality(String),
    is_misrouted UInt8,
    is_lost UInt8,
    is_deleted UInt8 DEFAULT 0,
    total_weight_kg Float64,
    created_at DateTime64(3, 'UTC'),
    updated_at DateTime64(3, 'UTC'),
    batch_id UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(created_at)
ORDER BY (sc_id, shipment_id);

CREATE TABLE IF NOT EXISTS bench.shipment_state_staging AS bench.shipment_state_2b;

-- Уровень 3а: предрассчитанный агрегатный слой (триггерная MV + AggregatingMergeTree)
CREATE TABLE IF NOT EXISTS bench.agg_daily_sc_zone (
    event_date Date,
    sc_id UInt16,
    zone_id UInt16,
    shift_id UInt16,
    flow_type LowCardinality(String),
    events_cnt AggregateFunction(count, UInt64),
    unique_shipments AggregateFunction(uniq, UInt64),
    lead_time_quantiles AggregateFunction(quantiles(0.5, 0.95), UInt32),
    total_weight_kg AggregateFunction(sum, Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (sc_id, zone_id, event_date, shift_id, flow_type);

CREATE MATERIALIZED VIEW IF NOT EXISTS bench.mv_agg_daily_sc_zone
TO bench.agg_daily_sc_zone
AS
SELECT
    event_date,
    sc_id,
    zone_id,
    shift_id,
    flow_type,
    countState(event_id) AS events_cnt,
    uniqState(shipment_id) AS unique_shipments,
    quantilesState(0.5, 0.95)(lead_time_sec) AS lead_time_quantiles,
    sumState(weight_kg) AS total_weight_kg
FROM bench.cargo_movements
GROUP BY
    event_date,
    sc_id,
    zone_id,
    shift_id,
    flow_type;

-- Уровень 3б: агрегатный слой, пересобираемый партициями из очищенного ядра
CREATE TABLE IF NOT EXISTS bench.agg_daily_sc_zone_3b AS bench.agg_daily_sc_zone;
CREATE TABLE IF NOT EXISTS bench.agg_daily_sc_zone_staging AS bench.agg_daily_sc_zone;
