CREATE SCHEMA IF NOT EXISTS iceberg.bench;

CREATE TABLE IF NOT EXISTS iceberg.bench.dim_pvz (
    pvz_id BIGINT,
    pvz_code VARCHAR,
    region_id INT,
    city_name VARCHAR,
    pvz_type VARCHAR,
    is_active BOOLEAN
)
WITH (
    format = 'PARQUET'
);

CREATE TABLE IF NOT EXISTS iceberg.bench.cargo_movements (
    event_id BIGINT,
    shipment_id BIGINT,
    event_ts TIMESTAMP(6),
    event_date DATE,
    sc_id INT,
    zone_id INT,
    shift_id INT,
    flow_type VARCHAR,
    pvz_id BIGINT,
    operation_type VARCHAR,
    lead_time_sec INT,
    weight_kg DOUBLE,
    batch_id BIGINT
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['event_date']
);

CREATE TABLE IF NOT EXISTS iceberg.bench.shipment_state (
    shipment_id BIGINT,
    sc_id INT,
    pvz_id BIGINT,
    flow_type VARCHAR,
    current_status VARCHAR,
    is_misrouted BOOLEAN,
    is_lost BOOLEAN,
    total_weight_kg DOUBLE,
    created_at TIMESTAMP(6),
    updated_at TIMESTAMP(6),
    batch_id BIGINT
)
WITH (
    format = 'PARQUET'
);
