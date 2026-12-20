CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE staging.trips (
    trip_key text NOT NULL,
    vendor_id integer,
    pickup_datetime timestamp NOT NULL,
    dropoff_datetime timestamp NOT NULL,
    passenger_count integer,
    trip_distance double precision,
    rate_code_id integer,
    store_and_fwd_flag text,
    pickup_location_id integer,
    dropoff_location_id integer,
    payment_type integer,
    fare_amount double precision,
    extra double precision,
    mta_tax double precision,
    tip_amount double precision,
    tolls_amount double precision,
    improvement_surcharge double precision,
    total_amount double precision,
    congestion_surcharge double precision,
    airport_fee double precision,
    cbd_congestion_fee double precision,
    source_month text NOT NULL,
    _source_file text,
    _ingested_at timestamp,
    _batch_id text,
    zero_or_missing_passenger_flag boolean
);

INSERT INTO staging.trips (
    trip_key,
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    rate_code_id,
    store_and_fwd_flag,
    pickup_location_id,
    dropoff_location_id,
    payment_type,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    total_amount,
    congestion_surcharge,
    airport_fee,
    cbd_congestion_fee,
    source_month,
    _source_file,
    _ingested_at,
    _batch_id,
    zero_or_missing_passenger_flag
) VALUES (
    'ci-trip-1',
    1,
    '2026-01-05 08:15:00',
    '2026-01-05 08:30:00',
    1,
    2.4,
    1,
    'N',
    100,
    101,
    1,
    12.5,
    0.5,
    0.5,
    2.0,
    0.0,
    1.0,
    16.5,
    2.5,
    0.0,
    0.0,
    '2026-01',
    'yellow_tripdata_2026-01.parquet',
    '2026-01-06 00:00:00',
    'ci-batch',
    false
);

CREATE TABLE staging.trip_rejections (
    trip_key text,
    source_month text NOT NULL,
    rejection_reason text NOT NULL
);

INSERT INTO staging.trip_rejections (
    trip_key,
    source_month,
    rejection_reason
) VALUES (
    'ci-rejected-trip-1',
    '2026-01',
    'invalid_trip_distance'
);
