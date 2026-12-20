{% set source_month = var('month', none) %}

{% if is_incremental() and source_month is none %}
    {{ exceptions.raise_compiler_error(
        "Incremental fact_trip builds require --vars '{month: YYYY-MM}'"
    ) }}
{% endif %}

{{ config(
    materialized='incremental',
    incremental_strategy='append',
    pre_hook="{{ delete_fact_month() }}"
) }}

SELECT
    t.trip_key,

    -- Date dimension keys
    TO_CHAR(t.pickup_datetime::date, 'YYYYMMDD')::integer
        AS pickup_date_key,

    TO_CHAR(t.dropoff_datetime::date, 'YYYYMMDD')::integer
        AS dropoff_date_key,

    -- Zone dimension keys
    pickup_zone.location_id AS pickup_location_id,
    dropoff_zone.location_id AS dropoff_location_id,

    -- Payment dimension key
    payment.payment_type_key,

    -- Trip details
    t.vendor_id,
    t.pickup_datetime,
    t.dropoff_datetime,
    t.passenger_count,
    t.trip_distance,

    -- Duration in minutes
    EXTRACT(EPOCH FROM (
        t.dropoff_datetime - t.pickup_datetime
    )) / 60.0 AS duration_minutes,

    -- Fare measures
    t.fare_amount,
    t.tip_amount,
    t.tolls_amount,
    t.total_amount,

    -- Lineage
    t.source_month

FROM {{ ref('stg_trips') }} AS t

LEFT JOIN {{ ref('dim_zone') }} AS pickup_zone
    ON t.pickup_location_id = pickup_zone.location_id

LEFT JOIN {{ ref('dim_zone') }} AS dropoff_zone
    ON t.dropoff_location_id = dropoff_zone.location_id

LEFT JOIN {{ ref('dim_payment_type') }} AS payment
    ON t.payment_type = payment.payment_type_key

{% if source_month is not none %}
WHERE t.source_month = '{{ source_month }}'
{% endif %}