{{ config(materialized='table') }}

SELECT
    f.source_month,
    f.pickup_date_key AS date_key,
    d.date,
    f.pickup_location_id AS location_id,
    z.borough,
    z.zone_name,

    COUNT(*) AS total_trips,
    AVG(f.fare_amount) AS avg_fare,
    AVG(f.trip_distance) AS avg_distance,

    SUM(f.passenger_count) AS total_passengers,

    SUM(f.trip_distance) AS total_distance,

    SUM(f.fare_amount) AS total_fare,

    SUM(f.tip_amount) AS total_tips,

    SUM(f.total_amount) AS total_revenue,

    SUM(f.tip_amount) / NULLIF(SUM(f.fare_amount), 0) * 100
        AS tip_percentage,

    AVG(f.duration_minutes) AS avg_duration_minutes

FROM {{ ref('fact_trip') }} AS f

LEFT JOIN {{ ref('dim_date') }} AS d
    ON f.pickup_date_key = d.date_key

LEFT JOIN {{ ref('dim_zone') }} AS z
    ON f.pickup_location_id = z.location_id

GROUP BY
    f.source_month,
    f.pickup_date_key,
    d.date,
    f.pickup_location_id,
    z.borough,
    z.zone_name