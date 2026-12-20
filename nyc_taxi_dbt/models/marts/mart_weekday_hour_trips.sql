{{ config(materialized='table') }}

SELECT
    f.source_month,
    EXTRACT(ISODOW FROM f.pickup_datetime)::integer AS weekday_number,
    TRIM(TO_CHAR(f.pickup_datetime, 'FMDay')) AS weekday_name,
    EXTRACT(HOUR FROM f.pickup_datetime)::integer AS pickup_hour,
    COUNT(*) AS total_trips,
    AVG(f.fare_amount) AS average_fare

FROM {{ ref('fact_trip') }} AS f

GROUP BY
    f.source_month,
    EXTRACT(ISODOW FROM f.pickup_datetime),
    TO_CHAR(f.pickup_datetime, 'FMDay'),
    EXTRACT(HOUR FROM f.pickup_datetime)
