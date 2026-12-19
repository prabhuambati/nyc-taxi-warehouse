
WITH date_bounds AS (

    SELECT
        LEAST(
            MIN(pickup_datetime::date),
            MIN(dropoff_datetime::date)
        ) AS min_date,

        GREATEST(
            MAX(pickup_datetime::date),
            MAX(dropoff_datetime::date)
        ) AS max_date

    FROM {{ ref('stg_trips') }}

),

date_series AS (

    SELECT
        generate_series(
            min_date,
            max_date,
            INTERVAL '1 day'
        )::date AS date_day

    FROM date_bounds

)

SELECT
    TO_CHAR(date_day, 'YYYYMMDD')::integer AS date_key,

    date_day AS date,

    EXTRACT(ISODOW FROM date_day)::integer AS day_of_week,

    EXTRACT(MONTH FROM date_day)::integer AS month,

    EXTRACT(YEAR FROM date_day)::integer AS year,

    EXTRACT(ISODOW FROM date_day) IN (6, 7) AS weekend_flag

FROM date_series
