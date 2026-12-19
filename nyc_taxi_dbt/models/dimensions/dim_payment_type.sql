
SELECT
    payment_type AS payment_type_key,

    CASE payment_type
        WHEN 1 THEN 'Credit card'
        WHEN 2 THEN 'Cash'
        WHEN 3 THEN 'No charge'
        WHEN 4 THEN 'Dispute'
        WHEN 5 THEN 'Unknown'
        WHEN 6 THEN 'Voided trip'
        ELSE 'Other'
    END AS payment_type_name

FROM (
    SELECT DISTINCT payment_type
    FROM {{ ref('stg_trips') }}
    WHERE payment_type IS NOT NULL
) AS payment_types
