{{ config(materialized='table') }}

SELECT
    source_month,
    rejection_reason,
    COUNT(*) AS rejected_trips

FROM (
    SELECT
        rejected.source_month,
        reason.rejection_reason
    FROM {{ source('taxi', 'trip_rejections') }} AS rejected
    CROSS JOIN LATERAL UNNEST(
        STRING_TO_ARRAY(rejected.rejection_reason, ';')
    ) AS reason(rejection_reason)
) AS reasons

GROUP BY
    source_month,
    rejection_reason
