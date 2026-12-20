WITH staging_counts AS (
    SELECT
        source_month,
        COUNT(*) AS row_count
    FROM {{ source('taxi', 'trips') }}
    GROUP BY source_month
),

fact_counts AS (
    SELECT
        source_month,
        COUNT(*) AS row_count
    FROM {{ ref('fact_trip') }}
    GROUP BY source_month
)

SELECT
    COALESCE(staging_counts.source_month, fact_counts.source_month) AS source_month
FROM staging_counts
FULL OUTER JOIN fact_counts
    ON staging_counts.source_month = fact_counts.source_month
WHERE COALESCE(staging_counts.row_count, 0)
    <> COALESCE(fact_counts.row_count, 0)
