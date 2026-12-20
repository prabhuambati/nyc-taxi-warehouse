-- Overview: daily trips, average fare and distance, and revenue.
SELECT
    source_month,
    date,
    SUM(total_trips) AS total_trips,
    SUM(avg_fare * total_trips) / NULLIF(SUM(total_trips), 0) AS avg_fare,
    SUM(avg_distance * total_trips) / NULLIF(SUM(total_trips), 0)
        AS avg_distance,
    SUM(total_revenue) AS total_revenue
FROM analytics.mart_daily_zone_trips
GROUP BY source_month, date
ORDER BY source_month, date;

-- Zones: trip volume by borough and pickup zone.
SELECT
    source_month,
    borough,
    zone_name,
    SUM(total_trips) AS total_trips
FROM analytics.mart_daily_zone_trips
WHERE source_month = '2026-01'
GROUP BY source_month, borough, zone_name
ORDER BY total_trips DESC;

-- Patterns: weekday by pickup hour for the selected source month.
SELECT
    weekday_name,
    pickup_hour,
    SUM(total_trips) AS total_trips
FROM analytics.mart_weekday_hour_trips
WHERE source_month = '2026-01'
GROUP BY weekday_name, pickup_hour, weekday_number
ORDER BY weekday_number, pickup_hour;

-- Data health: rejected rows by source month and validation reason.
SELECT
    source_month,
    rejection_reason,
    rejected_trips
FROM analytics.mart_rejection_reasons
ORDER BY source_month, rejected_trips DESC;
