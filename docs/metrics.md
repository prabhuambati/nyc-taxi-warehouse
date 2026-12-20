# Dashboard metrics

The dashboard uses PostgreSQL `analytics` models built by dbt. Unless noted, filters should use `source_month`; dashboard dates are the timestamps as ingested from the TLC source.

| View | Metric | Grain | Definition |
|---|---|---|---|
| Overview | Trips | Source month and pickup date | Count of rows in `mart_daily_zone_trips` |
| Overview | Average fare | Source month and pickup date | Average `fare_amount` across accepted trips |
| Overview | Average distance | Source month and pickup date | Average `trip_distance` across accepted trips |
| Overview | Total revenue | Source month and pickup date | Sum of `total_amount` across accepted trips |
| Zones | Top pickup zones | Source month and pickup zone | Trip count, sorted descending; borough and zone label from `dim_zone` |
| Zones | Borough comparison | Source month and borough | Sum of pickup-zone trip counts |
| Patterns | Trips by weekday and hour | Source month, ISO weekday, pickup hour | Count of accepted trips; use `mart_weekday_hour_trips` for the heatmap |
| Data health | Rejected trips by reason | Source month, rejection reason | Count of rows in `mart_rejection_reasons`; a trip can count against multiple reasons |

Tip percentage in `mart_daily_zone_trips` is `100 * SUM(tip_amount) / SUM(fare_amount)`. It is null when summed fare is zero. It is not a percentage of total amount.

Dashboard SQL for each view:

- **Overview:** `source_month`, `date`, `total_trips`, `avg_fare`, `avg_distance`, `total_revenue` from `analytics.mart_daily_zone_trips`, ordered by date.
- **Zones:** filter `analytics.mart_daily_zone_trips` by `source_month`; group borough, zone name, and summed `total_trips` by borough and zone.
- **Patterns:** weekday name, pickup hour, and `total_trips` from `analytics.mart_weekday_hour_trips`; pivot weekday names into rows and hours into columns for a heatmap.
- **Data health:** month, reason, and `rejected_trips` from `analytics.mart_rejection_reasons`.

All metrics exclude rejected trips except the Data health view.
