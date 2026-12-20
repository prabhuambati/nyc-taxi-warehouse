# Data dictionary

## Pipeline tables

| Layer/table | Grain | Important columns |
|---|---|---|
| `data/bronze/yellow_tripdata` | One source trip row | Original TLC columns; `source_month`; `_source_file`; `_ingested_at`; `_batch_id` |
| `data/silver/trips` | One unique accepted trip | Normalized trip attributes; UTC-typed pickup/dropoff timestamps; `trip_key`; `source_month`; `zero_or_missing_passenger_flag` |
| `data/silver/trips_rejected` | One rejected source trip | Normalized trip attributes; `trip_key`; `source_month`; semicolon-separated `rejection_reason` |
| `staging.trips` | One accepted trip per source month | Silver trip fields loaded to PostgreSQL |
| `staging.trip_rejections` | One rejected trip per source month | `trip_key`; `source_month`; `rejection_reason` |
| `analytics.dim_date` | One calendar date | `date_key`; date; ISO weekday; month; year; weekend flag |
| `analytics.dim_zone` | One TLC location | `location_id`; borough; zone name; service zone |
| `analytics.dim_payment_type` | One observed payment type code | `payment_type_key`; descriptive label (unmapped codes use `Other`) |
| `analytics.fact_trip` | One unique accepted trip | `trip_key`; date, zone, and payment keys; trip measures; `source_month` |
| `analytics.mart_daily_zone_trips` | Pickup date and pickup zone | Trip count; average fare/distance; fare, tips, revenue, duration, and tip percentage |
| `analytics.mart_weekday_hour_trips` | Source month, ISO weekday, pickup hour | Trip count and average fare |
| `analytics.mart_rejection_reasons` | Source month and reason code | Rejected trip count |

`trip_key` is a SHA-256 hash of normalized trip attributes. It identifies exact duplicate trip records; it is not a TLC-provided identifier. Rejection reasons are multi-label: one row can violate more than one rule, so counts by reason can sum to more than the rejected-row count.
