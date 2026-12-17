
import pyarrow as pa
import pytest


@pytest.fixture
def sample_trips():
    return pa.table({
        "VendorID": [1, 1, 2, 2],
        "tpep_pickup_datetime": [
            "2026-01-10T10:00:00+00:00",
            "2026-01-10T11:00:00+00:00",
            "2026-01-10T12:00:00+00:00",
            "2026-01-10T13:00:00+00:00",
        ],
        "tpep_dropoff_datetime": [
            "2026-01-10T10:20:00+00:00",
            "2026-01-10T11:20:00+00:00",
            "2026-01-10T12:20:00+00:00",
            "2026-01-10T13:20:00+00:00",
        ],
        "passenger_count": [1, 1, 2, 2],
        "trip_distance": [5.2, -2.0, 5.0, 8.0],
        "RatecodeID": [1, 1, 1, 1],
        "store_and_fwd_flag": ["N", "N", "N", "N"],
        "PULocationID": [100, 100, 101, 101],
        "DOLocationID": [200, 200, 201, 201],
        "payment_type": [1, 1, 2, 2],
        "fare_amount": [20.0, 20.0, -10.0, 30.0],
        "extra": [0.0, 0.0, 0.0, 0.0],
        "mta_tax": [0.5, 0.5, 0.5, 0.5],
        "tip_amount": [3.0, 2.0, 0.0, 5.0],
        "tolls_amount": [0.0, 0.0, 0.0, 0.0],
        "improvement_surcharge": [1.0, 1.0, 1.0, 1.0],
        "total_amount": [24.5, 23.5, 0.5, 36.5],
        "congestion_surcharge": [2.5, 2.5, 2.5, 2.5],
        "Airport_fee": [0.0, 0.0, 0.0, 0.0],
        "cbd_congestion_fee": [0.0, 0.0, 0.0, 0.0],
        "source_month": ["2026-01"] * 4,
    })
