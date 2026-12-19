
import os
from pathlib import Path

import psycopg
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip


ROOT_DIR = Path(__file__).resolve().parents[2]
SILVER_PATH = str(ROOT_DIR / "data" / "silver" / "trips")

PG_HOST = os.getenv("PGHOST", "localhost")
PG_PORT = os.getenv("PGPORT", "5433")
PG_DATABASE = os.getenv("PGDATABASE", "taxi_warehouse")
PG_USER = os.getenv("PGUSER", "taxi_user")
PG_PASSWORD = os.getenv("PGPASSWORD")

JDBC_URL = (
    f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DATABASE}"
)

JDBC_PARTITIONS = 4
JDBC_BATCH_SIZE = 10000



def get_spark():
    builder = (
        SparkSession.builder
        .appName("NYC-Taxi-Silver-to-Postgres")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")
    )

    return configure_spark_with_delta_pip(
        builder,
        extra_packages=[
            "org.postgresql:postgresql:42.7.7"
        ]
    ).getOrCreate()


def get_pg_connection():
    if not PG_PASSWORD:
        raise ValueError("Set the PGPASSWORD environment variable.")

    return psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DATABASE,
        user=PG_USER,
        password=PG_PASSWORD
    )


def prepare_warehouse(silver_df):
    with get_pg_connection() as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS staging")
        conn.commit()

    # Create an empty load table using the Silver schema.
    (
        silver_df.limit(0)
        .write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "staging.trips_load")
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )

    with get_pg_connection() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS staging.trips
            (LIKE staging.trips_load INCLUDING ALL)
        """)
        conn.commit()


def replace_month(spark, silver_df, month, expected_count):
    month_df = silver_df.filter(
        F.col("source_month") == month
    )

    # Clear the intermediate load table before this month's load.
    with get_pg_connection() as conn:
        conn.execute("TRUNCATE TABLE staging.trips_load")
        conn.commit()

    # Transfer this month's Silver records through Spark JDBC.
    (
        month_df
        .repartition(JDBC_PARTITIONS)
        .write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "staging.trips_load")
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", JDBC_BATCH_SIZE)
        .option("numPartitions", JDBC_PARTITIONS)
        .mode("append")
        .save()
    )

    # Atomically replace the month in the final staging table.
    with get_pg_connection() as conn:
        conn.execute(
            """
            DELETE FROM staging.trips
            WHERE source_month = %s
            """,
            (month,)
        )

        conn.execute("""
            INSERT INTO staging.trips
            SELECT * FROM staging.trips_load
            WHERE source_month = %s
        """, (month,))

        result = conn.execute(
            """
            SELECT COUNT(*)
            FROM staging.trips
            WHERE source_month = %s
            """,
            (month,)
        ).fetchone()[0]

        if result != expected_count:
            raise ValueError(
                f"{month}: expected {expected_count}, got {result}"
            )

    print(
        f"{month}: loaded and verified {result:,} rows"
    )


def main():
    spark = get_spark()

    try:
        print("Reading Silver Delta table...")

        silver_df = spark.read.format("delta").load(
            SILVER_PATH
        )

        month_counts = {
            row["source_month"]: row["count"]
            for row in (
                silver_df
                .groupBy("source_month")
                .count()
                .collect()
            )
        }

        print(f"Found {len(month_counts)} month(s).")

        prepare_warehouse(silver_df)

        for month, expected_count in sorted(month_counts.items()):
            print(f"\nLoading {month}...")

            replace_month(
                spark,
                silver_df,
                month,
                expected_count
            )

        print("\nAll months loaded successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
