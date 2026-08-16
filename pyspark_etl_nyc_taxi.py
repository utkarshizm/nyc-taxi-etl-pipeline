"""
NYC Yellow Taxi ETL — Bronze -> Silver -> Gold
Standalone version: run locally against a downloaded monthly parquet file.

Scale note: a single month of NYC yellow taxi data is ~3M rows (~400-600MB
as parquet). This is the step up from the Titanic project (891 rows) that
actually exercises Spark's parallelism, partitioning, and the reason you
use approx percentiles instead of exact ones.

Source: NYC TLC Trip Record Data (public, no auth required)
https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YYYY}-{MM}.parquet
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, DoubleType, TimestampType, StringType
)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
YEAR = sys.argv[1] if len(sys.argv) > 1 else "2025"
MONTH = sys.argv[2] if len(sys.argv) > 2 else "01"
SOURCE_URL = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YEAR}-{MONTH}.parquet"
LOCAL_RAW_PATH = f"./data/raw_yellow_tripdata_{YEAR}_{MONTH}.parquet"
BRONZE_PATH = f"./data/bronze/yellow_tripdata_{YEAR}_{MONTH}"
SILVER_PATH = f"./data/silver/trips_{YEAR}_{MONTH}"
GOLD_ZONE_HOUR_PATH = "./data/gold/revenue_by_zone_hour"
GOLD_DURATION_DOW_PATH = "./data/gold/trip_duration_by_dow"

# Explicit schema for the columns we actually use — NYC TLC parquet files
# already carry a schema, but this makes the contract explicit and lets us
# catch a silent upstream schema change instead of inferring around it.
TRIP_SCHEMA_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "tip_amount", "total_amount",
]


def download_source(spark, url, local_path):
    import os
    import urllib.request

    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    if not os.path.exists(local_path):
        print(f"Downloading {url} ...")
        urllib.request.urlretrieve(url, local_path)
    else:
        print(f"Already downloaded: {local_path}")


def build_bronze(spark):
    """Bronze: ingest raw parquet as-is, select only the columns we need,
    persist partitioned by pickup date for downstream predicate pushdown."""
    raw_df = spark.read.parquet(LOCAL_RAW_PATH).select(*TRIP_SCHEMA_COLUMNS)

    bronze_df = raw_df.withColumn(
        "pickup_date", F.to_date("tpep_pickup_datetime")
    )

    (
        bronze_df.write
        .mode("overwrite")
        .partitionBy("pickup_date")
        .parquet(BRONZE_PATH)
    )
    print(f"Bronze written: {bronze_df.count():,} rows -> {BRONZE_PATH}")
    return bronze_df


def build_silver(spark, bronze_df):
    """Silver: apply data-quality filters BEFORE deriving metrics, so bad
    rows never influence a computed column (same principle as the Titanic
    project's AgeGroup-before-imputation ordering).

    Known NYC TLC data quality issues this handles:
      - negative or zero fare_amount / total_amount (refunds, bad meters)
      - trip_distance == 0 with nonzero fare (meter errors)
      - passenger_count outside a sane range (0 or > 6)
      - dropoff before pickup, or trip duration > 4 hours (bad timestamps)
    """
    filtered_df = (
        bronze_df
        .filter(F.col("fare_amount") > 0)
        .filter(F.col("fare_amount") < 500)  # drop erroneous fares (found: an $863K fare for a 1.6mi trip)
        .filter(F.col("total_amount") > 0)
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("passenger_count").between(1, 6))
        .filter(F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
    )

    silver_df = (
        filtered_df
        .withColumn(
            "trip_duration_min",
            (F.col("tpep_dropoff_datetime").cast("long") -
             F.col("tpep_pickup_datetime").cast("long")) / 60.0
        )
        .filter(F.col("trip_duration_min") <= 240)  # drop >4hr outlier trips
        .withColumn(
            "avg_speed_mph",
            F.col("trip_distance") / (F.col("trip_duration_min") / 60.0)
        )
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("pickup_dow", F.date_format("tpep_pickup_datetime", "E"))
    )

    # Data quality assertions before writing — fail loudly instead of
    # silently shipping bad Silver data downstream
    negative_fares = silver_df.filter(F.col("fare_amount") <= 0).count()
    assert negative_fares == 0, f"{negative_fares} rows with non-positive fare_amount slipped through"

    null_pickup = silver_df.filter(F.col("tpep_pickup_datetime").isNull()).count()
    assert null_pickup == 0, f"{null_pickup} rows with null pickup timestamp"

    silver_df = silver_df.cache()  # read multiple times downstream in Gold
    row_count = silver_df.count()

    (
        silver_df.write
        .mode("overwrite")
        .partitionBy("pickup_date")
        .parquet(SILVER_PATH)
    )
    print(f"Silver written: {row_count:,} rows -> {SILVER_PATH}")
    return silver_df


def build_gold(spark, silver_df):
    """Gold: two aggregate tables.

    Performance note: with millions of rows, an exact median via a window
    scan is expensive. approx_percentile (t-digest based) gives a
    statistically fine answer at a fraction of the cost — the same reason
    the Titanic project avoided a row-wise window scan for its median.
    """
    revenue_by_zone_hour = (
        silver_df
        .groupBy("PULocationID", "pickup_hour")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("total_amount").alias("total_revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_fare"),
        )
        .orderBy(F.desc("total_revenue"))
    )

    (
        revenue_by_zone_hour.write
        .mode("overwrite")
        .partitionBy("pickup_hour")
        .parquet(GOLD_ZONE_HOUR_PATH)
    )
    print(f"Gold (revenue_by_zone_hour) written: {revenue_by_zone_hour.count():,} rows")

    duration_by_dow = (
        silver_df
        .groupBy("pickup_dow")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.expr("percentile_approx(trip_duration_min, 0.5)"), 2).alias("median_duration_min"),
            F.round(F.expr("percentile_approx(trip_duration_min, 0.95)"), 2).alias("p95_duration_min"),
            F.round(F.avg("avg_speed_mph"), 2).alias("avg_speed_mph"),
        )
    )

    (
        duration_by_dow.write
        .mode("overwrite")
        .parquet(GOLD_DURATION_DOW_PATH)
    )
    print(f"Gold (trip_duration_by_dow) written: {duration_by_dow.count():,} rows")

    return revenue_by_zone_hour, duration_by_dow


def main():
    spark = (
        SparkSession.builder
        .appName("NYCTaxiETL")
        .config("spark.sql.shuffle.partitions", "200")  # scale up from local default of 8
        .getOrCreate()
    )

    try:
        download_source(spark, SOURCE_URL, LOCAL_RAW_PATH)
        bronze_df = build_bronze(spark)
        silver_df = build_silver(spark, bronze_df)
        revenue_df, duration_df = build_gold(spark, silver_df)

        print("\n--- Top 5 zone/hour combinations by revenue ---")
        revenue_df.show(5, truncate=False)

        print("\n--- Trip duration stats by day of week ---")
        duration_df.orderBy("pickup_dow").show(truncate=False)

        silver_df.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
