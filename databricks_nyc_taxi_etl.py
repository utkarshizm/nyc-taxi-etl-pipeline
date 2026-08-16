# Databricks notebook: databricks_nyc_taxi_etl
# Parameterized by year/month, matching NYC TLC's real publish cadence
# (a given month's data is typically released ~6-8 weeks later).
#
# Widgets default to an empty string. If left empty (the normal case for
# a scheduled run), the notebook computes "2 months before today" itself,
# so the monthly schedule always processes the newly-available month
# without anyone needing to update a hardcoded parameter by hand.
# For a manual backfill, just pass explicit year/month values as Job
# parameters when triggering a run and they'll override the default.

from datetime import datetime, timezone

dbutils.widgets.text("year", "")
dbutils.widgets.text("month", "")

YEAR = dbutils.widgets.get("year")
MONTH = dbutils.widgets.get("month")

if not YEAR or not MONTH:
    now = datetime.now(timezone.utc)
    target_month = now.month - 3
    target_year = now.year
    if target_month <= 0:
        target_month += 12
        target_year -= 1
    YEAR = str(target_year)
    MONTH = f"{target_month:02d}"
    print(f"No year/month passed in — defaulting to {YEAR}-{MONTH} (3 months before today, {now.date()}).")
else:
    print(f"Using explicitly provided year/month: {YEAR}-{MONTH}")

SOURCE_URL = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YEAR}-{MONTH}.parquet"
CATALOG = "workspace"
SCHEMA = "default"

# ---------------------------------------------------------------------------
# Bronze — download and persist raw data as a managed Delta table
# ---------------------------------------------------------------------------
import pandas as pd
import os
import urllib.error
import urllib.request

# Serverless compute blocks writes outside /Workspace, so stage the file in
# a Unity Catalog volume instead. Check the volume first (avoids
# re-downloading a month we already have), and only hit the TLC URL if it's
# genuinely missing.
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.staging_volume")
staging_path = f"/Volumes/{CATALOG}/{SCHEMA}/staging_volume/yellow_tripdata_{YEAR}_{MONTH}.parquet"

if not os.path.exists(staging_path):
    print(f"{staging_path} not found — downloading from TLC ({SOURCE_URL})...")
    try:
        urllib.request.urlretrieve(SOURCE_URL, staging_path)
    except urllib.error.HTTPError as e:
        raise RuntimeError(
            f"Could not download {YEAR}-{MONTH} from NYC TLC (HTTP {e.code}). "
            f"This usually means TLC hasn't published this month yet — check "
            f"https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page "
            f"for the latest available month, and either wait or pass an "
            f"explicit, known-available year/month as Job parameters."
        ) from e
else:
    print(f"File already exists at {staging_path}")

raw_pdf = pd.read_parquet(staging_path)
raw_df = spark.createDataFrame(raw_pdf).select(
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "tip_amount", "total_amount",
)

from pyspark.sql import functions as F

bronze_df = raw_df.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("pickup_date")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_yellow_taxi_trips")
)
print(f"Bronze: {bronze_df.count():,} rows")

# ---------------------------------------------------------------------------
# Silver — filter before deriving, quality-assert before write
# ---------------------------------------------------------------------------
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
    .filter(F.col("trip_duration_min") <= 240)
    .withColumn("avg_speed_mph", F.col("trip_distance") / (F.col("trip_duration_min") / 60.0))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .withColumn("pickup_dow", F.date_format("tpep_pickup_datetime", "E"))
)

negative_fares = silver_df.filter(F.col("fare_amount") <= 0).count()
assert negative_fares == 0, f"{negative_fares} rows with non-positive fare_amount slipped through"

null_pickup = silver_df.filter(F.col("tpep_pickup_datetime").isNull()).count()
assert null_pickup == 0, f"{null_pickup} rows with null pickup timestamp"

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("pickup_date")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.silver_yellow_taxi_trips")
)
print(f"Silver: {silver_df.count():,} rows")

# ---------------------------------------------------------------------------
# Gold — two aggregate Delta tables, approx_percentile instead of exact
# ---------------------------------------------------------------------------
revenue_by_zone_hour = (
    silver_df
    .groupBy("PULocationID", "pickup_hour")
    .agg(
        F.count("*").alias("trip_count"),
        F.sum("total_amount").alias("total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_fare"),
    )
)

(
    revenue_by_zone_hour.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("pickup_hour")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.gold_revenue_by_zone_hour")
)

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
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.gold_trip_duration_by_dow")
)

print(f"Gold: {revenue_by_zone_hour.count():,} zone/hour rows, {duration_by_dow.count():,} day-of-week rows")
print(f"Run complete for {YEAR}-{MONTH}")
