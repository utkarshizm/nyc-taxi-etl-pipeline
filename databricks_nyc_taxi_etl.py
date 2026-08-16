# Databricks notebook: databricks_nyc_taxi_etl
# Parameterized by year/month so ADF can pass in "which month to process"
# for a scheduled monthly run, instead of a hardcoded file.

dbutils.widgets.text("year", "2025")
dbutils.widgets.text("month", "01")

YEAR = dbutils.widgets.get("year")
MONTH = dbutils.widgets.get("month")

SOURCE_URL = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YEAR}-{MONTH}.parquet"
CATALOG = "workspace"
SCHEMA = "default"

# ---------------------------------------------------------------------------
# Bronze — download and persist raw data as a managed Delta table
# ---------------------------------------------------------------------------
import pandas as pd

# Serverless compute blocks writes outside /Workspace, so pull via pandas
# first (same pattern as the Titanic Databricks notebook) then hand off to Spark
raw_pdf = pd.read_parquet(SOURCE_URL)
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
