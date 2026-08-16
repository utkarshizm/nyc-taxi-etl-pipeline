from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize SparkSession
spark = SparkSession.builder.appName("DebugOutliers").getOrCreate()

# Load the BRONZE data (before filtering) to see the bad records
bronze_df = spark.read.parquet("./data/bronze/yellow_tripdata_2025_01")

print("--- Verifying the 33 Bad Records in Bronze ---")
bad_records = bronze_df.filter(F.col("fare_amount") >= 500)
print(f"Total records with fare >= $500: {bad_records.count()}")
bad_records.select("fare_amount", "trip_distance").orderBy(F.col("fare_amount").desc()).show(10, truncate=False)

# Load the SILVER data (after filtering) to confirm they are gone
silver_df = spark.read.parquet("./data/silver/trips_2025_01")

print("--- Verifying Silver Data is Clean ---")
print(f"Total records with fare >= $500 in Silver: {silver_df.filter(F.col('fare_amount') >= 500).count()}")
print(f"Max fare in Silver: {silver_df.agg(F.max('fare_amount')).collect()[0][0]}")

spark.stop()
