# Databricks notebook: validate_nyc_taxi_gold
# Second activity in the ADF pipeline — fails loudly if the Gold layer
# doesn't meet expectations, which ADF catches to trigger the alert branch.

dbutils.widgets.text("expected_min_rows", "1000000")
expected_min_rows = int(dbutils.widgets.get("expected_min_rows"))

revenue_df = spark.table("workspace.default.gold_revenue_by_zone_hour")
duration_df = spark.table("workspace.default.gold_trip_duration_by_dow")

# 1. Total trip volume sanity check — catches a partial or failed download
total_trips = revenue_df.agg({"trip_count": "sum"}).collect()[0][0]
if total_trips is None or total_trips < expected_min_rows:
    raise Exception(
        f"Only {total_trips} trips found in Gold, expected at least {expected_min_rows}. "
        f"Likely a partial source download or upstream filter bug."
    )

# 2. No negative or absurd revenue figures
bad_revenue = revenue_df.filter(
    (revenue_df.total_revenue < 0) | (revenue_df.avg_fare > 500)
).count()
if bad_revenue > 0:
    raise Exception(f"{bad_revenue} zone/hour rows have negative revenue or an implausible avg_fare > $500.")

# 3. All 7 days of week should be present in the duration table
dow_count = duration_df.select("pickup_dow").distinct().count()
if dow_count != 7:
    raise Exception(f"Expected 7 distinct days of week in gold_trip_duration_by_dow, found {dow_count}.")

# 4. p95 duration should always be >= median duration (sanity check on the
#    percentile_approx computation itself)
inverted_percentiles = duration_df.filter(
    duration_df.p95_duration_min < duration_df.median_duration_min
).count()
if inverted_percentiles > 0:
    raise Exception(f"{inverted_percentiles} rows have p95 duration less than median duration — check percentile_approx inputs.")

print(f"Validation passed: {total_trips:,} total trips, {dow_count} days of week, revenue and percentile checks OK.")
