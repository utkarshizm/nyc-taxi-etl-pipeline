# NYC Taxi ETL at Scale — Bronze/Silver/Gold + Databricks Workflows Orchestration

Scale-up of the Titanic ETL project: same medallion architecture
(Bronze → Silver → Gold on Databricks + Delta Lake), same run → validate →
alert orchestration pattern — but against NYC TLC yellow taxi trip data,
roughly **3.5 million rows per month** instead of 891 rows total, and
orchestrated with **Databricks Workflows** (Jobs) rather than a separate
Azure Data Factory instance.

## Why this is a genuinely different exercise, not just a bigger CSV

| Concern | Titanic (891 rows) | NYC Taxi (~3.5M rows/month) |
|---|---|---|
| Median computation | Exact median via groupBy+join is fine at this size | Exact median needs a full sort per group — switched to `percentile_approx` (t-digest), which trades a small accuracy tolerance for a huge cost reduction at scale |
| Data quality | Missing `Age`/`Fare`/`Embarked` | Negative fares, zero-distance trips with nonzero fare, dropoff-before-pickup timestamps, passenger_count outliers, and one **$863,372.12 fare for a 1.6-mile trip** — found and fixed with an explicit `fare_amount < 500` ceiling filter |
| Ingestion | One static CSV | A new file published monthly by NYC TLC — the pipeline is parameterized by year/month, not hardcoded |
| Orchestration | Manual "Run All" | A scheduled Databricks Job with a dependent validation task and failure email alert |

## Architecture (as actually deployed)

```
Databricks Job: NYC_Taxi_Medallion_Pipeline
  Schedule: monthly, 5th of the month @ 00:00 UTC
        |
        v
Task: Run_ETL_Notebook  (databricks_nyc_taxi_etl.py)
   Bronze: raw trip data -> bronze_yellow_taxi_trips (Delta, partitioned by pickup_date)
   Silver: quality-filtered + derived columns -> silver_yellow_taxi_trips
   Gold:   gold_revenue_by_zone_hour, gold_trip_duration_by_dow (approx percentiles)
        |
        v  (runs after Run_ETL_Notebook succeeds)
Task: Validate_Gold_Tables  (validate_nyc_taxi_gold.py)
   checks trip volume, revenue sanity, day-of-week completeness,
   percentile ordering (p95 >= median)
        |
        v  (on any task failure)
Job notification -> email alert
```

## Files

| File | Purpose |
|---|---|
| `pyspark_etl_nyc_taxi.py` | Standalone version — downloads a given month's parquet and runs locally. Verified deterministic across 3 consecutive runs (2,814,351 Silver rows, identical Gold output every time). |
| `databricks_nyc_taxi_etl.py` | Databricks notebook version, parameterized by `year`/`month` widgets. Deployed as the `Run_ETL_Notebook` task. |
| `validate_nyc_taxi_gold.py` | Data-quality gate notebook. Deployed as the `Validate_Gold_Tables` task, set to run only after `Run_ETL_Notebook` succeeds. |

> Note: this project originally scoped Azure Data Factory for orchestration
> (see `pipeline_NYCTaxiETL.json` / `trigger_MonthlySchedule.json` in this
> folder for that design). It was ultimately deployed using **Databricks
> Workflows** instead — simpler to set up since it doesn't require a
> separate ADF resource, Key Vault, or linked services, while still
> providing the same run → validate → alert → schedule pattern. The ADF
> JSON files are kept here as a documented alternative design, not as what
> was actually deployed.

## Setup steps (Databricks Workflows)

1. **Import both notebooks** into your Databricks workspace:
   - `databricks_nyc_taxi_etl.py`
   - `validate_nyc_taxi_gold.py`

2. **Create a Job** (Workflows → Create Job):
   - Task 1: `Run_ETL_Notebook` → runs `databricks_nyc_taxi_etl`, with
     `year`/`month` parameters set (e.g. `2025`/`01`)
   - Task 2: `Validate_Gold_Tables` → runs `validate_nyc_taxi_gold`, with
     `expected_min_rows` set to `1000000`, dependent on Task 1 succeeding

3. **Add a schedule**: Job → Schedule tab → monthly, on a day after the TLC
   typically publishes the prior-prior month's data (this project uses the
   5th of the month).

4. **Add a failure notification**: Job → Notifications tab → "On failure" →
   your email.

5. **Verify**: Catalog → `workspace.default` should show
   `bronze_yellow_taxi_trips`, `silver_yellow_taxi_trips`,
   `gold_revenue_by_zone_hour`, and `gold_trip_duration_by_dow` as Delta
   tables after a successful run.

## Known limitation worth noting

Databricks Workflows' schedule trigger doesn't have ADF's built-in relative
date math (`addMonths(trigger().scheduledTime, -2)`). The `year`/`month`
job parameters are currently set manually per run rather than computed
automatically from the current date — meaning a scheduled run will keep
processing the same hardcoded month until this is updated. See "Next steps"
below for the fix.

## Design decisions worth calling out (for a resume bullet or interview)

- **`percentile_approx` instead of exact percentiles** — at 3M+ rows per
  group boundary, an exact median requires a full sort; `percentile_approx`
  uses a t-digest sketch to get a statistically negligible error at a
  fraction of the shuffle cost. This is the single biggest change forced by
  scale, not just "more rows."
- **Found and fixed a real data quality bug**: an $863,372.12 fare for a
  1.6-mile trip was skewing an entire zone/hour revenue bucket by
  ~5x. Verified it was a genuine erroneous record (not a legitimate
  airport fare) by inspecting the raw rows directly, then added an
  explicit `fare_amount < 500` ceiling filter — rather than relying on
  it being caught incidentally by the other filters.
- **Verified determinism**: ran the standalone pipeline 3 times against
  the same cached input and confirmed byte-identical Silver row counts and
  Gold output each time — a real production concern is if it also matters
  where the working directory lives (this project found and fixed an
  iCloud Drive sync issue that was silently corrupting the local cached
  file between runs).
- **Task dependency over folding validation into the ETL notebook** —
  keeps "did it run" (Task 1) separate from "was the output correct"
  (Task 2), so the Job's run history shows exactly which one failed.

## Next steps to extend further

- Add a notebook cell that computes `year`/`month` automatically from the
  current date (e.g. `datetime.now() - relativedelta(months=2)`) instead of
  hardcoded job parameters, so the schedule actually processes a new month
  each time it runs
- Switch Bronze ingestion to an Auto Loader-style incremental pattern
  instead of re-downloading the full monthly file each run
- Add a `gold_revenue_by_borough_day` table joining `PULocationID` against
  the public NYC taxi zone lookup table, to make Gold outputs human-readable
  instead of raw location IDs
- Revisit the Azure Data Factory design (`pipeline_NYCTaxiETL.json`) as a
  follow-up if targeting roles that specifically want ADF experience

## Author

**Utkarsh Pandey**
· pandeyutkarsh060@gmail.com
