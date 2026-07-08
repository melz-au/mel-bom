# Databricks notebook source
# DBTITLE 1,SILO Daily Rainfall Ingestion — SA Stations
# MAGIC %md
# MAGIC # SILO Daily Rainfall Ingestion — SA Stations
# MAGIC Fetches daily rainfall data from the SILO API (longpaddock.qld.gov.au) for one or more South Australian BOM stations and lands results in Bronze as a Delta table.
# MAGIC
# MAGIC **SILO API**: `PatchedPointDataset.php` — observed station data, infilled where missing. Requires a valid email address as the username parameter (no key needed).
# MAGIC
# MAGIC **Run modes**
# MAGIC | Mode | When to use |
# MAGIC |------|-------------|
# MAGIC | `backfill` | First load — pulls a long date range per station |
# MAGIC | `incremental` | Scheduled daily — pulls yesterday's data only |
# MAGIC
# MAGIC **Reference**: https://www.longpaddock.qld.gov.au/silo/api-documentation/

# COMMAND ----------

# DBTITLE 1,0. Parameters
# MAGIC %md
# MAGIC ## 0. Parameters
# MAGIC Drive via DAB `parameters` block or Databricks widgets.

# COMMAND ----------

# DBTITLE 1,Widgets
dbutils.widgets.text("run_mode",        "backfill",     "Run mode (backfill | incremental)")
dbutils.widgets.text("start_date",      "20230708",     "Backfill start date (yyyyMMdd)")
dbutils.widgets.text("end_date",        "",             "End date override (yyyyMMdd, blank = yesterday)")
dbutils.widgets.text("station_ids",     "023090,023034,022801,023750,023817,023891,023373,023857,024024,024048,019031,018096,018012",
                                                        "Comma-separated BOM station IDs")
dbutils.widgets.text("silo_email",      "melissa.slattery@sawater.com.au", "Your email for SILO API (required)")
dbutils.widgets.text("bronze_table",    "saw_dev_uat_ai_ml_dbw_poc001_7405613552541088.dev_melissaslattery_bom_bronze.silo_rainfall_raw",
                                                        "Target Unity Catalog table (catalog.schema.table)")
dbutils.widgets.text("request_delay_s", "1",            "Seconds to pause between station requests")

# COMMAND ----------

# DBTITLE 1,1. Imports & config
# MAGIC %md
# MAGIC ## 1. Imports & config

# COMMAND ----------

# DBTITLE 1,Imports and config
import requests
import time
import json
from datetime import datetime, timedelta, date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, DateType
)

spark = SparkSession.builder.getOrCreate()

# --- Resolve parameters ---
RUN_MODE        = dbutils.widgets.get("run_mode").strip().lower()
START_DATE_STR  = dbutils.widgets.get("start_date").strip()
END_DATE_STR    = dbutils.widgets.get("end_date").strip()
STATION_IDS     = [s.strip() for s in dbutils.widgets.get("station_ids").split(",") if s.strip()]
SILO_EMAIL      = dbutils.widgets.get("silo_email").strip()  # Ensure this widget is set to a valid email address before running the script.
BRONZE_TABLE    = dbutils.widgets.get("bronze_table").strip()
REQUEST_DELAY   = int(dbutils.widgets.get("request_delay_s").strip() or "1")

SILO_BASE_URL   = "https://www.longpaddock.qld.gov.au/cgi-bin/silo/PatchedPointDataset.php"

# Resolve dates
yesterday = (date.today() - timedelta(days=1)).strftime("%Y%m%d")

if RUN_MODE == "backfill":
    fetch_start = START_DATE_STR
    fetch_end   = END_DATE_STR or yesterday
else:  # incremental
    fetch_start = END_DATE_STR or yesterday
    fetch_end   = END_DATE_STR or yesterday

assert SILO_EMAIL and SILO_EMAIL != "user@example.com", "silo_email widget must be set to your actual email address — SILO requires a valid email."
assert STATION_IDS, "station_ids widget must not be empty."

print(f"Run mode  : {RUN_MODE}")
print(f"Date range: {fetch_start} → {fetch_end}")
print(f"Stations  : {STATION_IDS}")
print(f"Target    : {BRONZE_TABLE}")

# COMMAND ----------

# DBTITLE 1,2. SA station reference
# MAGIC %md
# MAGIC ## 2. SA station reference
# MAGIC Common SA BOM station IDs. Extend as needed — SILO covers ~8,000 stations nationally.

# COMMAND ----------

# DBTITLE 1,SA station lookup
SA_STATIONS = {
    # Adelaide metro
    "023090": "Adelaide (Kent Town)",
    "023034": "Adelaide Airport",
    # Adelaide Hills / Barossa
    "022801": "Mt Lofty",
    "023750": "Uraidla",
    "023817": "Mount Crawford",
    "023891": "Kuitpo Forest Reserve",
    "023373": "Nuriootpa",
    # Fleurieu Peninsula
    "023857": "Strathalbyn",
    # Clare Valley / mid-north
    "024024": "Clare",
    # Riverland
    "024048": "Renmark",
    # Upper Spencer Gulf
    "019031": "Port Augusta",
    # Eyre Peninsula
    "018096": "Port Lincoln",
    # Far west
    "018012": "Ceduna",
}

# COMMAND ----------

# DBTITLE 1,3. Fetch from SILO
# MAGIC %md
# MAGIC ## 3. Fetch from SILO

# COMMAND ----------

# DBTITLE 1,fetch_silo_station function
def fetch_silo_station(station_id: str, start: str, end: str, email: str) -> list[dict]:
    """
    Fetch daily rainfall (and supporting variables) for one station from SILO.

    Returns a flat list of daily records ready for DataFrame creation.
    comment=R  requests rainfall only; swap for 'all' to get all variables.
    Source codes: 0=observed, 25=interpolated/infilled — keep for data quality flagging.
    """
    params = {
        "station":  station_id,
        "start":    start,
        "finish":   end,
        "format":   "json",
        "comment":  "R",
        "username": email,
    }

    resp = requests.get(SILO_BASE_URL, params=params, timeout=60)
    resp.raise_for_status()

    payload = resp.json()

    station_meta = payload.get("station", {})
    records = []

    for day in payload.get("data", []):
        rain_val    = None
        rain_source = None
        for var in day.get("variables", []):
            if var.get("variable_code") == "daily_rain":
                rain_val    = var.get("value")
                rain_source = var.get("source")

        records.append({
            "station_id":       str(station_id),
            "station_name":     station_meta.get("name"),
            "latitude":         station_meta.get("latitude"),
            "longitude":        station_meta.get("longitude"),
            "elevation_m":      station_meta.get("elevation"),
            "obs_date":         day.get("date"),
            "rainfall_mm":      float(rain_val) if rain_val is not None else None,
            "silo_source_code": int(rain_source) if rain_source is not None else None,
        })

    return records

# COMMAND ----------

# DBTITLE 1,Fetch loop
all_records = []
failed_stations = []

for station_id in STATION_IDS:
    label = SA_STATIONS.get(station_id, station_id)
    print(f"Fetching station {station_id} ({label})...")
    try:
        records = fetch_silo_station(station_id, fetch_start, fetch_end, SILO_EMAIL)
        print(f"  → {len(records)} days retrieved")
        all_records.extend(records)
    except Exception as e:
        print(f"  ✗ Failed: {e}")
        failed_stations.append(station_id)
    time.sleep(REQUEST_DELAY)

print(f"\nTotal records fetched: {len(all_records)}")
if failed_stations:
    print(f"Failed stations: {failed_stations}")

# COMMAND ----------

# DBTITLE 1,4. Build DataFrame and add ingestion metadata
# MAGIC %md
# MAGIC ## 4. Build DataFrame and add ingestion metadata

# COMMAND ----------

# DBTITLE 1,Build DataFrame
schema = StructType([
    StructField("station_id",       StringType(),  False),
    StructField("station_name",     StringType(),  True),
    StructField("latitude",         DoubleType(),  True),
    StructField("longitude",        DoubleType(),  True),
    StructField("elevation_m",      DoubleType(),  True),
    StructField("obs_date",         StringType(),  True),
    StructField("rainfall_mm",      DoubleType(),  True),
    StructField("silo_source_code", IntegerType(), True),
])

df_raw = spark.createDataFrame(all_records, schema=schema)

df = (df_raw
    .withColumn("obs_date",         F.to_date("obs_date", "yyyy-MM-dd"))
    .withColumn("is_observed",      F.col("silo_source_code") == 0)
    .withColumn("_ingested_at",     F.current_timestamp())
    .withColumn("_run_mode",        F.lit(RUN_MODE))
    .withColumn("_source",          F.lit("SILO PatchedPointDataset"))
    .withColumn("_fetch_start",     F.lit(fetch_start))
    .withColumn("_fetch_end",       F.lit(fetch_end))
)

display(df.orderBy("station_id", "obs_date"))

# COMMAND ----------

# DBTITLE 1,5. Write to Bronze
# MAGIC %md
# MAGIC ## 5. Write to Bronze (merge to avoid duplicates on reruns)
# MAGIC
# MAGIC Using `MERGE` on `(station_id, obs_date)` so reruns and overlapping incremental windows are idempotent. SILO can revise historical values, so we also update existing rows rather than silently skipping them.

# COMMAND ----------

# DBTITLE 1,Write to Bronze
catalog_schema = ".".join(BRONZE_TABLE.split(".")[:2])
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_schema}")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
        station_id       STRING       NOT NULL  COMMENT 'BOM station number',
        station_name     STRING                 COMMENT 'Station display name from SILO',
        latitude         DOUBLE                 COMMENT 'Station latitude (WGS84)',
        longitude        DOUBLE                 COMMENT 'Station longitude (WGS84)',
        elevation_m      DOUBLE                 COMMENT 'Station elevation in metres',
        obs_date         DATE         NOT NULL  COMMENT 'Observation date (ACST)',
        rainfall_mm      DOUBLE                 COMMENT 'Daily rainfall total (mm)',
        silo_source_code INT                    COMMENT 'SILO source code: 0=observed, >0=infilled',
        is_observed      BOOLEAN                COMMENT 'True when data is from station instrument',
        _ingested_at     TIMESTAMP              COMMENT 'Pipeline ingestion timestamp',
        _run_mode        STRING                 COMMENT 'backfill or incremental',
        _source          STRING                 COMMENT 'Data source identifier',
        _fetch_start     STRING                 COMMENT 'API fetch window start',
        _fetch_end       STRING                 COMMENT 'API fetch window end'
    )
    USING DELTA
    COMMENT 'Bronze: raw daily rainfall from SILO (BOM station network), SA stations.'
    PARTITIONED BY (station_id)
    TBLPROPERTIES (
        'delta.enableChangeDataFeed' = 'true'
    )
""")

df.createOrReplaceTempView("silo_incoming")

merge_result = spark.sql(f"""
    MERGE INTO {BRONZE_TABLE} AS target
    USING silo_incoming AS source
        ON target.station_id = source.station_id
       AND target.obs_date   = source.obs_date
    WHEN MATCHED AND (
            target.rainfall_mm      != source.rainfall_mm
         OR target.silo_source_code != source.silo_source_code
        ) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

print("Merge complete.")
display(merge_result)
