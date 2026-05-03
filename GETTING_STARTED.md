# Getting Started — Run Your First Pipeline in 30 Minutes

This guide takes you from zero to a working Bronze ingestion with Iceberg.

---

## Prerequisites

Check you have these before starting:

```bash
python --version    # Need 3.11+
java -version       # Need Java 11+ (required by Spark)
git --version
```

**Install Java if missing:**
- Mac:   `brew install openjdk@11`
- Linux: `sudo apt install openjdk-11-jdk`
- Windows: Download from https://adoptium.net

---

## Step 1 — Clone and install

```bash
git clone https://github.com/YOUR_USERNAME/medallion-lakehouse.git
cd medallion-lakehouse

python -m venv .venv
source .venv/bin/activate      # Mac/Linux
# .venv\Scripts\activate       # Windows

make install
```

> First install downloads PySpark (~300MB). This takes 2–3 minutes once,
> then it's cached.

---

## Step 2 — Initialise the Iceberg catalog

```bash
make init-catalog
```

This creates the `data/warehouse/` folder structure and registers
Bronze, Silver, and Gold Iceberg tables.

Expected output:
```
INFO  | Starting SparkSession: CreateTables
INFO  | Creating Bronze tables...
SUCCESS | Bronze tables created
INFO  | Creating Silver tables...
SUCCESS | Silver tables created
INFO  | Creating Gold tables...
SUCCESS | All tables initialised — ready to ingest!
```

> First run downloads Iceberg JARs from Maven (~50MB). Cached after.

---

## Step 3 — Ingest your first month of taxi data

```bash
make ingest-taxi YEAR=2024 MONTHS=1
```

This will:
1. Download `yellow_tripdata_2024-01.parquet` from NYC TLC (~100MB)
2. Enforce schema and filter invalid rows
3. Write to `local.bronze.taxi_trips` partitioned by `ingestion_date`
4. Print a summary of what was written

Expected output:
```
INFO  | Downloading: https://d37ci6vzurychx.cloudfront.net/...
SUCCESS | Downloaded 98.3 MB
INFO  | Bronze filter: kept 2,964,623 rows, dropped 1,204 (0.0%)
SUCCESS | Written 2,964,623 rows to Bronze for 2024-01-01
```

---

## Step 4 — Ingest weather data

```bash
make ingest-weather START_DATE=2024-01-01 END_DATE=2024-01-31
```

This calls the Open-Meteo API (free, no key needed) and writes
hourly NYC weather records to `local.bronze.weather`.

---

## Step 5 — Run data quality checks

```bash
make quality-check CHECK_DATE=2024-01-01
```

Expected output:
```
── Data Quality Results ──────────────────────────────
  ✅ PASS  row_count
  ✅ PASS  not_null_pickup_datetime
  ✅ PASS  not_null_dropoff_datetime
  ✅ PASS  not_null_fare_amount
  ✅ PASS  fare_range
  ✅ PASS  passenger_range
  ✅ PASS  distance_range
  ✅ PASS  payment_type
─────────────────────────────────────────────────────
SUCCESS | Data quality checks passed for 2024-01-01
```

---

## Step 6 — Query your Bronze data

Open a Python shell:

```python
from warehouse.catalog_config import get_spark
spark = get_spark()

# Check what's in Bronze
spark.sql("""
    SELECT
        ingestion_date,
        COUNT(*)                     AS total_trips,
        ROUND(AVG(fare_amount), 2)   AS avg_fare,
        ROUND(AVG(trip_distance), 2) AS avg_distance_miles
    FROM local.bronze.taxi_trips
    GROUP BY ingestion_date
""").show()

# Iceberg time-travel — see the snapshot history
spark.sql("""
    SELECT * FROM local.bronze.taxi_trips.history
""").show()
```

---

## Step 7 — Run unit tests

```bash
make test
```

---

## What's next?

- **Add more months:** `make ingest-taxi YEAR=2024 MONTHS="1 2 3"`
- **Silver transformations:** Set up dbt (`cd transform && dbt run`)
- **Explore with DuckDB:** Install DuckDB and query Iceberg files directly
  ```python
  import duckdb
  # DuckDB can read Iceberg files natively — great for local exploration
  ```

---

## Troubleshooting

**`java.lang.OutOfMemoryError`**
Reduce Spark memory in `warehouse/catalog_config.py`:
```python
.config("spark.driver.memory", "1g")
```

**`Connection refused` downloading taxi file**
The TLC CDN is occasionally slow. Try again or download manually:
```
https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
```
Place the file in `data/raw/taxi/` — the script detects it and skips download.

**`Module not found` errors**
Make sure your virtual environment is activated:
```bash
source .venv/bin/activate
```
