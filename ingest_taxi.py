"""
ingestion/ingest_taxi.py
-------------------------
Ingests NYC Taxi trip data (Parquet) into the Bronze Iceberg table.

Data source: NYC TLC Trip Record Data (public domain)
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Usage:
    # Ingest a specific month
    python ingestion/ingest_taxi.py --year 2024 --month 1

    # Ingest multiple months
    python ingestion/ingest_taxi.py --year 2024 --month 1 2 3

Design decisions:
    - Downloads directly from TLC's public S3 bucket (no account needed)
    - Enforces schema at read time — rejects malformed files early
    - Appends to Bronze with ingestion metadata columns
    - Idempotent: re-running the same month overwrites that partition only
    - Applies basic range filters to drop clearly invalid rows before Bronze
      (fare < 0, impossible distances) — Bronze is raw but not garbage
"""

import sys, os, argparse, requests, tempfile
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, TimestampType,
    DoubleType, DateType
)
from loguru import logger

from warehouse.catalog_config import get_spark
from ingestion.schema.taxi_schema import BRONZE_SCHEMA, COLUMN_MAP


# ── Constants ──────────────────────────────────────────────────────────────────
TLC_BASE_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_{year}-{month:02d}.parquet"
)
BRONZE_TABLE  = "local.bronze.taxi_trips"
DOWNLOAD_DIR  = Path("data/raw/taxi")


# ── Download ───────────────────────────────────────────────────────────────────
def download_taxi_file(year: int, month: int) -> Path:
    """Download parquet file from TLC CDN. Skip if already cached locally."""
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    dest = DOWNLOAD_DIR / f"yellow_tripdata_{year}-{month:02d}.parquet"

    if dest.exists():
        logger.info(f"Cache hit — skipping download: {dest}")
        return dest

    url = TLC_BASE_URL.format(year=year, month=month)
    logger.info(f"Downloading: {url}")

    response = requests.get(url, stream=True, timeout=120)
    response.raise_for_status()

    with open(dest, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    size_mb = dest.stat().st_size / 1024 / 1024
    logger.success(f"Downloaded {size_mb:.1f} MB → {dest}")
    return dest


# ── Schema enforcement ─────────────────────────────────────────────────────────
def read_and_enforce_schema(spark: SparkSession, file_path: Path) -> DataFrame:
    """
    Read parquet and enforce Bronze schema.
    - Renames columns to standard names (TLC changes column names across years)
    - Casts to expected types
    - Drops rows missing mandatory fields
    """
    logger.info(f"Reading: {file_path}")
    raw = spark.read.parquet(str(file_path))

    logger.debug(f"Raw schema: {raw.columns}")

    # Rename columns to standard names
    for raw_col, std_col in COLUMN_MAP.items():
        if raw_col in raw.columns:
            raw = raw.withColumnRenamed(raw_col, std_col)

    # Select only the columns we care about (schema projection)
    available = [f.name for f in BRONZE_SCHEMA.fields if f.name in raw.columns]
    missing   = [f.name for f in BRONZE_SCHEMA.fields
                 if f.name not in raw.columns and not f.nullable]

    if missing:
        raise ValueError(
            f"Required columns missing from source file: {missing}. "
            f"Available: {raw.columns}"
        )

    df = raw.select(available)

    # Cast to enforced types
    for field in BRONZE_SCHEMA.fields:
        if field.name in df.columns:
            df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))

    return df


# ── Basic Bronze-level filtering ───────────────────────────────────────────────
def apply_bronze_filters(df: DataFrame) -> DataFrame:
    """
    Remove only clearly invalid rows at Bronze.
    Bronze = raw, but not garbage. We keep anomalies (high fares, long trips)
    because those are Silver's job to handle via business rules.
    """
    before = df.count()

    df = df.filter(
        F.col("fare_amount").isNotNull() &
        F.col("pickup_datetime").isNotNull() &
        F.col("dropoff_datetime").isNotNull() &
        (F.col("fare_amount") >= 0) &            # negative fares = corrupt data
        (F.col("trip_distance") >= 0) &
        (F.col("total_amount") >= 0) &
        (F.col("passenger_count") > 0) &
        (F.col("passenger_count") <= 9) &        # max legal NYC taxi capacity
        (F.col("pickup_datetime") < F.col("dropoff_datetime"))  # time sanity
    )

    after = df.count()
    dropped = before - after
    logger.info(f"Bronze filter: kept {after:,} rows, dropped {dropped:,} ({dropped/before*100:.1f}%)")
    return df


# ── Add ingestion metadata ─────────────────────────────────────────────────────
def add_ingestion_metadata(df: DataFrame, ingestion_date: date) -> DataFrame:
    """Add standard ingestion audit columns."""
    return df.withColumn(
        "ingestion_date", F.lit(ingestion_date).cast(DateType())
    ).withColumn(
        "ingestion_ts", F.lit(datetime.now(timezone.utc)).cast(TimestampType())
    )


# ── Write to Bronze ────────────────────────────────────────────────────────────
def write_to_bronze(df: DataFrame, year: int, month: int) -> None:
    """
    Write to Bronze Iceberg table.
    Strategy: overwrite the specific ingestion_date partition (idempotent).
    Re-running the same month replaces that partition — no duplicates.
    """
    ingestion_date = date(year, month, 1)

    logger.info(f"Writing to {BRONZE_TABLE} partition: {ingestion_date}")

    (
        df.write
        .format("iceberg")
        .mode("overwrite")
        .option("overwrite-mode", "dynamic")        # partition-level overwrite only
        .saveAsTable(BRONZE_TABLE)
    )

    # Verify write
    count = df.sparkSession.sql(
        f"SELECT COUNT(*) as cnt FROM {BRONZE_TABLE} "
        f"WHERE ingestion_date = '{ingestion_date}'"
    ).collect()[0]["cnt"]

    logger.success(f"Written {count:,} rows to Bronze for {ingestion_date}")


# ── Orchestrate one month ──────────────────────────────────────────────────────
def ingest_month(spark: SparkSession, year: int, month: int) -> None:
    logger.info(f"━━━ Ingesting {year}-{month:02d} ━━━")

    file_path      = download_taxi_file(year, month)
    df             = read_and_enforce_schema(spark, file_path)
    df             = apply_bronze_filters(df)
    df             = add_ingestion_metadata(df, ingestion_date=date(year, month, 1))

    write_to_bronze(df, year, month)

    logger.success(f"━━━ Completed {year}-{month:02d} ━━━\n")


# ── Entry point ────────────────────────────────────────────────────────────────
def parse_args():
    parser = argparse.ArgumentParser(
        description="Ingest NYC Taxi data to Bronze Iceberg table"
    )
    parser.add_argument("--year",  type=int, required=True, help="e.g. 2024")
    parser.add_argument("--month", type=int, nargs="+", required=True,
                        help="e.g. 1 2 3 (space-separated)")
    return parser.parse_args()


if __name__ == "__main__":
    args  = parse_args()
    spark = get_spark("TaxiIngestion")

    for month in args.month:
        ingest_month(spark, args.year, month)

    # Quick summary query
    logger.info("Bronze table summary:")
    spark.sql(f"""
        SELECT
            ingestion_date,
            COUNT(*)         AS total_rows,
            ROUND(SUM(fare_amount), 2) AS total_fare,
            ROUND(AVG(trip_distance), 2) AS avg_distance
        FROM {BRONZE_TABLE}
        GROUP BY ingestion_date
        ORDER BY ingestion_date
    """).show()

    spark.stop()
