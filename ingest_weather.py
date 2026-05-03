"""
ingestion/ingest_weather.py
----------------------------
Ingests NYC hourly weather data from the Open-Meteo API (free, no API key)
into the Bronze Iceberg table.

Usage:
    # Ingest weather for a date range
    python ingestion/ingest_weather.py --start 2024-01-01 --end 2024-01-31

API docs: https://open-meteo.com/en/docs/historical-weather-api
"""

import sys, os, argparse, requests
from datetime import datetime, timezone, date
from typing import List, Dict, Any

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType, DateType
)
from loguru import logger

from warehouse.catalog_config import get_spark


# ── Constants ──────────────────────────────────────────────────────────────────
# NYC coordinates
NYC_LAT   = 40.7128
NYC_LON   = -74.0060

API_URL   = "https://archive-api.open-meteo.com/v1/archive"
BRONZE_TABLE = "local.bronze.weather"


# ── Fetch from API ─────────────────────────────────────────────────────────────
def fetch_weather(start_date: str, end_date: str) -> List[Dict[str, Any]]:
    """
    Calls Open-Meteo historical API for NYC.
    Returns a flat list of hourly records.
    """
    params = {
        "latitude":   NYC_LAT,
        "longitude":  NYC_LON,
        "start_date": start_date,
        "end_date":   end_date,
        "hourly": ",".join([
            "temperature_2m",
            "precipitation",
            "windspeed_10m",
            "weathercode",
        ]),
        "timezone": "America/New_York",
    }

    logger.info(f"Fetching weather: {start_date} → {end_date}")
    response = requests.get(API_URL, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    hourly = data["hourly"]
    records = []
    for i, ts_str in enumerate(hourly["time"]):
        records.append({
            "timestamp_utc":    ts_str,
            "temperature_c":    hourly["temperature_2m"][i],
            "precipitation_mm": hourly["precipitation"][i],
            "windspeed_kmh":    hourly["windspeed_10m"][i],
            "weathercode":      hourly["weathercode"][i],
        })

    logger.info(f"Fetched {len(records):,} hourly weather records")
    return records


# ── Build Spark DataFrame ──────────────────────────────────────────────────────
def build_dataframe(spark: SparkSession, records: List[Dict]) -> object:
    """Convert API records to a typed Spark DataFrame."""
    df = spark.createDataFrame(records)

    df = (
        df
        .withColumn(
            "timestamp_utc",
            F.to_timestamp("timestamp_utc", "yyyy-MM-dd'T'HH:mm").cast(TimestampType())
        )
        .withColumn("temperature_c",    F.col("temperature_c").cast(DoubleType()))
        .withColumn("precipitation_mm", F.col("precipitation_mm").cast(DoubleType()))
        .withColumn("windspeed_kmh",    F.col("windspeed_kmh").cast(DoubleType()))
        .withColumn("weathercode",      F.col("weathercode").cast(IntegerType()))
        .withColumn("ingestion_date",   F.current_date().cast(DateType()))
        .withColumn("ingestion_ts",
                    F.lit(datetime.now(timezone.utc)).cast(TimestampType()))
    )

    return df


# ── Write to Bronze ────────────────────────────────────────────────────────────
def write_to_bronze(df, start_date: str, end_date: str) -> None:
    logger.info(f"Writing weather to {BRONZE_TABLE}")

    (
        df.write
        .format("iceberg")
        .mode("overwrite")
        .option("overwrite-mode", "dynamic")
        .saveAsTable(BRONZE_TABLE)
    )

    count = df.sparkSession.sql(
        f"SELECT COUNT(*) AS cnt FROM {BRONZE_TABLE}"
    ).collect()[0]["cnt"]

    logger.success(f"Written {count:,} weather rows to Bronze")


# ── Entry point ────────────────────────────────────────────────────────────────
def parse_args():
    parser = argparse.ArgumentParser(
        description="Ingest NYC weather data to Bronze Iceberg table"
    )
    parser.add_argument("--start", required=True, help="Start date YYYY-MM-DD")
    parser.add_argument("--end",   required=True, help="End date YYYY-MM-DD")
    return parser.parse_args()


if __name__ == "__main__":
    args    = parse_args()
    spark   = get_spark("WeatherIngestion")
    records = fetch_weather(args.start, args.end)
    df      = build_dataframe(spark, records)
    write_to_bronze(df, args.start, args.end)

    logger.info("Sample weather data:")
    spark.sql(f"""
        SELECT
            DATE(timestamp_utc) AS weather_date,
            ROUND(AVG(temperature_c), 1)    AS avg_temp_c,
            ROUND(SUM(precipitation_mm), 1) AS total_precip_mm
        FROM {BRONZE_TABLE}
        GROUP BY DATE(timestamp_utc)
        ORDER BY weather_date
        LIMIT 10
    """).show()

    spark.stop()
