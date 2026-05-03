"""
warehouse/create_tables.py
---------------------------
Creates Bronze, Silver, and Gold Iceberg tables.
Run once before ingestion:  python warehouse/create_tables.py
"""

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from warehouse.catalog_config import get_spark
from loguru import logger


def create_all_tables(spark) -> None:

    # ── BRONZE ─────────────────────────────────────────────────────────────────
    logger.info("Creating Bronze tables...")

    spark.sql("""
        CREATE DATABASE IF NOT EXISTS local.bronze
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS local.bronze.taxi_trips (
            vendor_id          INT,
            pickup_datetime    TIMESTAMP,
            dropoff_datetime   TIMESTAMP,
            passenger_count    INT,
            trip_distance      DOUBLE,
            pickup_location_id INT,
            dropoff_location_id INT,
            payment_type       INT,
            fare_amount        DOUBLE,
            tip_amount         DOUBLE,
            total_amount       DOUBLE,
            ingestion_date     DATE,       -- partition column
            ingestion_ts       TIMESTAMP   -- when this record was loaded
        )
        USING iceberg
        PARTITIONED BY (ingestion_date)
        TBLPROPERTIES (
            'write.format.default'            = 'parquet',
            'write.parquet.compression-codec' = 'snappy',
            'history.expire.max-snapshot-age-ms' = '604800000'  -- 7 days
        )
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS local.bronze.weather (
            timestamp_utc   TIMESTAMP,
            temperature_c   DOUBLE,
            precipitation_mm DOUBLE,
            windspeed_kmh   DOUBLE,
            weathercode     INT,
            ingestion_date  DATE,
            ingestion_ts    TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (ingestion_date)
    """)

    logger.success("Bronze tables created")

    # ── SILVER ─────────────────────────────────────────────────────────────────
    logger.info("Creating Silver tables...")

    spark.sql("CREATE DATABASE IF NOT EXISTS local.silver")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS local.silver.taxi_trips (
            trip_id             STRING,    -- surrogate key: md5 of key fields
            vendor_id           INT,
            pickup_datetime     TIMESTAMP,
            dropoff_datetime    TIMESTAMP,
            trip_duration_mins  DOUBLE,
            passenger_count     INT,
            trip_distance_miles DOUBLE,
            pickup_location_id  INT,
            dropoff_location_id INT,
            payment_type        STRING,    -- decoded: Cash/Card/etc
            fare_amount         DOUBLE,
            tip_amount          DOUBLE,
            total_amount        DOUBLE,
            tip_pct             DOUBLE,    -- derived: tip / fare
            trip_date           DATE,      -- partition column
            processed_ts        TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (trip_date)
        TBLPROPERTIES (
            'write.target-file-size-bytes' = '134217728'  -- 128MB target files
        )
    """)

    logger.success("Silver tables created")

    # ── GOLD ───────────────────────────────────────────────────────────────────
    logger.info("Creating Gold tables...")

    spark.sql("CREATE DATABASE IF NOT EXISTS local.gold")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS local.gold.daily_kpis (
            trip_date          DATE,
            total_trips        LONG,
            total_revenue      DOUBLE,
            avg_fare           DOUBLE,
            avg_trip_distance  DOUBLE,
            avg_tip_pct        DOUBLE,
            avg_duration_mins  DOUBLE,
            processed_ts       TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (trip_date)
    """)

    logger.success("Gold tables created")
    logger.success("All tables initialised — ready to ingest!")


if __name__ == "__main__":
    spark = get_spark("CreateTables")
    create_all_tables(spark)
    spark.stop()
