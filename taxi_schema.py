"""
ingestion/schema/taxi_schema.py
--------------------------------
Single source of truth for Bronze taxi schema.
TLC changes column names across years — COLUMN_MAP handles this.
"""

from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, TimestampType, DoubleType, DateType
)

# ── Enforced Bronze schema ─────────────────────────────────────────────────────
BRONZE_SCHEMA = StructType([
    StructField("vendor_id",            IntegerType(),   nullable=True),
    StructField("pickup_datetime",      TimestampType(), nullable=False),  # mandatory
    StructField("dropoff_datetime",     TimestampType(), nullable=False),  # mandatory
    StructField("passenger_count",      IntegerType(),   nullable=True),
    StructField("trip_distance",        DoubleType(),    nullable=True),
    StructField("pickup_location_id",   IntegerType(),   nullable=True),
    StructField("dropoff_location_id",  IntegerType(),   nullable=True),
    StructField("payment_type",         IntegerType(),   nullable=True),
    StructField("fare_amount",          DoubleType(),    nullable=False),  # mandatory
    StructField("tip_amount",           DoubleType(),    nullable=True),
    StructField("total_amount",         DoubleType(),    nullable=True),
    # ingestion_date and ingestion_ts are added by the pipeline, not from source
])

# ── Column name normalisation ──────────────────────────────────────────────────
# TLC has used different column names across years. Map all variants to our
# standard names so the rest of the pipeline never has to care.
COLUMN_MAP = {
    # 2019–2022 naming
    "tpep_pickup_datetime":   "pickup_datetime",
    "tpep_dropoff_datetime":  "dropoff_datetime",
    "PULocationID":           "pickup_location_id",
    "DOLocationID":           "dropoff_location_id",
    "VendorID":               "vendor_id",
    "RatecodeID":             "rate_code_id",

    # 2023+ naming (already normalised in some files)
    "pickup_datetime":        "pickup_datetime",
    "dropoff_datetime":       "dropoff_datetime",
    "pulocationid":           "pickup_location_id",
    "dolocationid":           "dropoff_location_id",
}
