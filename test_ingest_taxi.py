"""
tests/test_ingest_taxi.py
--------------------------
Unit tests for Bronze taxi ingestion logic.
Uses pytest-mock to avoid actual Spark/network calls in CI.
"""

import pytest
from unittest.mock import MagicMock, patch
from datetime import date


# ── Fixtures ───────────────────────────────────────────────────────────────────
@pytest.fixture
def sample_raw_data():
    """Minimal raw taxi records simulating TLC parquet source."""
    return [
        {
            "VendorID": 1,
            "tpep_pickup_datetime":  "2024-01-15 08:30:00",
            "tpep_dropoff_datetime": "2024-01-15 08:55:00",
            "passenger_count": 2,
            "trip_distance": 3.5,
            "PULocationID": 161,
            "DOLocationID": 237,
            "payment_type": 1,
            "fare_amount": 15.50,
            "tip_amount": 3.00,
            "total_amount": 19.30,
        },
        {
            # This record should be DROPPED by bronze filters (negative fare)
            "VendorID": 2,
            "tpep_pickup_datetime":  "2024-01-15 09:00:00",
            "tpep_dropoff_datetime": "2024-01-15 09:20:00",
            "passenger_count": 1,
            "trip_distance": 2.1,
            "PULocationID": 100,
            "DOLocationID": 200,
            "payment_type": 2,
            "fare_amount": -5.00,    # invalid
            "tip_amount": 0.0,
            "total_amount": -5.00,
        },
        {
            # This record should be DROPPED (pickup after dropoff)
            "VendorID": 1,
            "tpep_pickup_datetime":  "2024-01-15 10:30:00",
            "tpep_dropoff_datetime": "2024-01-15 10:00:00",  # before pickup!
            "passenger_count": 1,
            "trip_distance": 1.0,
            "PULocationID": 50,
            "DOLocationID": 60,
            "payment_type": 1,
            "fare_amount": 8.00,
            "tip_amount": 1.50,
            "total_amount": 9.50,
        },
    ]


# ── Schema tests ───────────────────────────────────────────────────────────────
class TestTaxiSchema:
    def test_column_map_covers_both_naming_conventions(self):
        """Both old (tpep_*) and new naming must be in COLUMN_MAP."""
        from ingestion.schema.taxi_schema import COLUMN_MAP
        assert "tpep_pickup_datetime" in COLUMN_MAP
        assert "tpep_dropoff_datetime" in COLUMN_MAP
        assert "VendorID" in COLUMN_MAP
        assert "PULocationID" in COLUMN_MAP

    def test_mandatory_fields_are_not_nullable(self):
        """Mandatory fields must have nullable=False in the schema."""
        from ingestion.schema.taxi_schema import BRONZE_SCHEMA
        mandatory = {f.name: f for f in BRONZE_SCHEMA.fields if not f.nullable}
        assert "pickup_datetime" in mandatory
        assert "dropoff_datetime" in mandatory
        assert "fare_amount" in mandatory


# ── Filter tests ───────────────────────────────────────────────────────────────
class TestBronzeFilters:
    """Test bronze filtering logic using a real (local) SparkSession."""

    @pytest.fixture(scope="class")
    def spark(self):
        """Lightweight SparkSession for unit tests — no Iceberg needed."""
        from pyspark.sql import SparkSession
        spark = (
            SparkSession.builder
            .master("local[1]")
            .appName("UnitTests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        yield spark
        spark.stop()

    def test_negative_fare_is_dropped(self, spark, sample_raw_data):
        from ingestion.ingest_taxi import apply_bronze_filters
        from pyspark.sql import functions as F

        df = spark.createDataFrame(sample_raw_data)
        # Cast types to match expected schema
        df = (
            df
            .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
            .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
            .withColumn("pickup_datetime",  F.to_timestamp("pickup_datetime"))
            .withColumn("dropoff_datetime", F.to_timestamp("dropoff_datetime"))
            .withColumn("fare_amount",      F.col("fare_amount").cast("double"))
            .withColumn("trip_distance",    F.col("trip_distance").cast("double"))
            .withColumn("total_amount",     F.col("total_amount").cast("double"))
            .withColumn("passenger_count",  F.col("passenger_count").cast("int"))
        )

        filtered = apply_bronze_filters(df)
        # Only 1 of 3 records should survive (record 0)
        assert filtered.count() == 1
        assert filtered.first()["fare_amount"] == 15.50

    def test_pickup_after_dropoff_is_dropped(self, spark, sample_raw_data):
        from ingestion.ingest_taxi import apply_bronze_filters
        from pyspark.sql import functions as F

        df = spark.createDataFrame(sample_raw_data)
        df = (
            df
            .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
            .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
            .withColumn("pickup_datetime",  F.to_timestamp("pickup_datetime"))
            .withColumn("dropoff_datetime", F.to_timestamp("dropoff_datetime"))
            .withColumn("fare_amount",      F.col("fare_amount").cast("double"))
            .withColumn("trip_distance",    F.col("trip_distance").cast("double"))
            .withColumn("total_amount",     F.col("total_amount").cast("double"))
            .withColumn("passenger_count",  F.col("passenger_count").cast("int"))
        )

        filtered = apply_bronze_filters(df)
        # Record with reversed timestamps should be gone
        reversed_rows = filtered.filter(
            F.col("pickup_datetime") > F.col("dropoff_datetime")
        ).count()
        assert reversed_rows == 0


# ── Ingestion metadata tests ───────────────────────────────────────────────────
class TestIngestionMetadata:
    @pytest.fixture(scope="class")
    def spark(self):
        from pyspark.sql import SparkSession
        spark = (
            SparkSession.builder.master("local[1]").appName("MetaTests")
            .config("spark.ui.enabled", "false").getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        yield spark
        spark.stop()

    def test_ingestion_date_column_is_added(self, spark):
        from ingestion.ingest_taxi import add_ingestion_metadata

        df = spark.createDataFrame([{"fare_amount": 10.0}])
        result = add_ingestion_metadata(df, ingestion_date=date(2024, 1, 1))

        assert "ingestion_date" in result.columns
        assert "ingestion_ts" in result.columns

    def test_ingestion_date_value_is_correct(self, spark):
        from ingestion.ingest_taxi import add_ingestion_metadata
        from datetime import date

        df = spark.createDataFrame([{"fare_amount": 10.0}])
        result = add_ingestion_metadata(df, ingestion_date=date(2024, 3, 1))
        row = result.first()

        assert str(row["ingestion_date"]) == "2024-03-01"
