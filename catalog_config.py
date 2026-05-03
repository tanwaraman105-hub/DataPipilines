"""
warehouse/catalog_config.py
----------------------------
Creates a configured SparkSession with the Iceberg catalog pointing at
the local filesystem. Import get_spark() in every ingestion job.
"""

import os
from pyspark.sql import SparkSession
from loguru import logger

# ── Paths ─────────────────────────────────────────────────────────────────────
# All Iceberg data and metadata lives under data/warehouse/
# Change WAREHOUSE_PATH to an S3/ADLS URI when you move to cloud.
ROOT_DIR      = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAREHOUSE_PATH = os.path.join(ROOT_DIR, "data", "warehouse")


def get_spark(app_name: str = "MedallionLakehouse") -> SparkSession:
    """
    Returns a SparkSession configured with:
      - Iceberg extensions and catalog (local filesystem)
      - Sensible local-mode resource limits
      - Hive metastore replaced by Iceberg's Hadoop catalog

    Usage:
        from warehouse.catalog_config import get_spark
        spark = get_spark("MyJob")
    """

    # Iceberg JARs are pulled from Maven at first run (~200MB, cached after).
    iceberg_version = "1.5.2"
    spark_version   = "3.5"

    packages = ",".join([
        f"org.apache.iceberg:iceberg-spark-runtime-{spark_version}_2.12:{iceberg_version}",
        "org.apache.iceberg:iceberg-aws-bundle:1.5.2",   # needed even for local FS
    ])

    logger.info(f"Starting SparkSession: {app_name}")
    logger.info(f"Warehouse path: {WAREHOUSE_PATH}")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")                              # use all local CPU cores

        # ── Iceberg packages ───────────────────────────────────────────────
        .config("spark.jars.packages", packages)

        # ── Iceberg extensions ─────────────────────────────────────────────
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )

        # ── Catalog: 'local' → Hadoop catalog on local filesystem ──────────
        .config("spark.sql.catalog.local",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", WAREHOUSE_PATH)

        # ── Memory: sensible defaults for a laptop ─────────────────────────
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")     # default 200 kills local perf

        # ── Logging: reduce Spark noise ────────────────────────────────────
        .config("spark.ui.showConsoleProgress", "false")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    logger.success("SparkSession ready")
    return spark
