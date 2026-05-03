"""
quality/run_quality_checks.py
------------------------------
Runs Great Expectations data quality checks on Bronze taxi data.
Pipeline halts and raises an exception if critical expectations fail.

Usage:
    python quality/run_quality_checks.py --date 2024-01-01
"""

import sys, os, argparse
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from loguru import logger

from warehouse.catalog_config import get_spark


BRONZE_TABLE = "local.bronze.taxi_trips"


def run_taxi_quality_checks(check_date: str) -> bool:
    """
    Runs GE expectations against a Bronze partition.
    Returns True if all critical checks pass, raises on failure.

    Design note: We run checks AFTER writing to Bronze (not before) so we get
    an auditable record of what landed. The pipeline stops before Silver
    if critical checks fail — Silver always contains clean data.
    """
    spark = get_spark("DataQualityChecks")

    logger.info(f"Loading Bronze partition: {check_date}")
    df = spark.sql(f"""
        SELECT * FROM {BRONZE_TABLE}
        WHERE ingestion_date = '{check_date}'
    """)

    row_count = df.count()
    logger.info(f"Rows to validate: {row_count:,}")

    if row_count == 0:
        raise ValueError(
            f"No data found in Bronze for date {check_date}. "
            "Run ingestion first."
        )

    # Convert to pandas for GE (acceptable for quality checks — not transformation)
    pdf = df.toPandas()
    spark.stop()

    # ── GE context & dataset ───────────────────────────────────────────────────
    context = gx.get_context()

    validator = context.sources.add_or_update_pandas(
        name="bronze_taxi"
    ).add_dataframe_asset(
        name=f"taxi_{check_date}"
    ).get_batch_list_from_batch_request(
        gx.core.batch.BatchRequest(
            datasource_name="bronze_taxi",
            data_asset_name=f"taxi_{check_date}",
            options={"dataframe": pdf}
        )
    )

    # Use the simpler pandas validator directly
    import great_expectations as gx
    validator = gx.from_pandas(pdf)

    results = {}

    # ── Expectations ───────────────────────────────────────────────────────────

    # 1. Row count — warn if suspiciously low (data feed issue)
    results["row_count"] = validator.expect_table_row_count_to_be_between(
        min_value=10_000,   # a month with <10k trips = something is wrong
        max_value=5_000_000
    )

    # 2. No nulls on mandatory fields
    for col in ["pickup_datetime", "dropoff_datetime", "fare_amount"]:
        results[f"not_null_{col}"] = validator.expect_column_values_to_not_be_null(col)

    # 3. Fare amount range
    results["fare_range"] = validator.expect_column_values_to_be_between(
        "fare_amount", min_value=0, max_value=500,
        mostly=0.999   # allow 0.1% outliers — don't halt for a handful of edge cases
    )

    # 4. Passenger count range
    results["passenger_range"] = validator.expect_column_values_to_be_between(
        "passenger_count", min_value=1, max_value=9, mostly=0.99
    )

    # 5. Trip distance range
    results["distance_range"] = validator.expect_column_values_to_be_between(
        "trip_distance", min_value=0, max_value=200, mostly=0.999
    )

    # 6. Payment type accepted values (1=Credit, 2=Cash, 3=No charge, 4=Dispute)
    results["payment_type"] = validator.expect_column_values_to_be_in_set(
        "payment_type", value_set=[1, 2, 3, 4, 5, 6], mostly=0.99
    )

    # 7. Pickup datetime is not in the future
    results["datetime_not_future"] = validator.expect_column_values_to_be_between(
        "pickup_datetime",
        max_value=str(check_date) + " 23:59:59",
        mostly=0.999
    )

    # ── Evaluate results ───────────────────────────────────────────────────────
    critical_checks = [
        "not_null_pickup_datetime",
        "not_null_dropoff_datetime",
        "not_null_fare_amount",
        "row_count",
    ]

    all_passed   = True
    critical_failed = []

    logger.info("\n── Data Quality Results ──────────────────────────────")
    for check_name, result in results.items():
        success = result["success"]
        status  = "✅ PASS" if success else "❌ FAIL"
        logger.info(f"  {status}  {check_name}")

        if not success:
            all_passed = False
            if check_name in critical_checks:
                critical_failed.append(check_name)

    logger.info("─────────────────────────────────────────────────────\n")

    if critical_failed:
        raise RuntimeError(
            f"CRITICAL data quality checks failed: {critical_failed}. "
            f"Pipeline halted. Bronze data for {check_date} must be investigated "
            f"before Silver transformation can proceed."
        )

    if not all_passed:
        logger.warning(
            "Some non-critical checks failed. Pipeline will continue but "
            "review the results above before promoting to production."
        )

    logger.success(f"Data quality checks passed for {check_date}")
    return all_passed


def parse_args():
    parser = argparse.ArgumentParser(description="Run DQ checks on Bronze taxi data")
    parser.add_argument("--date", required=True, help="Partition date YYYY-MM-DD")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_taxi_quality_checks(args.date)
