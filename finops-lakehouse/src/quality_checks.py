"""
DATA QUALITY FRAMEWORK
A lightweight, dependency-free validation framework built directly in PySpark
(not Great Expectations -- its 1.x API is heavy for this use case, and a custom
framework better demonstrates the underlying logic).

Each check returns: {check_name, table_name, passed, actual_value, threshold, details}
All results log to a quality_metrics table for historical tracking.

Run: python src/quality_checks.py
"""
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent))
from spark_session import get_spark

SILVER_PATH = str(Path(__file__).parent.parent / "data" / "silver" / "claims")
GOLD_DIR = Path(__file__).parent.parent / "data" / "gold"
METRICS_PATH = str(Path(__file__).parent.parent / "data" / "observability" / "quality_metrics")

RUN_TS = datetime.now(timezone.utc).isoformat()


def _result(check_name, table_name, passed, actual_value, threshold, details=""):
    return {
        "run_ts": RUN_TS,
        "check_name": check_name,
        "table_name": table_name,
        "passed": bool(passed),
        "actual_value": float(actual_value) if actual_value is not None else None,
        "threshold": float(threshold) if threshold is not None else None,
        "details": details,
    }


def check_not_null_rate(df, column, table_name, max_null_rate=0.10):
    total = df.count()
    nulls = df.filter(F.col(column).isNull()).count()
    rate = nulls / total if total > 0 else 0.0
    return _result(
        f"null_rate_{column}", table_name, rate <= max_null_rate, rate, max_null_rate,
        details=f"{nulls}/{total} rows null in '{column}'",
    )


def check_row_count_min(df, table_name, min_rows):
    count = df.count()
    return _result(
        "row_count_minimum", table_name, count >= min_rows, count, min_rows,
        details=f"expected at least {min_rows} rows",
    )


def check_valid_categorical(df, column, table_name, valid_values, max_invalid_rate=0.02):
    total = df.count()
    invalid = df.filter(~F.col(column).isin(valid_values) & F.col(column).isNotNull()).count()
    rate = invalid / total if total > 0 else 0.0
    return _result(
        f"valid_categorical_{column}", table_name, rate <= max_invalid_rate, rate, max_invalid_rate,
        details=f"{invalid}/{total} rows outside {valid_values}",
    )


def check_no_duplicate_keys(df, key_column, table_name):
    total = df.count()
    distinct = df.select(key_column).distinct().count()
    dupes = total - distinct
    return _result(
        f"unique_key_{key_column}", table_name, dupes == 0, dupes, 0,
        details=f"{dupes} duplicate '{key_column}' values found",
    )


def check_positive_amount(df, column, table_name, max_negative_rate=0.0):
    total = df.count()
    negative = df.filter(F.col(column) < 0).count()
    rate = negative / total if total > 0 else 0.0
    return _result(
        f"non_negative_{column}", table_name, rate <= max_negative_rate, rate, max_negative_rate,
        details=f"{negative}/{total} rows negative in '{column}'",
    )


def run_all_checks(spark):
    silver = spark.read.option("mergeSchema", "true").parquet(SILVER_PATH)
    gold_daily = spark.read.parquet(str(GOLD_DIR / "claims_summary_daily"))

    results = [
        check_row_count_min(silver, "silver.claims", min_rows=1000),
        check_no_duplicate_keys(silver, "claim_id", "silver.claims"),
        check_not_null_rate(silver, "diagnosis_code", "silver.claims", max_null_rate=0.10),
        check_not_null_rate(silver, "provider_id", "silver.claims", max_null_rate=0.05),
        check_valid_categorical(
            silver, "status", "silver.claims",
            valid_values=["paid", "denied", "pending"], max_invalid_rate=0.02,
        ),
        check_valid_categorical(
            silver, "claim_type", "silver.claims",
            valid_values=["inpatient", "outpatient", "pharmacy", "dental"], max_invalid_rate=0.02,
        ),
        check_positive_amount(silver, "billed_amount", "silver.claims"),
        check_row_count_min(gold_daily, "gold.claims_summary_daily", min_rows=100),
    ]
    return results


def save_results(spark, results):
    df = spark.createDataFrame(results)
    df.write.format("parquet").mode("append").save(METRICS_PATH)
    return df


if __name__ == "__main__":
    spark = get_spark("quality-checks")

    results = run_all_checks(spark)
    results_df = save_results(spark, results)

    passed = sum(1 for r in results if r["passed"])
    total = len(results)
    print(f"\nQuality check run complete: {passed}/{total} checks passed\n")

    results_df.select("check_name", "table_name", "passed", "actual_value", "threshold", "details").show(
        truncate=False, n=20
    )

    failed = [r for r in results if not r["passed"]]
    if failed:
        print(f"\n{len(failed)} CHECK(S) FAILED:")
        for f in failed:
            print(f"  - {f['check_name']} on {f['table_name']}: {f['details']}")

    spark.stop()
