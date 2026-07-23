"""
SILVER LAYER
Reads bronze and produces a clean, deduplicated, standardized table.

Standardization decisions:
  1. paid_amount / amount_paid (schema drift) -> coalesced into paid_amount.
  2. service_date arrives in 3 formats -> parsed to a single DATE type.
  3. Duplicate claim_id rows (source retries) -> deduped, keeping most recent.
  4. Rows with a null claim_id or member_id -> quarantined, not dropped.

Storage note: Parquet instead of Delta (see src/spark_session.py). upsert_silver()
below does by hand what `MERGE INTO` does natively in Delta/Databricks.

Run: python src/silver_transform.py
"""
import sys
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).parent))
from spark_session import get_spark

BRONZE_PATH = str(Path(__file__).parent.parent / "data" / "bronze" / "claims")
SILVER_PATH = str(Path(__file__).parent.parent / "data" / "silver" / "claims")
REJECTS_PATH = str(Path(__file__).parent.parent / "data" / "silver" / "claims_rejects")

VALID_STATUSES = ["paid", "denied", "pending"]
VALID_CLAIM_TYPES = ["inpatient", "outpatient", "pharmacy", "dental"]


def parse_any_date(col):
    return F.coalesce(
        F.to_date(col, "yyyy-MM-dd"),
        F.to_date(col, "MM/dd/yyyy"),
        F.to_date(col, "dd-MM-yyyy"),
    )


def build_silver(spark):
    bronze = spark.read.option("mergeSchema", "true").parquet(BRONZE_PATH)

    if "amount_paid" in bronze.columns:
        bronze = bronze.withColumn(
            "paid_amount_clean", F.coalesce(F.col("paid_amount"), F.col("amount_paid"))
        ).drop("paid_amount", "amount_paid").withColumnRenamed(
            "paid_amount_clean", "paid_amount"
        )

    if "claim_source_system" not in bronze.columns:
        bronze = bronze.withColumn("claim_source_system", F.lit("primary_claims_feed"))
    bronze = bronze.withColumn(
        "claim_source_system", F.coalesce(F.col("claim_source_system"), F.lit("primary_claims_feed"))
    )

    bronze = bronze.withColumn("service_date", parse_any_date(F.col("service_date")))

    is_valid_key = F.col("claim_id").isNotNull() & F.col("member_id").isNotNull()
    rejects = bronze.filter(~is_valid_key).withColumn(
        "_reject_reason", F.lit("missing_required_key")
    )
    bronze = bronze.filter(is_valid_key)

    bronze = bronze.withColumn(
        "_is_valid_status", F.col("status").isin(VALID_STATUSES)
    ).withColumn(
        "_is_valid_claim_type", F.col("claim_type").isin(VALID_CLAIM_TYPES)
    )

    window = Window.partitionBy("claim_id").orderBy(F.col("_bronze_ingested_at").desc())
    deduped = (
        bronze.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    dupes_removed = bronze.count() - deduped.count()
    print(f"Deduplication: removed {dupes_removed} duplicate rows")
    print(f"Quarantined {rejects.count()} rows missing required keys")

    silver = deduped.withColumn("_silver_processed_at", F.current_timestamp())
    return silver, rejects


def upsert_silver(spark, new_silver_df):
    silver_dir = Path(SILVER_PATH)
    if silver_dir.exists() and any(silver_dir.iterdir()):
        existing = spark.read.option("mergeSchema", "true").parquet(SILVER_PATH)
        unchanged = existing.join(
            new_silver_df.select("claim_id").distinct(), on="claim_id", how="left_anti"
        )
        merged = unchanged.unionByName(new_silver_df, allowMissingColumns=True)
    else:
        merged = new_silver_df

    merged.write.format("parquet").mode("overwrite").option(
        "mergeSchema", "true"
    ).save(SILVER_PATH)
    return merged.count()


if __name__ == "__main__":
    spark = get_spark("silver-transform")

    silver_df, rejects_df = build_silver(spark)

    final_count = upsert_silver(spark, silver_df)
    rejects_df.write.format("parquet").mode("append").option(
        "mergeSchema", "true"
    ).save(REJECTS_PATH)

    print(f"\nSilver table row count: {final_count}")
    print(f"Silver table at: {SILVER_PATH}")
    print(f"Rejects table at: {REJECTS_PATH}")

    spark.stop()
