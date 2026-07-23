"""
GOLD LAYER
Reads silver and produces business-ready, aggregated tables.

Three gold tables:
  1. claims_summary_daily      -- daily claim volume/spend by claim_type
  2. provider_spend_summary    -- total billed/paid per provider
  3. claims_quality_flags      -- rows needing review (feeds observability layer)

Run: python src/gold_transform.py
"""
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent))
from spark_session import get_spark

SILVER_PATH = str(Path(__file__).parent.parent / "data" / "silver" / "claims")
GOLD_DIR = Path(__file__).parent.parent / "data" / "gold"


def build_claims_summary_daily(silver):
    return (
        silver.filter(F.col("service_date").isNotNull())
        .groupBy("service_date", "claim_type")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("billed_amount").alias("total_billed"),
            F.sum("paid_amount").alias("total_paid"),
            F.sum(F.when(F.col("status") == "denied", 1).otherwise(0)).alias("denied_count"),
        )
        .orderBy("service_date", "claim_type")
    )


def build_provider_spend_summary(silver):
    return (
        silver.filter(F.col("provider_id").isNotNull())
        .groupBy("provider_id")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("billed_amount").alias("total_billed"),
            F.sum("paid_amount").alias("total_paid"),
            F.round(F.avg("paid_amount"), 2).alias("avg_paid_per_claim"),
        )
        .orderBy(F.desc("total_billed"))
    )


def build_claims_quality_flags(silver):
    return silver.filter(
        (~F.col("_is_valid_status"))
        | (~F.col("_is_valid_claim_type"))
        | F.col("diagnosis_code").isNull()
        | F.col("provider_id").isNull()
    ).select(
        "claim_id", "member_id", "provider_id", "claim_type", "status",
        "diagnosis_code", "_is_valid_status", "_is_valid_claim_type",
        "_silver_processed_at",
    )


def run():
    spark = get_spark("gold-transform")
    silver = spark.read.option("mergeSchema", "true").parquet(SILVER_PATH)

    tables = {
        "claims_summary_daily": build_claims_summary_daily(silver),
        "provider_spend_summary": build_provider_spend_summary(silver),
        "claims_quality_flags": build_claims_quality_flags(silver),
    }

    for name, df in tables.items():
        path = str(GOLD_DIR / name)
        df.write.format("parquet").mode("overwrite").save(path)
        print(f"{name}: {df.count()} rows -> {path}")

    spark.stop()


if __name__ == "__main__":
    run()
