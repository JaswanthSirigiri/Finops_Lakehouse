"""
BRONZE LAYER
Ingests raw source files as-is into the lakehouse. No cleaning, no dropping columns.
Handles schema drift between batches (mergeSchema) and tags each row with its
source file for lineage.

Storage note: writes Parquet here (see src/spark_session.py). On Databricks,
change .format("parquet") to .format("delta") and nothing else changes.

Run: python src/bronze_ingest.py
"""
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent))
from spark_session import get_spark

RAW_DIR = Path(__file__).parent.parent / "data" / "raw"
BRONZE_PATH = str(Path(__file__).parent.parent / "data" / "bronze" / "claims")


def ingest_bronze():
    spark = get_spark("bronze-ingest")

    raw_files = sorted(RAW_DIR.glob("claims_batch_*.csv"))
    if not raw_files:
        raise FileNotFoundError(
            f"No raw files found in {RAW_DIR}. Run scripts/generate_synthetic_claims.py first."
        )

    print(f"Found {len(raw_files)} raw file(s): {[f.name for f in raw_files]}")

    for f in raw_files:
        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(str(f))
            .withColumn("_source_file", F.lit(f.name))
            .withColumn("_bronze_ingested_at", F.current_timestamp())
        )

        row_count = df.count()
        print(f"  {f.name}: {row_count} rows, columns: {df.columns}")

        (
            df.write.format("parquet")
            .mode("append")
            .option("mergeSchema", "true")
            .save(BRONZE_PATH)
        )

    # Parquet requires mergeSchema on READ too (unlike Delta)
    check_df = spark.read.option("mergeSchema", "true").parquet(BRONZE_PATH)
    print(f"\nBronze table total rows: {check_df.count()}")
    print(f"Bronze table merged columns: {check_df.columns}")

    spark.stop()
    print(f"\nBronze ingestion complete. Table at: {BRONZE_PATH}")


if __name__ == "__main__":
    ingest_bronze()
