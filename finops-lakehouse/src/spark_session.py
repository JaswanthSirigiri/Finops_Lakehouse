"""
Shared SparkSession builder.

NOTE ON DELTA LAKE: this local dev build uses Parquet with hand-rolled upsert
logic instead of native Delta Lake tables, because fetching Delta's Java jars
requires Maven Central access, which many sandboxed/offline dev environments
block by default. The read/write/merge patterns are written to mirror Delta's
behavior exactly. On Databricks or any environment with real Maven access:
  .format("parquet")            -> .format("delta")
  manual upsert function        -> spark.sql("MERGE INTO ... ")
See notebooks/databricks_migration.ipynb for the real-Delta version.
"""
from pyspark.sql import SparkSession


def get_spark(app_name: str = "finops-lakehouse") -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
