"""
DEMONSTRATION SCRIPT: injects a deliberate volume drop, simulating a real
pipeline failure (e.g. an upstream feed going silent for a day), so you can
prove the anomaly detector catches production incidents, not just noise.

Run: python scripts/inject_anomaly.py
Then: python src/anomaly_detection.py
(the injected date should show up with a large negative z-score)
"""
import shutil
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from spark_session import get_spark

GOLD_DAILY_PATH = str(Path(__file__).parent.parent / "data" / "gold" / "claims_summary_daily")


def inject_volume_drop(target_date: str = None, drop_fraction: float = 0.85):
    spark = get_spark("inject-anomaly")
    df = spark.read.parquet(GOLD_DAILY_PATH)

    if target_date is None:
        dates = [row.service_date for row in df.select("service_date").distinct().orderBy("service_date").collect()]
        target_date = str(dates[len(dates) // 2])

    print(f"Injecting a {drop_fraction:.0%} volume drop on {target_date}...")

    dropped = df.withColumn(
        "claim_count",
        F.when(
            F.col("service_date") == target_date,
            (F.col("claim_count") * (1 - drop_fraction)).cast("int"),
        ).otherwise(F.col("claim_count")),
    ).cache()

    before = df.filter(F.col("service_date") == target_date).agg(F.sum("claim_count")).collect()[0][0]
    after = dropped.filter(F.col("service_date") == target_date).agg(F.sum("claim_count")).collect()[0][0]
    print(f"  {target_date}: {before} claims -> {after} claims")

    # Write to a temp path first -- writing back to the same path you're
    # lazily reading from in the same job causes FileNotFoundException.
    tmp_path = GOLD_DAILY_PATH + "_tmp"
    dropped.write.format("parquet").mode("overwrite").save(tmp_path)
    shutil.rmtree(GOLD_DAILY_PATH)
    shutil.move(tmp_path, GOLD_DAILY_PATH)

    spark.stop()
    print("\nDone. Now run: python src/anomaly_detection.py")
    print(f"You should see {target_date} flagged with a large negative z-score.")


if __name__ == "__main__":
    inject_volume_drop()
