"""
ANOMALY DETECTION
Flags days where claim volume deviates unusually far from recent history using
a rolling window + z-score (no ML model needed).

Method:
  1. Total claim_count per day from gold.claims_summary_daily
  2. Rolling mean/stddev over trailing N days (default 7), excluding today
  3. z_score = (today - rolling_mean) / rolling_stddev
  4. Flag as anomaly if |z_score| > threshold (default 2.5)

Run: python src/anomaly_detection.py
"""
import sys
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).parent))
from spark_session import get_spark

GOLD_DAILY_PATH = str(Path(__file__).parent.parent / "data" / "gold" / "claims_summary_daily")
ANOMALIES_PATH = str(Path(__file__).parent.parent / "data" / "observability" / "volume_anomalies")

ROLLING_WINDOW_DAYS = 7
Z_SCORE_THRESHOLD = 2.5


def detect_volume_anomalies(spark, window_days=ROLLING_WINDOW_DAYS, z_threshold=Z_SCORE_THRESHOLD):
    gold_daily = spark.read.parquet(GOLD_DAILY_PATH)

    daily_totals = (
        gold_daily.groupBy("service_date")
        .agg(F.sum("claim_count").alias("total_claims"))
        .orderBy("service_date")
    )

    trailing_window = Window.orderBy("service_date").rowsBetween(-window_days, -1)

    scored = (
        daily_totals.withColumn("rolling_mean", F.avg("total_claims").over(trailing_window))
        .withColumn("rolling_stddev", F.stddev("total_claims").over(trailing_window))
        .withColumn(
            "z_score",
            F.when(
                F.col("rolling_stddev").isNotNull() & (F.col("rolling_stddev") > 0),
                (F.col("total_claims") - F.col("rolling_mean")) / F.col("rolling_stddev"),
            ),
        )
        .withColumn(
            "is_anomaly",
            F.when(F.col("z_score").isNotNull(), F.abs(F.col("z_score")) > z_threshold).otherwise(False),
        )
    )

    return scored


if __name__ == "__main__":
    spark = get_spark("anomaly-detection")

    scored = detect_volume_anomalies(spark)
    scored.write.format("parquet").mode("overwrite").save(ANOMALIES_PATH)

    total_days = scored.count()
    scoreable_days = scored.filter(F.col("z_score").isNotNull()).count()
    anomalies = scored.filter(F.col("is_anomaly") == True)
    anomaly_count = anomalies.count()

    print(f"Scored {scoreable_days}/{total_days} days (first {ROLLING_WINDOW_DAYS} days lack a full baseline)")
    print(f"Anomalies detected: {anomaly_count} (|z-score| > {Z_SCORE_THRESHOLD})\n")

    if anomaly_count > 0:
        print("Anomalous days:")
        anomalies.select("service_date", "total_claims", "rolling_mean", "z_score").show(truncate=False)

    spark.stop()
