"""
OBSERVABILITY PIPELINE ORCHESTRATOR
Runs quality checks -> anomaly detection -> sends a Slack alert if anything
failed or was flagged. This is what would be scheduled (Airflow/Databricks Jobs)
in production.

Run: python src/observability_pipeline.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from alerting import format_anomaly_alert, format_quality_failure_alert, send_slack_alert
from anomaly_detection import detect_volume_anomalies
from pyspark.sql import functions as F
from quality_checks import run_all_checks, save_results
from spark_session import get_spark


def main():
    spark = get_spark("observability-pipeline")

    print("=" * 60)
    print("STEP 1: Data quality checks")
    print("=" * 60)
    quality_results = run_all_checks(spark)
    save_results(spark, quality_results)
    failed_checks = [r for r in quality_results if not r["passed"]]
    passed_count = len(quality_results) - len(failed_checks)
    print(f"{passed_count}/{len(quality_results)} checks passed")

    print("\n" + "=" * 60)
    print("STEP 2: Volume anomaly detection")
    print("=" * 60)
    scored = detect_volume_anomalies(spark)
    anomaly_rows = scored.filter(F.col("is_anomaly") == True).orderBy(F.desc("service_date"))
    recent_anomalies = [row.asDict() for row in anomaly_rows.limit(5).collect()]
    print(f"{len(recent_anomalies)} anomaly day(s) shown (most recent 5)")

    print("\n" + "=" * 60)
    print("STEP 3: Alerting")
    print("=" * 60)
    alert_sent = False
    if failed_checks:
        send_slack_alert(format_quality_failure_alert(failed_checks))
        alert_sent = True
    if recent_anomalies:
        send_slack_alert(format_anomaly_alert(recent_anomalies))
        alert_sent = True
    if not alert_sent:
        print("[alerting] All checks passed, no anomalies -- no alert needed")

    spark.stop()

    print("\n" + "=" * 60)
    print(f"SUMMARY: {passed_count}/{len(quality_results)} quality checks passed, "
          f"{len(recent_anomalies)} recent anomaly day(s) flagged")
    print("=" * 60)


if __name__ == "__main__":
    main()
