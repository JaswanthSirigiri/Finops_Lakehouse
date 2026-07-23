"""
ALERTING
Pushes quality check failures and volume anomalies to Slack via an Incoming
Webhook. Falls back to printing if SLACK_WEBHOOK_URL isn't set.

Setup:
  1. https://api.slack.com/apps -> Create New App -> From scratch
  2. Incoming Webhooks -> Activate -> Add New Webhook to Workspace
  3. Copy the webhook URL, set as env var: export SLACK_WEBHOOK_URL="https://hooks.slack.com/services/..."

Run standalone for a test: python src/alerting.py
"""
import json
import os
import urllib.request


def send_slack_alert(message: str, webhook_url: str = None) -> bool:
    webhook_url = webhook_url or os.environ.get("SLACK_WEBHOOK_URL")

    if not webhook_url:
        print("[alerting] SLACK_WEBHOOK_URL not set -- printing alert instead of sending:")
        print(f"[alerting]   {message}")
        return False

    payload = json.dumps({"text": message}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url, data=payload, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            success = resp.status == 200
            print(f"[alerting] Slack alert sent (status {resp.status})")
            return success
    except Exception as e:
        print(f"[alerting] Failed to send Slack alert: {e}")
        return False


def format_quality_failure_alert(failed_checks: list) -> str:
    lines = [f":warning: *Data quality check failures* ({len(failed_checks)} check(s) failed)"]
    for c in failed_checks:
        lines.append(f"  - `{c['check_name']}` on `{c['table_name']}`: {c['details']}")
    return "\n".join(lines)


def format_anomaly_alert(anomalies: list) -> str:
    lines = [f":chart_with_downwards_trend: *Volume anomalies detected* ({len(anomalies)} day(s))"]
    for a in anomalies:
        direction = "spike" if a["z_score"] > 0 else "drop"
        lines.append(
            f"  - {a['service_date']}: {a['total_claims']} claims "
            f"({direction}, z-score {a['z_score']:.2f}, expected ~{a['rolling_mean']:.0f})"
        )
    return "\n".join(lines)


if __name__ == "__main__":
    send_slack_alert(":white_check_mark: Test alert from finops-lakehouse observability layer")
