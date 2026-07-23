# Data Observability & FinOps Lakehouse

A medallion-architecture (bronze/silver/gold) data pipeline for healthcare claims
data, with a custom data quality framework, statistical anomaly detection,
job-level cost tracking, a live Power BI dashboard, and an AI-assisted
root-cause summarizer for quality failures.

Built to demonstrate the operational skills that separate "a pipeline that runs"
from "a pipeline a team can trust in production": incremental/CDC-style
ingestion, schema drift handling, deduplication, data quality frameworks,
pipeline observability, and cloud cost attribution (FinOps).

**For the full build story — every issue hit and how it was fixed, all code,
every result — see [`PROJECT_REPORT.md`](./PROJECT_REPORT.md)** (also available
as a formatted Word doc: `PROJECT_REPORT.docx`).

## Two environments, on purpose

| Environment | Storage | Why |
|---|---|---|
| `src/`, `scripts/` (local / Google Colab) | Parquet + hand-rolled upsert logic | No Maven Central access in some sandboxed environments blocks Delta's Java jars |
| `notebooks/databricks_migration.ipynb` | Native Delta Lake, Unity Catalog | Production-equivalent behavior: real `MERGE INTO`, ACID transactions, schema evolution |

Both versions were verified to produce **identical results** on the same
synthetic dataset (same random seed) — row count by row count, at every stage.
This wasn't an accident of two different attempts; it's an intentional
comparison showing what native Delta buys you over a Parquet-based workaround
(see `PROJECT_REPORT.md` Section 3 for the specific bugs this eliminates).

## Architecture

```
Data sources -> Bronze -> Silver -> Gold
                                      |
                    Observability & quality monitoring
                                      |
                       Cost & usage tracking
                                      |
                   Dashboards & alerts (Power BI, Slack, LLM summaries)
```

- **Bronze**: raw ingestion, schema-on-read, handles schema drift
- **Silver**: dedup, date/schema standardization, quarantines (not drops) bad rows
- **Gold**: business-ready aggregates for dashboards
- **Observability**: 8 custom PySpark quality checks + rolling z-score anomaly detection
- **Cost tracking**: per-stage runtime + estimated compute cost
- **Dashboards/alerts**: Power BI (DirectQuery) + Slack + Claude API root-cause summaries

## Setup — local / Colab version

```bash
pip install pyspark==3.5.1 faker pandas
```

```bash
python scripts/generate_synthetic_claims.py   # synthetic messy source data
python src/bronze_ingest.py                    # raw ingest, schema drift handling
python src/silver_transform.py                 # dedup, standardize, quarantine
python src/gold_transform.py                   # business-ready aggregates
python src/observability_pipeline.py            # quality checks + anomaly detection + alerts
```

To prove the anomaly detector catches real incidents, not just noise:
```bash
python scripts/inject_anomaly.py       # simulates an 85% volume drop on one day
python src/anomaly_detection.py        # re-run detection -- see the injected day flagged
python src/gold_transform.py           # re-run to restore clean data afterward
```

## Setup — Databricks version

Open `notebooks/databricks_migration.ipynb` in a Databricks workspace (Free
Edition works) and run top to bottom. Requires Unity Catalog (creates its own
catalog/schema/volume on first run). See the notebook's markdown cells for
section-by-section explanations of what changed vs. the local version.

## Results

| Metric | Value |
|---|---|
| Bronze rows ingested | 25,600 |
| Silver duplicates removed | 600 |
| Silver final row count | 25,000 |
| Gold `claims_summary_daily` / `provider_spend_summary` / `claims_quality_flags` | 1,460 / 50 / 1,436 |
| Data quality checks | 8, all passing on baseline data |
| Anomaly detection | Rolling 7-day z-score; injected failure caught at z ≈ -8 to -9.5 (threshold ±2.5) |
| Pipeline cost tracked | 12 runs, $0.1671 total, `gold_transform` most expensive stage |
| Power BI dashboard | 4 live visuals, DirectQuery-connected to Databricks |
| AI root-cause summarizer | Built and tested (mock mode); real API call is a 1-line flag away |

Full numbers, side-by-side local-vs-Databricks verification tables, and every
troubleshooting step are in `PROJECT_REPORT.md`.

## Repo structure

```
finops-lakehouse/
├── scripts/
│   ├── generate_synthetic_claims.py   # synthetic messy source data
│   └── inject_anomaly.py              # demo: injects a fake volume-drop incident
├── src/                                # local / Colab (Parquet) version
│   ├── spark_session.py
│   ├── bronze_ingest.py
│   ├── silver_transform.py
│   ├── gold_transform.py
│   ├── quality_checks.py
│   ├── anomaly_detection.py
│   ├── alerting.py
│   └── observability_pipeline.py
├── notebooks/
│   └── databricks_migration.ipynb      # Databricks / Delta Lake version
├── data/                                # pipeline outputs (parquet, local runs only)
├── PROJECT_REPORT.md                    # full build report: architecture, code, issues+fixes, results
├── PROJECT_REPORT.docx                  # same report, formatted Word doc
├── requirements.txt
└── README.md
```

## Roadmap / not yet done

- [ ] Real Slack webhook (currently tested via print fallback)
- [ ] Live Claude API call (currently mock mode — see `USE_LIVE_API` flag in the notebook)
- [ ] Apache Airflow scheduling
- [ ] Real Databricks billing system tables (requires upgrading off Free Edition)
