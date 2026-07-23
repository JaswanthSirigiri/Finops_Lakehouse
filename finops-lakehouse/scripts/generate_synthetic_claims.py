"""
Generates synthetic healthcare claims data with realistic messiness:
- Duplicate records (simulating retries/re-sends from source systems)
- Null values in optional and sometimes-required fields
- Inconsistent date formats
- A late-arriving batch with a slightly different schema (schema drift)

Run: python scripts/generate_synthetic_claims.py
Output: data/raw/claims_batch_1.csv, data/raw/claims_batch_2.csv (drifted schema)
"""
import csv
import random
from datetime import datetime
from pathlib import Path
from faker import Faker

fake = Faker()
random.seed(42)
Faker.seed(42)

OUT_DIR = Path(__file__).parent.parent / "data" / "raw"
OUT_DIR.mkdir(parents=True, exist_ok=True)

PROVIDERS = [f"PRV{str(i).zfill(4)}" for i in range(1, 51)]
CLAIM_TYPES = ["inpatient", "outpatient", "pharmacy", "dental"]
DATE_FORMATS = ["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y"]


def random_date_str(start_days_ago=365, end_days_ago=0):
    d = fake.date_between(start_date=f"-{start_days_ago}d", end_date=f"-{end_days_ago}d")
    fmt = random.choice(DATE_FORMATS)
    return d.strftime(fmt)


def gen_claim(claim_id):
    row = {
        "claim_id": f"CLM{str(claim_id).zfill(7)}",
        "member_id": f"MBR{random.randint(1, 5000):05d}",
        "provider_id": random.choice(PROVIDERS),
        "claim_type": random.choice(CLAIM_TYPES),
        "service_date": random_date_str(),
        "billed_amount": round(random.uniform(50, 15000), 2),
        "paid_amount": None,
        "diagnosis_code": fake.bothify(text="???##"),
        "status": random.choices(
            ["paid", "denied", "pending"], weights=[0.7, 0.15, 0.15]
        )[0],
        "ingestion_ts": datetime.utcnow().isoformat(),
    }
    if row["status"] == "paid":
        row["paid_amount"] = round(row["billed_amount"] * random.uniform(0.4, 0.95), 2)
    elif row["status"] == "denied":
        row["paid_amount"] = 0.0

    if random.random() < 0.04:
        row["diagnosis_code"] = None
    if random.random() < 0.02:
        row["provider_id"] = None
    return row


def write_batch_1(n_rows=20000, dupe_rate=0.03):
    """Primary batch, standard schema, with duplicate rows mixed in."""
    path = OUT_DIR / "claims_batch_1.csv"
    fieldnames = [
        "claim_id", "member_id", "provider_id", "claim_type", "service_date",
        "billed_amount", "paid_amount", "diagnosis_code", "status", "ingestion_ts",
    ]
    rows = [gen_claim(i) for i in range(1, n_rows + 1)]

    n_dupes = int(n_rows * dupe_rate)
    dupes = random.sample(rows, n_dupes)
    rows.extend(dupes)
    random.shuffle(rows)

    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows ({n_dupes} duplicates) to {path}")


def write_batch_2_drifted(n_rows=5000, start_id=20001):
    """
    Late-arriving batch from a different source system with schema drift:
    - extra column `claim_source_system`
    - `paid_amount` renamed to `amount_paid`
    """
    path = OUT_DIR / "claims_batch_2.csv"
    fieldnames = [
        "claim_id", "member_id", "provider_id", "claim_type", "service_date",
        "billed_amount", "amount_paid", "diagnosis_code", "status",
        "ingestion_ts", "claim_source_system",
    ]
    rows = []
    for i in range(start_id, start_id + n_rows):
        base = gen_claim(i)
        base["amount_paid"] = base.pop("paid_amount")
        base["claim_source_system"] = random.choice(["legacy_facets", "epic_emr"])
        rows.append(base)

    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows (drifted schema) to {path}")


if __name__ == "__main__":
    write_batch_1()
    write_batch_2_drifted()
    print("Done. Files are in data/raw/")
