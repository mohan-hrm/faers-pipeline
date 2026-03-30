"""
FAERS Data Ingestion Script
============================
Pulls drug adverse event data from the FDA public API (openFDA)
and saves it locally as Parquet files AND optionally uploads to GCP Cloud Storage.

FDA API hard limit: skip <= 25000 per query.
This script works around that by fetching year-by-year date ranges,
giving you up to 25,000 records per year = ~75,000+ records total.

FDA API docs: https://open.fda.gov/apis/drug/event/
"""

import os
import time
import requests
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path

try:
    from google.cloud import storage
    GCP_AVAILABLE = True
except ImportError:
    GCP_AVAILABLE = False

from dotenv import load_dotenv
load_dotenv()

# ── CONFIG ──────────────────────────────────────────────────────
FDA_API_BASE        = "https://api.fda.gov/drug/event.json"
API_KEY             = os.getenv("FDA_API_KEY", "")
GCP_BUCKET          = os.getenv("GCP_BUCKET", "")
GCP_PROJECT         = os.getenv("GCP_PROJECT", "")
LOCAL_OUTPUT        = Path("data/raw")
RECORDS_PER_REQUEST = 100
RECORDS_PER_YEAR    = 5000   # max 25000 per year allowed by FDA API

# Fetch these years — gives good quarterly spread for the dashboard
YEARS = ["2022", "2023", "2024", "2025"]

# ── HELPERS ─────────────────────────────────────────────────────

def build_url(skip: int, year_start: str, year_end: str) -> str:
    params = [
        f"search=receivedate:[{year_start}+TO+{year_end}]",
        f"limit={RECORDS_PER_REQUEST}",
        f"skip={skip}",
    ]
    if API_KEY:
        params.append(f"api_key={API_KEY}")
    return f"{FDA_API_BASE}?" + "&".join(params)


def fetch_batch(skip: int, year_start: str, year_end: str) -> list:
    url = build_url(skip, year_start, year_end)
    for attempt in range(3):
        try:
            resp = requests.get(url, timeout=30)
            if resp.status_code == 200:
                return resp.json().get("results", [])
            elif resp.status_code == 429:
                print(f"  Rate limited. Waiting 10s...")
                time.sleep(10)
            elif resp.status_code == 500:
                print(f"  FDA server error (500). Waiting 15s and retrying...")
                time.sleep(15)
            elif resp.status_code == 400:
                print(f"  Skip limit reached for this date range. Moving to next year.")
                return []
            else:
                print(f"  API error {resp.status_code}: {resp.text[:200]}")
                return []
        except requests.exceptions.RequestException as e:
            print(f"  Request failed (attempt {attempt+1}): {e}")
            time.sleep(5)
    return []


def flatten_record(record: dict) -> dict:
    patient      = record.get("patient", {})
    drugs        = patient.get("drug", [{}])
    primary_drug = drugs[0] if drugs else {}
    reactions    = patient.get("reaction", [])
    reaction_terms = "|".join(r.get("reactionmeddrapt", "") for r in reactions)

    return {
        "report_id":         record.get("safetyreportid", ""),
        "receive_date":      record.get("receivedate", ""),
        "serious":           record.get("serious", ""),
        "serious_death":     record.get("seriousnessdeath", ""),
        "serious_hosp":      record.get("seriousnesshospitalization", ""),
        "country":           record.get("occurcountry", ""),
        "report_type":       record.get("reporttype", ""),
        "patient_age":       patient.get("patientonsetage", ""),
        "patient_age_unit":  patient.get("patientonsetageunit", ""),
        "patient_sex":       patient.get("patientsex", ""),
        "patient_weight":    patient.get("patientweight", ""),
        "drug_name":         primary_drug.get("medicinalproduct", ""),
        "drug_indication":   primary_drug.get("drugindication", ""),
        "drug_action":       primary_drug.get("actiondrug", ""),
        "drug_role":         primary_drug.get("drugcharacterization", ""),
        "total_drugs":       len(drugs),
        "reactions":         reaction_terms,
        "total_reactions":   len(reactions),
    }


def enrich(df: pd.DataFrame) -> pd.DataFrame:
    df["receive_date"] = pd.to_datetime(df["receive_date"], format="%Y%m%d", errors="coerce")
    df["year"]         = df["receive_date"].dt.year
    df["quarter"]      = df["receive_date"].dt.quarter
    df["year_quarter"] = df["year"].astype(str) + "-Q" + df["quarter"].astype(str)
    df["serious"]      = df["serious"].map({"1": "Serious", "2": "Non-Serious"}).fillna("Unknown")
    df["patient_sex"]  = df["patient_sex"].map({"0": "Unknown", "1": "Male", "2": "Female"}).fillna("Unknown")
    df["ingested_at"]  = datetime.now(timezone.utc).isoformat()
    return df


def save_locally(df: pd.DataFrame, filename: str) -> Path:
    LOCAL_OUTPUT.mkdir(parents=True, exist_ok=True)
    path = LOCAL_OUTPUT / filename
    df.to_parquet(path, index=False)
    print(f"  Saved → {path}")
    return path


def upload_to_gcs(local_path: Path):
    if not GCP_AVAILABLE or not GCP_BUCKET:
        return
    try:
        client = storage.Client(project=GCP_PROJECT)
        bucket = client.bucket(GCP_BUCKET)
        blob   = bucket.blob(f"faers/raw/{local_path.name}")
        blob.upload_from_filename(str(local_path))
        print(f"  Uploaded → gs://{GCP_BUCKET}/faers/raw/{local_path.name}")
    except Exception as e:
        print(f"  GCS upload skipped: {e}")


# ── MAIN ────────────────────────────────────────────────────────

def fetch_year(year: str, file_index: int) -> int:
    """Fetch records for a single year. Returns number of records fetched."""
    year_start  = f"{year}0101"
    year_end    = f"{year}1231"
    fetched     = 0
    buffer      = []
    batch_num   = 0

    print(f"\n{'='*50}")
    print(f"  Fetching year: {year} (target: {RECORDS_PER_YEAR} records)")
    print(f"{'='*50}")

    while fetched < RECORDS_PER_YEAR:
        if fetched >= 25000:
            print(f"  Reached FDA API skip limit (25000) for {year}. Moving on.")
            break

        raw = fetch_batch(skip=fetched, year_start=year_start, year_end=year_end)
        if not raw:
            break

        buffer.extend([flatten_record(r) for r in raw])
        fetched   += len(raw)
        batch_num += 1
        print(f"  Batch {batch_num}: +{len(raw)} records | Year total: {fetched}")

        # Save every 500 records
        if len(buffer) >= 500:
            df         = enrich(pd.DataFrame(buffer))
            filename   = f"faers_{year}_batch_{file_index:04d}.parquet"
            local_path = save_locally(df, filename)
            upload_to_gcs(local_path)
            buffer     = []
            file_index += 1

        time.sleep(0.3)

    # Save remaining buffer
    if buffer:
        df         = enrich(pd.DataFrame(buffer))
        filename   = f"faers_{year}_batch_{file_index:04d}.parquet"
        local_path = save_locally(df, filename)
        upload_to_gcs(local_path)
        file_index += 1

    print(f"  ✅ Year {year} complete: {fetched} records fetched")
    return fetched


def run_ingestion():
    print("=" * 60)
    print("FAERS Data Ingestion Pipeline — Year-by-Year Mode")
    print(f"Years    : {', '.join(YEARS)}")
    print(f"Target   : {RECORDS_PER_YEAR} records per year")
    print(f"GCP      : {'enabled' if GCP_AVAILABLE and GCP_BUCKET else 'disabled (local only)'}")
    print("=" * 60)

    total      = 0
    file_index = 1

    for year in YEARS:
        fetched     = fetch_year(year, file_index)
        total      += fetched
        file_index += (fetched // 500) + 2

    print(f"\n{'='*60}")
    print(f"✅ Ingestion complete!")
    print(f"   Total records : {total}")
    print(f"   Files saved in: {LOCAL_OUTPUT.resolve()}")
    print(f"{'='*60}")


if __name__ == "__main__":
    run_ingestion()
