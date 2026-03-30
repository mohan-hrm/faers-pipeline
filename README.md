# 💊 FAERS Adverse Events Data Pipeline

> An end-to-end data engineering pipeline ingesting FDA drug adverse event reports,
> building a cloud data warehouse, and surfacing pharmacovigilance insights through
> an interactive dashboard.

---

## Table of Contents
1. [Problem Statement](#problem-statement)
2. [Architecture](#architecture)
3. [Technology Stack](#technology-stack)
4. [Dataset](#dataset)
5. [Project Structure](#project-structure)
6. [Dashboard](#dashboard)
7. [Data Warehouse Design](#data-warehouse-design)
8. [dbt Model Layers](#dbt-model-layers)
9. [Setup Guide](#setup-guide)
10. [Reproducibility](#reproducibility)

---

## Problem Statement

Every drug that reaches the market continues to generate safety signals long after FDA approval. Pharmaceutical companies, regulators, and healthcare providers rely on **pharmacovigilance** — the science of detecting, assessing, and preventing adverse drug reactions — to protect patients.

The FDA's FAERS (FDA Adverse Event Reporting System) receives hundreds of thousands of reports annually from physicians, pharmacists, patients, and manufacturers. However, this data arrives as raw quarterly dumps — **unstructured, unpartitioned, and inaccessible** to most analysts without significant engineering work.

Having spent 16+ years in the **Preclinical domain** working on systems like Pristima, I have seen firsthand how fragmented safety data slows down signal detection and regulatory reporting. This pipeline addresses that directly: it automates ingestion, standardizes the data model, and delivers a dashboard that allows life sciences teams to spot adverse event trends — by drug, by quarter, by severity — without writing a single SQL query manually.

This is the kind of pipeline that companies like **Veeva, Medidata, Certara, and Oracle Life Sciences** build internally. This project demonstrates it end-to-end.

---

## Architecture

![FAERS Architecture](architect.drawio.png)

> **Infrastructure provisioned via Terraform** — Cloud Storage bucket and all three
> BigQuery datasets (`faers`, `faers_staging`, `faers_mart`) are created with
> `terraform apply`, not manually.

---

## Technology Stack

| Component | Technology | Why this tool |
|---|---|---|
| Cloud Platform | Google Cloud Platform (GCP) | Free $300 trial, native BigQuery integration, industry standard in life sciences data |
| Infrastructure as Code | Terraform | Reproducible infra — anyone can recreate the full GCP environment in one command |
| Data Lake | GCP Cloud Storage | Cheap, durable, natively connected to BigQuery — ideal for raw Parquet staging |
| Data Warehouse | BigQuery | Serverless, columnar, partitioning + clustering support, free tier sufficient for this scale |
| Ingestion | Python + requests | FDA API has no official SDK; Python gives full control over pagination, retries, and year-by-year batching |
| Serialization | Apache Parquet | Columnar format reduces BigQuery load time and cost vs CSV by 3-5x |
| Transformation | dbt (BigQuery adapter) | SQL-based, version-controlled, testable transformations — industry standard for analytics engineering |
| Containerization | Docker + docker-compose | Fully portable — any machine with Docker can run the entire pipeline |
| Visualization | Looker Studio | Free, natively connected to BigQuery, no additional infrastructure needed |
| Orchestration | Make targets | Lightweight orchestration for this batch pipeline; Kestra/Airflow would be added for production scheduling |

---

## Dataset

| Property | Value |
|---|---|
| **Source** | [openFDA Drug Adverse Events API](https://open.fda.gov/apis/drug/event/) |
| **Provider** | U.S. Food & Drug Administration |
| **License** | Public domain — no restrictions on use |
| **Format** | REST API → JSON → flattened to Parquet |
| **Update frequency** | Quarterly FAERS submissions |
| **Date range** | 2022-01-01 to present |
| **Records loaded** | ~20,000 (5,000 per year × 4 years: 2022–2025) |
| **API note** | openFDA enforces a hard skip limit of 25,000 per query. This pipeline works around it by fetching year-by-year, giving full quarterly coverage across all years. |
| **Key fields** | Drug name, reaction terms, seriousness, patient age/sex, country, receive date |

---

## Project Structure

```
faers-pipeline/
├── ingestion/
│   └── ingest_faers.py          # Pull FDA API year-by-year → flatten → save Parquet
├── warehouse/
│   └── load_to_bigquery.py      # Load Parquet → BigQuery (partitioned + clustered)
├── transform/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/
│       │   ├── sources.yml
│       │   └── stg_adverse_events.sql
│       └── mart/
│           ├── mart_drug_adverse_events.sql
│           └── mart_quarterly_trend.sql
├── terraform/
│   ├── main.tf                  # GCS bucket + BigQuery datasets
│   ├── variables.tf
│   └── outputs.tf
├── data/
│   └── raw/                     # Local Parquet files (git-ignored)
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── requirements.txt
├── .env.example
└── README.md
```

---

## Dashboard

![FAERS Dashboard](dashboard.png)

🔗 [FAERS Drug Adverse Events — Pharmacovigilance Dashboard (2022–2025)](https://lookerstudio.google.com/reporting/1ff78f9f-9dda-425a-9e73-dc93b34d9b5b)


The Looker Studio dashboard connects directly to BigQuery mart tables and contains
two visualization tiles:

**Tile 1 — Top Drugs by Adverse Event Reports** (categorical distribution)
- Bar chart showing top drugs ranked by total report count
- Highlights high-signal drugs like OXYCONTIN, ZANTAC, STELARA
- Source: `faers_mart.mart_drug_adverse_events`

**Tile 2 — Quarterly Adverse Event Trend** (temporal distribution)
- Time series chart showing total reports per quarter from 2022 onward
- Shows volume trends in pharmacovigilance reporting over time
- Source: `faers_mart.mart_quarterly_trend`

---

## Data Warehouse Design

### Raw Table: `faers.adverse_events`

**Partitioning:** Partitioned by `receive_date` (daily).
Chosen because all analytical queries filter by date range — partitioning means
BigQuery scans only the relevant date partitions, eliminating full table scans
and reducing query cost significantly.

**Clustering:** Clustered by `drug_name`, then `serious`.
These are the two most common GROUP BY and WHERE filter columns in analytical
queries (e.g., "show me all serious events for Drug X"). Clustering co-locates
records with the same drug name on disk, making these queries 2-4x faster.

**Deduplication:** After each load, a `ROW_NUMBER()` window function deduplicates
by `report_id`, keeping the most recently ingested record. This implements the
upsert pattern for incremental loads without ever losing data.

---

## dbt Model Layers

This project follows a two-layer dbt architecture:

**Staging layer** (`faers_staging` dataset)
- `stg_adverse_events` — materialized as a **view**
- Standardizes field names, normalizes coded values (sex: 0/1/2 → Unknown/Male/Female),
  casts data types, filters null report IDs
- Single source of truth consumed by all mart models

**Mart layer** (`faers_mart` dataset)
- `mart_drug_adverse_events` — materialized as a **table**, clustered by drug_name
  - Aggregates total reports, serious reports, fatalities, hospitalizations per drug
  - Powers Dashboard Tile 1
- `mart_quarterly_trend` — materialized as a **table**
  - Aggregates report counts by year and quarter
  - Powers Dashboard Tile 2

---

## Setup Guide

### Prerequisites
- Python 3.13+ (tested on Python 3.13.12)
- Docker + Docker Compose
- Terraform >= 1.3
- Google Cloud account (free $300 trial)
- `gcloud` CLI installed

> **Note on Python version:** This project was built and tested on Python 3.13.
> Do not pin package versions — let pip resolve compatible versions automatically.
> Run `pip install -r requirements.txt` and pip will handle compatibility.

---

### Step 1 — Clone the repository

```bash
git clone https://github.com/mohan-hrm/faers-pipeline.git
cd faers-pipeline
```

---

### Step 2 — Set up GCP credentials

```bash
# Authenticate with GCP
gcloud auth application-default login

# Set your project
gcloud config set project YOUR_PROJECT_ID
```

---

### Step 3 — Configure environment variables

```bash
cp .env.example .env
```

Edit `.env` and fill in your values:
```
GCP_PROJECT=your-gcp-project-id
GCP_BUCKET=your-gcp-project-id-faers-lake
BQ_DATASET=faers
BQ_TABLE=adverse_events
FDA_API_KEY=
```

---

### Step 4 — Provision infrastructure with Terraform

```bash
cd terraform
terraform init
terraform apply -var="project_id=YOUR_PROJECT_ID"
```

Type `yes` when prompted. This creates:
- GCS bucket for the data lake
- BigQuery datasets: `faers`, `faers_staging`, `faers_mart`

```bash
cd ..
```

---

### Step 5 — Create virtual environment and install dependencies

```powershell
# Windows
python -m venv .venv
.venv\Scripts\Activate.ps1
.venv\Scripts\python.exe -m pip install --upgrade pip setuptools wheel
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

```bash
# Mac/Linux
python -m venv .venv
source .venv/bin/activate
pip install --upgrade pip setuptools wheel
pip install -r requirements.txt
```

---

### Step 6 — Run ingestion (FDA API → Parquet)

```bash
python ingestion/ingest_faers.py
```

- Fetches 5,000 records per year across 2022, 2023, 2024, 2025
- Works around the openFDA hard skip limit of 25,000 by querying year-by-year
- Saves batches as Parquet files in `data/raw/`
- Expected runtime: ~10-20 minutes

---

### Step 7 — Load to BigQuery

```bash
python warehouse/load_to_bigquery.py
```

Expected: `faers.adverse_events` table created in BigQuery with partitioning,
clustering, and deduplication applied.

---

### Step 8 — Run dbt transformations

```bash
cd transform
dbt deps
dbt run
dbt test
cd ..
```

Expected: Staging view and two mart tables created in BigQuery under
`faers_staging` and `faers_mart` datasets.

---

### Step 9 — Build the Looker Studio dashboard

1. Go to [Looker Studio](https://lookerstudio.google.com)
2. Create new report → **Add data** → **BigQuery**
3. Select `faers_mart` → `mart_drug_adverse_events` → Add bar chart
   (Dimension: `drug_name`, Metric: `total_reports`)
4. Add second data source → `faers_mart` → `mart_quarterly_trend` → Add time series chart
   (Dimension: `year_quarter`, Metric: `total_reports`)
5. Add titles, labels, and save

---

### Step 10 — Run everything with Docker (alternative)

```bash
# Set GOOGLE_APPLICATION_CREDENTIALS path in .env first
docker compose up --build pipeline
```

---

### Run the full pipeline in one command

```bash
make all
```

---

## Reproducibility

All infrastructure is defined as code (Terraform). All pipeline logic is
version-controlled Python and SQL. The pipeline — from a blank GCP project to
a populated dashboard — can be fully reproduced by any reviewer following the
10 steps above.

Raw data is fetched from the FDA's permanent public API. No proprietary data
files are required. The `data/raw/` folder is git-ignored but preserved in the
repo structure via `.gitkeep`.

---

## Author

**Mohan Natesan** — 19 years of Java, PL/SQL, Spring Boot, and Life Sciences /
Preclinical domain experience.

This pipeline applies modern data engineering to a domain I know deeply — FDA
pharmacovigilance data is exactly what engineering teams at Veeva, Medidata,
and Certara work with every day.

[GitHub](https://github.com/mohan-hrm) | [LinkedIn](https://www.linkedin.com/in/mohan-natesan-62190266/)
