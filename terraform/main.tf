terraform {
  required_version = ">= 1.3"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# ── Cloud Storage Bucket (Data Lake) ────────────────────────────
resource "google_storage_bucket" "faers_lake" {
  name          = "${var.project_id}-faers-lake"
  location      = var.region
  force_destroy = true

  lifecycle_rule {
    condition { age = 90 }
    action    { type = "Delete" }
  }

  uniform_bucket_level_access = true
}

# ── BigQuery Dataset ─────────────────────────────────────────────
resource "google_bigquery_dataset" "faers" {
  dataset_id  = "faers"
  description = "FAERS adverse events pipeline — raw and transformed tables"
  location    = "US"
}

resource "google_bigquery_dataset" "faers_staging" {
  dataset_id  = "faers_staging"
  description = "dbt staging layer"
  location    = "US"
}

resource "google_bigquery_dataset" "faers_mart" {
  dataset_id  = "faers_mart"
  description = "dbt mart layer — dashboard-ready aggregations"
  location    = "US"
}
