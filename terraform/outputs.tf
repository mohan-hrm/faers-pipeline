output "bucket_name" {
  value       = google_storage_bucket.faers_lake.name
  description = "GCS bucket name — set this as GCP_BUCKET in your .env"
}

output "bigquery_dataset" {
  value       = google_bigquery_dataset.faers.dataset_id
  description = "BigQuery raw dataset"
}
