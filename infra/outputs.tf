output "bucket_name" {
  description = "Nombre del bucket de aterrizaje."
  value       = google_storage_bucket.raw.name
}

output "bucket_url" {
  description = "URL gs:// del bucket de aterrizaje."
  value       = "gs://${google_storage_bucket.raw.name}"
}

output "dataset_id" {
  description = "ID del dataset de BigQuery."
  value       = google_bigquery_dataset.dwh.dataset_id
}

output "dataset_full_id" {
  description = "ID completo del dataset (proyecto.dataset)."
  value       = "${var.project_id}.${google_bigquery_dataset.dwh.dataset_id}"
}

output "service_account_email" {
  description = "Email de la service account del pipeline."
  value       = google_service_account.pipeline.email
}
