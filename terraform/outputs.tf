output "curated_bigquery_table_id" {
  description = "Fully-qualified BigQuery curated telemetry table ID"
  value       = "${var.project_id}.${google_bigquery_dataset.telemetry_curated.dataset_id}.${google_bigquery_table.device_health_events.table_id}"
}

output "dead_letter_topic_name" {
  description = "Pub/Sub dead-letter topic for quarantined schema-drift payloads"
  value       = google_pubsub_topic.telemetry_dlq.name
}
