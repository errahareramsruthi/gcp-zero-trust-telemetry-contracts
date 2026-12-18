terraform {
  required_version = ">= 1.5.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.0.0"
    }
  }
}

# 1. Zero-Trust Least-Privilege Telemetry Ingestion Service Account
resource "google_service_account" "telemetry_ingestor" {
  account_id   = "${var.environment}-telemetry-ingestor"
  display_name = "Zero-Trust Telemetry Pipeline Ingestor (${var.environment})"
  project      = var.project_id
}

# 2. CMEK-Encrypted Pub/Sub Telemetry Stream & Dead-Letter Quarantine Topic
resource "google_pubsub_topic" "telemetry_dlq" {
  name         = "${var.environment}-stb-telemetry-dlq"
  project      = var.project_id
  kms_key_name = var.cmek_kms_key_id
}

resource "google_pubsub_topic" "telemetry_raw" {
  name                       = "${var.environment}-stb-telemetry-raw"
  project                    = var.project_id
  kms_key_name               = var.cmek_kms_key_id
  message_retention_duration = "86400s"
}

# 3. Time-Partitioned & Multi-Key Clustered BigQuery Curated Telemetry Table
resource "google_bigquery_dataset" "telemetry_curated" {
  dataset_id                 = "${replace(var.environment, "-", "_")}_telemetry_curated"
  project                    = var.project_id
  location                   = var.region
  delete_contents_on_destroy = false

  default_encryption_configuration {
    kms_key_name = var.cmek_kms_key_id
  }
}

resource "google_bigquery_table" "device_health_events" {
  dataset_id          = google_bigquery_dataset.telemetry_curated.dataset_id
  table_id            = "device_health_events"
  project             = var.project_id
  deletion_protection = true

  time_partitioning {
    type          = "DAY"
    field         = "event_timestamp"
    expiration_ms = 7776000000 # 90 days hot retention
  }

  clustering = ["firmware_version", "manufacture_year_week", "device_id"]
}
