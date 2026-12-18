variable "project_id" {
  description = "Target GCP Project ID for the zero-trust telemetry platform"
  type        = string
}

variable "region" {
  description = "GCP region (e.g., northamerica-northeast1)"
  type        = string
  default     = "northamerica-northeast1"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "prod"
}

variable "cmek_kms_key_id" {
  description = "Cloud KMS CryptoKey resource ID for Customer-Managed Encryption Keys (CMEK)"
  type        = string
}
