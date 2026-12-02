variable "credentials" {
  description = "My Credentials"
  default     = "./keys/my-creds.json"
}

variable "project" {
  description = "Project"
  default     = "project-51e76b28-5fef-4ebc-958"
}

variable "location" {
  description = "Project location"
  default     = "ASIA-SOUTH2"
}

variable "bq_dataset_name" {
  description = "My BigQuery dataset Name"
  default     = "demo_dataset"
}

variable "gcs_bucket_name" {
  description = "My Cloud Storage bucket Name"
  default     = "project-51e76b28-5fef-4ebc-958-terra-bucket"
}

variable "gcs_storage_class" {
  description = "Bucket Storage Class"
  default     = "STANDARD"
}