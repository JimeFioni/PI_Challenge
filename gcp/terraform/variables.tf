# ============================================================
# variables.tf — GCP Terraform Variables
# PI Data Engineer Challenge 2026
# ============================================================

variable "project_id" {
  description = "ID del proyecto GCP"
  type        = string
  # Ejemplo: "pi-consulting-challenge-2026"
}

variable "region" {
  description = "Región GCP para los recursos"
  type        = string
  default     = "us-central1"
}

variable "sql_server_password" {
  description = "Password del usuario sa en Cloud SQL SQL Server"
  type        = string
  sensitive   = true
}

variable "sql_server_db" {
  description = "Nombre de la base de datos"
  type        = string
  default     = "Testing_ETL"
}

variable "sql_server_user" {
  description = "Usuario SQL Server"
  type        = string
  default     = "sa"
}

variable "databricks_host" {
  description = "URL del workspace Databricks (ej: https://abc.azuredatabricks.net)"
  type        = string
  default     = ""
}

variable "databricks_token" {
  description = "Personal Access Token de Databricks"
  type        = string
  sensitive   = true
  default     = ""
}

variable "databricks_job_id" {
  description = "ID del Job de Databricks a triggerear"
  type        = string
  default     = ""
}
