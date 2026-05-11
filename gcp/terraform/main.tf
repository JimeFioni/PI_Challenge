# ============================================================
# main.tf — GCP Infrastructure para PI Data Engineer Challenge
# Terraform >= 1.7 | Provider google ~> 5.0
# ============================================================
# Recursos creados:
#   - GCS Bucket (landing zone + logs)
#   - Artifact Registry (imagen Docker del ETL)
#   - Cloud Run Job (ejecuta el ETL container)
#   - Cloud Scheduler (lunes 5:00 AM)
#   - Service Account con IAM mínimo
#   - Secret Manager (credenciales DB)
# ============================================================

terraform {
  required_version = ">= 1.7.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
  # Recomendado: backend remoto en GCS
  # backend "gcs" {
  #   bucket = "pi-challenge-terraform-state"
  #   prefix = "etl/state"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# ── Habilitar APIs requeridas ────────────────────────────────────────────────
resource "google_project_service" "apis" {
  for_each = toset([
    "run.googleapis.com",
    "cloudscheduler.googleapis.com",
    "secretmanager.googleapis.com",
    "artifactregistry.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",
    "sqladmin.googleapis.com",
    "bigquery.googleapis.com",
  ])
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# ── Service Account del ETL ──────────────────────────────────────────────────
resource "google_service_account" "etl_sa" {
  account_id   = "pi-etl-runner"
  display_name = "PI Challenge ETL Runner"
  description  = "SA usado por Cloud Run Job para ejecutar el pipeline ETL"
  depends_on   = [google_project_service.apis]
}

# ── GCS Bucket: landing zone ─────────────────────────────────────────────────
resource "google_storage_bucket" "etl_data" {
  name          = "${var.project_id}-pi-etl-data"
  location      = var.region
  force_destroy = false

  versioning { enabled = true }

  lifecycle_rule {
    condition { age = 90 }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition { age = 365 }
    action    { type = "Delete" }
  }

  uniform_bucket_level_access = true
  depends_on                  = [google_project_service.apis]
}

resource "google_storage_bucket_iam_member" "etl_sa_gcs" {
  bucket = google_storage_bucket.etl_data.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.etl_sa.email}"
}

# ── Artifact Registry ────────────────────────────────────────────────────────
resource "google_artifact_registry_repository" "etl_repo" {
  repository_id = "pi-etl-images"
  format        = "DOCKER"
  location      = var.region
  description   = "PI Challenge ETL Docker images"
  depends_on    = [google_project_service.apis]
}

resource "google_artifact_registry_repository_iam_member" "etl_sa_ar" {
  location   = var.region
  repository = google_artifact_registry_repository.etl_repo.repository_id
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.etl_sa.email}"
}

# ── Secret Manager: credenciales de base de datos ────────────────────────────
resource "google_secret_manager_secret" "db_password" {
  secret_id = "pi-etl-db-password"
  replication {
    auto {}
  }
  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_iam_member" "etl_sa_secret" {
  secret_id = google_secret_manager_secret.db_password.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.etl_sa.email}"
}

# ── Cloud SQL: SQL Server 2019 Express ──────────────────────────────────────
resource "google_sql_database_instance" "mssql" {
  name             = "pi-challenge-sql"
  database_version = "SQLSERVER_2019_EXPRESS"
  region           = var.region

  settings {
    tier              = "db-custom-1-3840"  # Mínimo para SQL Server
    availability_type = "ZONAL"

    ip_configuration {
      ipv4_enabled = true
      authorized_networks {
        name  = "all"
        value = "0.0.0.0/0"  # En prod: restringir a IPs de Databricks
      }
    }

    backup_configuration {
      enabled = true
    }
  }

  root_password       = var.sql_server_password
  deletion_protection = false
  depends_on          = [google_project_service.apis]
}

resource "google_sql_database" "testing_etl" {
  name     = "Testing_ETL"
  instance = google_sql_database_instance.mssql.name
}

# Nota: en Cloud SQL SQL Server el admin es 'sqlserver' (root_password lo configura).
# No es necesario crear un usuario separado.

# ── Secret Manager: password SQL Server ─────────────────────────────────────
resource "google_secret_manager_secret_version" "db_password_version" {
  secret      = google_secret_manager_secret.db_password.id
  secret_data = var.sql_server_password
}

# ── Cloud Run Job ────────────────────────────────────────────────────────────
resource "google_cloud_run_v2_job" "etl_job" {
  name     = "pi-etl-unificado"
  location = var.region

  template {
    template {
      service_account = google_service_account.etl_sa.email

      timeout = "3600s"

      containers {
        image = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.etl_repo.repository_id}/pi-etl:latest"

        resources {
          limits = {
            cpu    = "2"
            memory = "4Gi"
          }
        }

        env {
          name  = "GCS_BUCKET_NAME"
          value = google_storage_bucket.etl_data.name
        }
        env {
          name  = "SQL_SERVER_HOST"
          value = google_sql_database_instance.mssql.public_ip_address
        }
        env {
          name  = "SQL_SERVER_DB"
          value = var.sql_server_db
        }
        env {
          name  = "SQL_SERVER_USER"
          value = var.sql_server_user
        }
        env {
          name = "SQL_SERVER_PASS"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.db_password.secret_id
              version = "latest"
            }
          }
        }
        env {
          name  = "DATABRICKS_HOST"
          value = var.databricks_host
        }
        env {
          name  = "DATABRICKS_TOKEN"
          value = var.databricks_token  # En prod usar Secret Manager
        }
        env {
          name  = "DATABRICKS_JOB_ID"
          value = var.databricks_job_id
        }
        env {
          name  = "RUN_MODE"
          value = "databricks"
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# ── Cloud Scheduler: Lunes 5:00 AM (UTC-3 Argentina → 8:00 AM UTC) ──────────
resource "google_cloud_scheduler_job" "etl_weekly" {
  name        = "pi-etl-weekly-trigger"
  description = "Dispara el ETL pipeline todos los lunes a las 5:00 AM (hora Argentina)"
  schedule    = "0 5 * * MON"   # 5:00 AM hora Argentina (time_zone ya es America/Argentina/Cordoba)
  time_zone   = "America/Argentina/Cordoba"

  http_target {
    http_method = "POST"
    uri         = "https://${var.region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.etl_job.name}:run"

    oauth_token {
      service_account_email = google_service_account.etl_sa.email
    }
  }

  depends_on = [
    google_project_service.apis,
    google_cloud_run_v2_job.etl_job
  ]
}

# ── Outputs útiles ───────────────────────────────────────────────────────────
output "gcs_bucket_name" {
  description = "Nombre del bucket GCS landing zone"
  value       = google_storage_bucket.etl_data.name
}

output "cloud_run_job_name" {
  description = "Nombre del Cloud Run Job"
  value       = google_cloud_run_v2_job.etl_job.name
}

output "scheduler_job_name" {
  description = "Nombre del Cloud Scheduler Job"
  value       = google_cloud_scheduler_job.etl_weekly.name
}

output "docker_registry" {
  description = "URL del Artifact Registry"
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.etl_repo.repository_id}"
}

output "sql_server_public_ip" {
  description = "IP pública de Cloud SQL SQL Server"
  value       = google_sql_database_instance.mssql.public_ip_address
}

output "sql_server_connection_name" {
  description = "Connection name para Cloud SQL Proxy"
  value       = google_sql_database_instance.mssql.connection_name
}

# ── BigQuery: dataset para Looker Studio ─────────────────────────────────────
resource "google_bigquery_dataset" "etl_dataset" {
  dataset_id  = "etl_pipeline"
  location    = "US"
  description = "PI Challenge 2026 — datos del pipeline ETL para Looker Studio"

  labels = {
    env     = "production"
    project = "pi-challenge-2026"
  }

  access {
    role          = "OWNER"
    user_by_email = google_service_account.etl_sa.email
  }

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_table" "unificado" {
  dataset_id = google_bigquery_dataset.etl_dataset.dataset_id
  table_id   = "unificado"
  description = "Datos unificados del ETL — fuente principal para Looker Studio"

  time_partitioning {
    type  = "DAY"
    field = "sync_ts"
  }

  schema = jsonencode([
    { name = "ID",          type = "STRING",    mode = "NULLABLE" },
    { name = "MUESTRA",     type = "STRING",    mode = "NULLABLE" },
    { name = "RESULTADO",   type = "STRING",    mode = "NULLABLE" },
    { name = "FECHA_COPIA", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "sync_ts",     type = "TIMESTAMP", mode = "REQUIRED" },
  ])
}

resource "google_bigquery_table" "etl_logs" {
  dataset_id = google_bigquery_dataset.etl_dataset.dataset_id
  table_id   = "etl_logs"
  description = "Logs de ejecución del pipeline ETL"

  time_partitioning {
    type  = "DAY"
    field = "sync_ts"
  }

  schema = jsonencode([
    { name = "log_id",                    type = "INTEGER",   mode = "NULLABLE" },
    { name = "fecha_ejecucion",           type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "duracion_segundos",         type = "FLOAT",     mode = "NULLABLE" },
    { name = "filas_leidas",              type = "INTEGER",   mode = "NULLABLE" },
    { name = "filas_insertadas",          type = "INTEGER",   mode = "NULLABLE" },
    { name = "filas_actualizadas",        type = "INTEGER",   mode = "NULLABLE" },
    { name = "filas_duplicadas_omitidas", type = "INTEGER",   mode = "NULLABLE" },
    { name = "estado",                   type = "STRING",    mode = "NULLABLE" },
    { name = "mensaje",                  type = "STRING",    mode = "NULLABLE" },
    { name = "sync_ts",                  type = "TIMESTAMP", mode = "REQUIRED" },
  ])
}

# IAM: el SA del ETL puede escribir en BigQuery
resource "google_project_iam_member" "etl_bq_editor" {
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.etl_sa.email}"
}

output "looker_studio_url" {
  description = "URL para conectar Looker Studio al dataset BigQuery"
  value       = "https://lookerstudio.google.com/ → Nueva fuente → BigQuery → Proyecto: ${var.project_id} → Dataset: etl_pipeline"
}

output "bigquery_dataset" {
  description = "Dataset BigQuery para Looker Studio"
  value       = "${var.project_id}.etl_pipeline"
}
