locals {
  bucket_name = coalesce(var.bucket_name, "${var.project_id}-listenbrainz-raw")

  labels = {
    project = "listenbrainz-de"
    managed = "terraform"
  }
}

# Zona de aterrizaje: guarda los .tar.zst tal y como los publica ListenBrainz.
# force_destroy = false protege los datos: "terraform destroy" falla si el
# bucket tiene objetos, para no borrar la evidencia por accidente.
resource "google_storage_bucket" "raw" {
  name                        = local.bucket_name
  location                    = var.location
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  labels                      = local.labels

  versioning {
    enabled = false
  }
}

# Capa DWH: aqui viven las tablas crudas y los modelos de dbt.
resource "google_bigquery_dataset" "dwh" {
  dataset_id                 = var.dataset_id
  friendly_name              = "ListenBrainz DWH"
  description                = "Almacen del pipeline ListenBrainz: listens crudos y modelos dbt."
  location                   = var.location
  delete_contents_on_destroy = false
  labels                     = local.labels
}

# Usuario tecnico para los scripts de ingesta, dbt y Kestra.
# No se usa la cuenta personal: asi el pipeline funciona igual en Docker.
resource "google_service_account" "pipeline" {
  account_id   = "listenbrainz-pipeline"
  display_name = "ListenBrainz pipeline"
  description  = "Cuenta usada por los scripts de ingesta, dbt y Kestra."
}

# Permisos minimos para el trabajo real del pipeline:
#   - escribir y leer objetos en el bucket de aterrizaje
#   - crear/leer tablas en BigQuery y lanzar jobs de carga y consulta
resource "google_storage_bucket_iam_member" "raw_object_admin" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "bq_data_editor" {
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}
