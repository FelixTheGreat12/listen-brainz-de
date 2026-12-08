variable "project_id" {
  description = "ID del proyecto de GCP donde se crea toda la infraestructura."
  type        = string
}

variable "location" {
  description = <<-EOT
    Region o multi-region para el bucket y para el dataset de BigQuery.
    Deben coincidir para no pagar salida de datos entre regiones.
    "EU" = multi-region europea (unos centimos al mes por el bucket).
    "US" = multi-region estadounidense, la que entra en la capa gratuita de GCS.
  EOT
  type        = string
  default     = "EU"
}

variable "dataset_id" {
  description = "ID del dataset de BigQuery que hara de capa DWH."
  type        = string
  default     = "listenbrainz"
}

variable "bucket_name" {
  description = <<-EOT
    Nombre del bucket de aterrizaje. Debe ser unico en todo GCS.
    Si se deja en null se usa "<project_id>-listenbrainz-raw", que ya es unico
    porque el project_id lo es.
  EOT
  type        = string
  default     = null
}
