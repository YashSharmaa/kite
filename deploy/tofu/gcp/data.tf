# One service account for each: what people reach, the workers, the job that changes the tables, and the copy for
# backups. None has a key. The workers read every secret but "calls" and those named kite-serve-*, which only serve needs.
locals {
  kites = local.scaled ? ["app", "worker"] : ["app"]
}

resource "google_service_account" "kite" {
  for_each     = toset(concat(local.kites, ["owner", "backup"]))
  account_id   = "${var.name}-${each.key}"
  display_name = "Kite: ${each.key}"
}

resource "google_service_account_iam_member" "pod" {
  for_each           = merge({ app = "kite", owner = "kite-prepare", backup = "kite-backup" }, local.scaled ? { worker = "kite-worker" } : {})
  service_account_id = google_service_account.kite[each.key].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project}.svc.id.goog[kite/${each.value}]"
  depends_on         = [google_container_cluster.kite]
}

resource "google_kms_key_ring" "kite" {
  name       = local.unique
  location   = var.region
  depends_on = [google_project_service.kite]
}

resource "google_kms_crypto_key" "kite" {
  name            = "kite"
  key_ring        = google_kms_key_ring.kite.id
  rotation_period = "7776000s"
}

data "google_storage_project_service_account" "storage" {}

resource "google_kms_crypto_key_iam_member" "storage" {
  crypto_key_id = google_kms_crypto_key.kite.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${data.google_storage_project_service_account.storage.email_address}"
}

resource "google_storage_bucket" "kite" {
  for_each                    = toset(["data", "backup", "logs"])
  name                        = "${local.unique}-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = !var.deletion_protection
  versioning { enabled = true }
  soft_delete_policy { retention_duration_seconds = 1209600 }
  encryption { default_kms_key_name = google_kms_crypto_key.kite.id }
  dynamic "logging" {
    for_each = each.key == "logs" ? [] : [1]
    content { log_bucket = "${local.unique}-logs" }
  }
  lifecycle_rule {
    action { type = "Delete" }
    condition { days_since_noncurrent_time = 16 } # and 14 more of soft_delete_policy
  }
  dynamic "lifecycle_rule" {
    for_each = each.key == "logs" ? [90] : []
    content {
      action { type = "Delete" }
      condition { age = lifecycle_rule.value }
    }
  }
  depends_on = [google_kms_crypto_key_iam_member.storage]
}

# Checkpoints of the audit log: what was written stays until its time is over, whoever asks.
resource "google_storage_bucket" "audit" {
  name                        = "${local.unique}-audit"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  retention_policy {
    retention_period = tostring(var.audit.days * 86400)
    is_locked        = var.audit.locked
  }
  encryption { default_kms_key_name = google_kms_crypto_key.kite.id }
  logging { log_bucket = google_storage_bucket.kite["logs"].name }
  depends_on = [google_kms_crypto_key_iam_member.storage]
}

resource "google_storage_bucket_iam_member" "audit" { # creates and reads; replacing would need the right to delete
  for_each = { for pair in setproduct(["roles/storage.objectCreator", "roles/storage.objectViewer"], local.kites) : join(" ", pair) => pair }
  bucket   = google_storage_bucket.audit.name
  role     = each.value[0]
  member   = google_service_account.kite[each.value[1]].member
}

locals {
  bucket_roles = merge({ for k in local.kites : "${k}_data" => ["data", "roles/storage.objectUser", k] }, {
    backup_read = ["data", "roles/storage.objectUser", "backup"] # it also writes a clock and the repository
    restore     = ["data", "roles/storage.objectUser", "owner"]
    restores    = ["backup", "roles/storage.objectViewer", "owner"]
    backup_copy = ["backup", "roles/storage.objectUser", "backup"]
  })
  project_roles = merge(
    { for k in concat(local.kites, ["backup"]) : "sql_${k}" => [k, "roles/cloudsql.instanceUser"] if local.own_db },
    local.own_bus && local.scaled ? { bus_worker = ["worker", "roles/managedkafka.client"] } : {},
    local.own_tables && local.scaled ? { tables_worker = ["worker", "roles/biglake.editor"], quota_worker = ["worker", "roles/serviceusage.serviceUsageConsumer"] } : {},
    local.own_bus ? { bus = ["app", "roles/managedkafka.client"], bus_owner = ["owner", "roles/managedkafka.client"], bus_backup = ["backup", "roles/managedkafka.client"] } : {},
    local.own_tables ? { tables = ["app", "roles/biglake.editor"], tables_owner = ["owner", "roles/biglake.editor"], tables_backup = ["backup", "roles/biglake.viewer"], quota_owner = ["owner", "roles/serviceusage.serviceUsageConsumer"], quota_backup = ["backup", "roles/serviceusage.serviceUsageConsumer"], quota = ["app", "roles/serviceusage.serviceUsageConsumer"] } : {},
  )
}

resource "google_storage_bucket_iam_member" "kite" {
  for_each = local.bucket_roles
  bucket   = google_storage_bucket.kite[each.value[0]].name
  role     = each.value[1]
  member   = google_service_account.kite[each.value[2]].member
}

resource "google_project_iam_member" "kite" {
  for_each = local.project_roles
  project  = var.project
  role     = each.value[1]
  member   = google_service_account.kite[each.value[0]].member
}

resource "google_sql_database_instance" "kite" {
  count               = local.own_db ? 1 : 0
  name                = local.unique
  region              = var.region
  database_version    = "POSTGRES_17"
  deletion_protection = var.deletion_protection
  settings {
    tier                        = { small = "db-custom-1-3840", medium = "db-custom-4-16384", large = "db-custom-16-65536" }[var.size]
    edition                     = "ENTERPRISE"
    availability_type           = local.scaled ? "REGIONAL" : "ZONAL"
    disk_autoresize             = true
    deletion_protection_enabled = var.deletion_protection
    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
      transaction_log_retention_days = 7
      backup_retention_settings { retained_backups = 14 }
    }
    ip_configuration {
      ipv4_enabled    = false
      private_network = local.net
      ssl_mode        = "ENCRYPTED_ONLY"
    }
    dynamic "database_flags" {
      for_each = {
        "cloudsql.iam_authentication" = "on", log_connections = "on", log_disconnections = "on", log_lock_waits = "on"
        log_checkpoints               = "on", log_temp_files = "0", max_connections = tostring(local.connections)
      }
      content {
        name  = database_flags.key
        value = database_flags.value
      }
    }
    insights_config { query_insights_enabled = true }
  }
  depends_on = [google_service_networking_connection.services, google_project_service.kite]
}

resource "google_sql_database" "kite" {
  count    = local.own_db ? 1 : 0
  name     = "kite"
  instance = google_sql_database_instance.kite[0].name
}

resource "google_sql_user" "identity" {
  for_each = local.own_db ? toset(concat(local.kites, ["backup"])) : []
  instance = google_sql_database_instance.kite[0].name
  name     = trimsuffix(google_service_account.kite[each.key].email, ".gserviceaccount.com")
  type     = "CLOUD_IAM_SERVICE_ACCOUNT"
}

resource "google_sql_user" "owner" { # a user with IAM sign-in may not make roles
  count               = local.own_db ? 1 : 0
  instance            = google_sql_database_instance.kite[0].name
  name                = "kite_owner"
  password_wo         = ephemeral.random_bytes.key["owner"].hex
  password_wo_version = 1
}

resource "google_managed_kafka_cluster" "kite" {
  count      = local.own_bus ? 1 : 0
  cluster_id = var.name
  location   = var.region
  capacity_config {
    vcpu_count   = var.size == "large" ? 12 : 3
    memory_bytes = var.size == "large" ? 51539607552 : 12884901888
  }
  gcp_config {
    access_config {
      network_configs { subnet = local.subnet }
    }
  }
  depends_on = [google_project_service.kite]
}

resource "google_managed_kafka_topic" "kite" {
  for_each           = local.own_bus ? local.topics : {}
  topic_id           = each.key
  cluster            = google_managed_kafka_cluster.kite[0].cluster_id
  location           = var.region
  partition_count    = each.value
  replication_factor = 3
  configs            = { "retention.ms" = tostring(var.bus_keep_days * 86400000), "cleanup.policy" = "delete" }
}

resource "google_biglake_iceberg_catalog" "kite" {
  count           = local.own_tables ? 1 : 0
  name            = google_storage_bucket.kite["data"].name
  catalog_type    = "CATALOG_TYPE_GCS_BUCKET"
  credential_mode = "CREDENTIAL_MODE_END_USER"
  depends_on      = [google_project_service.kite]
}

# The keys are made here and written to the vault; the state never sees them. They are never made again.
ephemeral "random_bytes" "key" {
  for_each = toset(["audit", "sources", "calls", "identity", "approvals", "links", "owner"])
  length   = 32
}

resource "google_secret_manager_secret" "key" {
  for_each            = toset(["audit", "sources", "calls", "identity", "approvals", "links", "owner", "repository"])
  secret_id           = "${local.unique}-${each.key}"
  deletion_protection = var.deletion_protection
  replication {
    user_managed {
      replicas { location = var.region }
    }
  }
  depends_on = [google_project_service.kite]
}

resource "google_secret_manager_secret_version" "key" {
  for_each               = google_secret_manager_secret.key
  secret                 = each.value.id
  secret_data_wo         = each.key == "owner" ? ephemeral.random_bytes.key[each.key].hex : each.key == "repository" ? var.repository_token : ephemeral.random_bytes.key[each.key].base64
  secret_data_wo_version = 1
}

resource "google_secret_manager_secret_iam_member" "kite" {
  for_each  = { for pair in setproduct(concat(local.kites, ["owner", "backup"]), keys(google_secret_manager_secret.key)) : "${pair[0]}-${pair[1]}" => pair if(pair[0] == "owner" || pair[1] != "owner") && !(pair[0] == "worker" && pair[1] == "calls") }
  secret_id = google_secret_manager_secret.key[each.value[1]].id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.kite[each.value[0]].member
}

# Secrets that you add for sources, and those that only serve reads.
resource "google_project_iam_member" "named" {
  for_each = merge({ for k in local.kites : "${k}-source" => [k, "kite-source-"] }, { app-serve = ["app", "kite-serve-"] })
  project  = var.project
  role     = "roles/secretmanager.secretAccessor"
  member   = google_service_account.kite[each.value[0]].member
  condition {
    title      = each.value[1]
    expression = "resource.name.startsWith(\"projects/${data.google_project.this.number}/secrets/${each.value[1]}\")"
  }
}

# The master key of people's records never leaves the key service, and Kite may only wrap and unwrap other keys with it.
resource "google_kms_crypto_key" "privacy" {
  for_each        = toset(var.privacy_keys)
  name            = "privacy-${each.key}"
  key_ring        = google_kms_key_ring.kite.id
  rotation_period = "7776000s"
}

resource "google_kms_crypto_key_iam_member" "privacy" {
  for_each      = { for pair in setproduct(var.privacy_keys, concat(local.kites, ["owner"])) : join("-", pair) => pair }
  crypto_key_id = google_kms_crypto_key.privacy[each.value[0]].id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = google_service_account.kite[each.value[1]].member
}
