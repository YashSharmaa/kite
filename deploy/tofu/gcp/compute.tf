resource "google_service_account" "nodes" {
  account_id   = "${var.name}-nodes"
  display_name = "Kite: nodes of the cluster"
}

resource "google_project_iam_member" "nodes" {
  project = var.project
  role    = "roles/container.defaultNodeServiceAccount"
  member  = google_service_account.nodes.member
}

resource "google_project_iam_member" "pull" {
  project = coalesce(var.registry_project, var.project)
  role    = "roles/artifactregistry.reader"
  member  = google_service_account.nodes.member
}

# Autopilot: Google runs the nodes, and a small installation pays for its pods only.
resource "google_container_cluster" "kite" {
  name                = var.name
  location            = var.region
  enable_autopilot    = true
  network             = local.net
  subnetwork          = local.subnet
  deletion_protection = var.deletion_protection
  release_channel { channel = "STABLE" }
  ip_allocation_policy {
    cluster_secondary_range_name  = var.network.pods_range
    services_secondary_range_name = var.network.services_range
  }
  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = length(var.admin_cidrs) == 0
  }
  master_authorized_networks_config {
    dynamic "cidr_blocks" {
      for_each = var.admin_cidrs
      content { cidr_block = cidr_blocks.value }
    }
  }
  cluster_autoscaling {
    auto_provisioning_defaults {
      service_account = google_service_account.nodes.email
      oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    }
  }
  depends_on = [google_project_service.kite, google_project_iam_member.nodes, google_project_iam_member.pull]
}

locals {
  vault  = { for k, s in google_secret_manager_secret.key : k => "gcp-sm://${var.project}/${s.secret_id}" }
  master = [for k in var.privacy_keys : "gcp-kms://${var.project}/${var.region}/${google_kms_key_ring.kite.name}/${google_kms_crypto_key.privacy[k].name}"]
  db     = local.own_db ? [{ ipBlock = { cidr = "${google_sql_database_instance.kite[0].private_ip_address}/32" } }] : [for c in var.database.cidrs : { ipBlock = { cidr = c } }]
  values = {
    url        = var.url
    image      = { for k, v in var.image : k => v if v != null }
    tenant     = var.tenant
    telemetry  = var.telemetry == "none" ? { exporter = "none", endpoint = "" } : { exporter = "otlp", endpoint = var.telemetry }
    repository = merge({ signers = [for s in var.signers : { for k, v in s : k => v if v != false }] }, { for k, v in { remote = var.repository.remote, username = var.repository.username, token = local.vault.repository } : k => v })
    signIn     = var.sign_in
    privacy    = { region = var.privacy_region }
    audit      = { store = "gcs", url = "gs://${google_storage_bucket.audit.name}/checkpoints" }
    keys       = { audit = local.vault.audit, privacy = local.master[0], privacyEarlier = slice(local.master, 1, length(local.master)), sources = [local.vault.sources], calls = [local.vault.calls], identity = local.vault.identity, approvals = [local.vault.approvals], links = local.vault.links }
    database = jsondecode(local.own_db ? jsonencode({
      hosts          = ["${google_sql_database_instance.kite[0].private_ip_address}:5432"]
      name           = "kite", user = google_sql_user.identity["app"].name, workerUser = local.scaled ? google_sql_user.identity["worker"].name : "", auth = "gcp"
      tls            = "verify-ca", caPem = google_sql_database_instance.kite[0].server_ca_cert[0].cert # it names no host
      owner          = { user = google_sql_user.owner[0].name, auth = "password", password = local.vault.owner }
      maxConnections = local.connections
    }) : jsonencode({ for k, v in var.database : k => v if k != "cidrs" }))
    objects = { store = "gcs", url = "gs://${google_storage_bucket.kite["data"].name}/objects" }
    bus = jsondecode(local.own_bus ? jsonencode({
      kind = "kafka", servers = "bootstrap.${google_managed_kafka_cluster.kite[0].cluster_id}.${var.region}.managedkafka.${var.project}.cloud.goog:9092"
      auth = "gcp", protocol = "SASL_SSL", create = false
    }) : var.bus == null ? jsonencode({ kind = "local" }) : jsonencode({ for k, v in var.bus : k => v if k != "cidrs" }))
    tables = jsondecode(local.own_tables ? jsonencode({
      catalog    = "rest", uri = "https://biglake.googleapis.com/iceberg/v1/restcatalog", warehouse = "gs://${google_biglake_iceberg_catalog.kite[0].name}"
      properties = { auth = { type = "google" }, "header.x-goog-user-project" = var.project }
    }) : var.catalog == null ? jsonencode({ catalog = "sqlite" }) : jsonencode(var.catalog))
    backup         = { enabled = true, store = "gcs", url = "gs://${google_storage_bucket.kite["backup"].name}/objects", user = local.own_db ? google_sql_user.identity["backup"].name : "kite_backup" }
    serviceAccount = { for k, sa in merge({ annotations = "app", ownerAnnotations = "owner", backupAnnotations = "backup" }, local.scaled ? { workerAnnotations = "worker" } : {}) : k => { "iam.gke.io/gcp-service-account" = google_service_account.kite[sa].email } }
    sources        = var.sources
    network = {
      egress = merge(
        { database = { to = local.db } },
        { cloud-identity = { to = [{ ipBlock = { cidr = "169.254.169.254/32" } }] } }, # the node asks for the tokens
        local.new_net ? { for k in concat(["objects", "audit-store", "backup-store", "vault"], local.own_tables ? ["catalog"] : []) : k => { to = [{ ipBlock = { cidr = local.google_cidr } }] } } : {},
        local.own_bus && local.new_net ? { bus = { to = [{ ipBlock = { cidr = var.network.address_space } }] } } : {},
      )
    }
  }
}

module "kite" {
  source       = "../common"
  platform     = "kubernetes"
  size         = var.size
  name         = "kite"
  namespace    = "kite"
  values       = local.values
  extra_values = var.values
  depends_on = [
    google_service_account_iam_member.pod, google_storage_bucket_iam_member.kite, google_storage_bucket_iam_member.audit, google_project_iam_member.kite,
    google_secret_manager_secret_version.key, google_secret_manager_secret_iam_member.kite, google_project_iam_member.named, google_sql_database.kite, google_kms_crypto_key_iam_member.privacy,
    google_managed_kafka_topic.kite,
  ]
}

output "address" {
  description = "What the name in `url` has to point to: an ingress or gateway of yours in front of this service"
  value       = "service kite/kite in ${google_container_cluster.kite.name}"
}
output "kubeconfig" { value = "gcloud container clusters get-credentials ${google_container_cluster.kite.name} --region ${var.region} --project ${var.project}" }
