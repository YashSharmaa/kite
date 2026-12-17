# Plans and applies against providers that only pretend: no cloud is contacted.
mock_provider "google" {
  mock_resource "google_compute_network" {
    defaults = { id = "projects/kite-example/global/networks/kite" }
  }
  mock_resource "google_compute_subnetwork" {
    defaults = { id = "projects/kite-example/regions/europe-west3/subnetworks/kite" }
  }
  mock_resource "google_kms_key_ring" {
    defaults = { id = "projects/kite-example/locations/europe-west3/keyRings/kite" }
  }
  mock_resource "google_kms_crypto_key" {
    defaults = { id = "projects/kite-example/locations/europe-west3/keyRings/kite/cryptoKeys/kite" }
  }
  mock_resource "google_secret_manager_secret" {
    defaults = { id = "projects/kite-example/secrets/kite" }
  }
  mock_resource "google_service_account" {
    defaults = { name = "projects/kite/serviceAccounts/kite@kite.iam.gserviceaccount.com", email = "kite@kite.iam.gserviceaccount.com", member = "serviceAccount:kite@kite.iam.gserviceaccount.com" }
  }
  mock_resource "google_sql_database_instance" {
    defaults = { private_ip_address = "10.60.240.5", server_ca_cert = [{ cert = "PEM", common_name = "x", create_time = "x", expiration_time = "x", sha1_fingerprint = "x" }] }
  }
}
mock_provider "kubernetes" {}
variables {
  project          = "kite-example"
  region           = "europe-west3"
  privacy_region   = "eu"
  url              = "https://kite.example.com"
  admin_cidrs      = ["192.0.2.10/32"]
  tenant           = "example"
  telemetry        = "http://collector.example.com:4318"
  repository       = { remote = "https://git.example.com/kite/brain.git" }
  repository_token = "for-tests"
  signers          = [{ name = "ana", key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4f" }, { name = "ben", key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICAhIiMkJSYnKCkqKywtLi8wMTIzNDU2Nzg5Ojs8PT4/" }]
  sign_in          = { issuer = "https://login.example.com", audience = "api://kite", jwksUrl = "https://login.example.com/keys" }
  image            = { registry = "registry.example.com", tag = "0.1.0" }
}

run "small" {
  override_resource { target = module.kite.helm_release.kite } # the chart is rendered for real, but installed nowhere
  assert {
    condition     = module.kite.kinds.Deployment == 1 && module.kite.kinds.Job == 2
    error_message = "A small installation is one pod, the job before it and the check after it."
  }
  assert {
    condition     = google_container_cluster.kite.private_cluster_config[0].enable_private_nodes && !google_sql_database_instance.kite[0].settings[0].ip_configuration[0].ipv4_enabled
    error_message = "Nodes and database have private addresses only."
  }
}

run "audit" {
  override_resource { target = module.kite.helm_release.kite }
  assert {
    condition     = google_storage_bucket.audit.retention_policy[0].retention_period == "31536000" && !contains(keys(google_storage_bucket_iam_member.audit), "roles/storage.objectUser")
    error_message = "Kite adds to the audit bucket; nobody changes or deletes there."
  }
}

run "medium" {
  override_resource { target = module.kite.helm_release.kite } # the chart is rendered for real, but installed nowhere
  variables {
    size                = "medium"
    deletion_protection = false
  }
  assert {
    condition     = !contains(keys(google_secret_manager_secret_iam_member.kite), "worker-calls") && contains(keys(google_secret_manager_secret_iam_member.kite), "worker-audit") && length(google_service_account.kite) == 4
    error_message = "the workers have an identity of their own, without the secrets that only serve reads"
  }
  assert {
    condition     = contains(keys(google_managed_kafka_topic.kite), "outside") && google_managed_kafka_topic.kite["audit"].partition_count == 1 && google_managed_kafka_topic.kite["signals"].partition_count == 12
    error_message = "Every topic that Kite's code names is made, with its partitions."
  }
  assert {
    condition     = module.kite.kinds.Deployment == 3 && module.kite.kinds.PodDisruptionBudget == 2
    error_message = "Medium has serve, worker and backup."
  }
  assert {
    condition     = endswith(local.values.repository.token, "repository")
    error_message = "The token of the Git server comes from the vault."
  }
}

run "new_master_key" {
  override_resource { target = module.kite.helm_release.kite }
  variables { privacy_keys = ["2", "1"] }
  assert {
    condition     = length(local.values.keys.privacyEarlier) == 1 && endswith(local.values.keys.privacy, local.master[0]) && local.master[0] != null
    error_message = "The new key is in use, and the one before it still opens what it wrapped."
  }
}
