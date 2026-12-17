# Plans and applies against providers that only pretend: no cloud is contacted.
mock_provider "aws" {
  mock_resource "aws_s3_bucket" {
    defaults = { arn = "arn:aws:s3:::kite" }
  }
  mock_resource "aws_kms_key" {
    defaults = { arn = "arn:aws:kms:eu-central-1:123456789012:key/1" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/kite" }
  }
  mock_resource "aws_secretsmanager_secret" {
    defaults = { arn = "arn:aws:secretsmanager:eu-central-1:123456789012:secret:kite" }
  }
  mock_resource "aws_msk_cluster" {
    defaults = { arn = "arn:aws:kafka:eu-central-1:123456789012:cluster/kite/1", bootstrap_brokers_sasl_iam = "b-1.example.com:9098" }
  }
  mock_resource "aws_msk_configuration" {
    defaults = { arn = "arn:aws:kafka:eu-central-1:123456789012:configuration/kite/1" }
  }
  mock_resource "aws_lb" {
    defaults = { arn = "arn:aws:elasticloadbalancing:eu-central-1:123456789012:loadbalancer/app/kite/1" }
  }
  mock_resource "aws_lb_target_group" {
    defaults = { arn = "arn:aws:elasticloadbalancing:eu-central-1:123456789012:targetgroup/kite/1" }
  }
  mock_resource "aws_ecs_cluster" {
    defaults = { arn = "arn:aws:ecs:eu-central-1:123456789012:cluster/kite" }
  }
  mock_resource "aws_ecs_task_definition" {
    defaults = { arn = "arn:aws:ecs:eu-central-1:123456789012:task-definition/kite:1" }
  }
  mock_resource "aws_s3tables_table_bucket" {
    defaults = { arn = "arn:aws:s3tables:eu-central-1:123456789012:bucket/kite" }
  }
  mock_resource "aws_vpc" {
    defaults = { arn = "arn:aws:ec2:eu-central-1:123456789012:vpc/vpc-1" }
  }
  mock_resource "aws_rds_cluster" {
    defaults = { endpoint = "kite.example.com", cluster_resource_id = "cluster-1", master_user_secret = [{ secret_arn = "arn:aws:secretsmanager:eu-central-1:123456789012:secret:owner", secret_status = "active", kms_key_id = "1" }] }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{}" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-central-1a", "eu-central-1b", "eu-central-1c"] }
  }
  mock_data "aws_vpc" {
    defaults = { cidr_block = "10.60.0.0/16" }
  }
}
mock_provider "kubernetes" {}
variables {
  region           = "eu-central-1"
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
    condition     = aws_rds_cluster.kite[0].iam_database_authentication_enabled && aws_rds_cluster.kite[0].storage_encrypted
    error_message = "The database is encrypted, and Kite signs in without a password."
  }
}

run "containers" {
  variables {
    platform    = "containers"
    certificate = "arn:aws:acm:eu-central-1:123456789012:certificate/1"
    sources     = { connectors = ["mongodb"], inside = ["10.20.0.0/16"] }
  }
  assert {
    condition     = contains(keys(aws_vpc_security_group_egress_rule.kite), "27017") && !contains(keys(aws_vpc_security_group_egress_rule.kite), "1521") && module.kite.containers.serve.env["KITE__FABRIC__ADDED__INTERNAL_HOSTS"] == "[\"10.20.0.0/16\"]"
    error_message = "The network and Kite itself open the same: the ports of the products and the networks that you name."
  }
  assert {
    condition     = module.kite.containers.serve.env["KITE__ADAPTERS__STATE"] == "\"postgres\"" && module.kite.containers.database.command[2] == "database"
    error_message = "The container service has to run what the chart says."
  }
}

run "audit" {
  override_resource { target = module.kite.helm_release.kite }
  assert {
    condition     = contains([for s in local.may.app : join(",", s.actions)], "s3:ListBucket,s3:GetObject,s3:PutObject") && aws_s3_bucket.kite["audit"].object_lock_enabled
    error_message = "Kite adds to the audit bucket; nobody changes or deletes there."
  }
  assert {
    condition = (
      anytrue([for s in local.may.backup : contains(s.actions, "s3:DeleteObject") && contains(s.on, "${aws_s3_bucket.kite["backup"].arn}/*")])
      && alltrue([for c in ["data", "backup"] : one(aws_s3_bucket_lifecycle_configuration.kite[c].rule[*].noncurrent_version_expiration[0].noncurrent_days) == 30])
    )
    error_message = "Old copies have to go, and what S3 keeps of them as well: people who were erased are in them."
  }
}

run "tables" {
  override_resource { target = module.kite.helm_release.kite }
  variables {
    size = "medium"
  }
  assert {
    condition     = !anytrue([for s in concat(local.may.app, local.may.owner, local.may.backup) : anytrue([for a in s.actions : can(regex("s3tables:(\\*|DeleteTableBucket|Put.*(Policy|Encryption))", a))])])
    error_message = "Nobody of Kite may delete the bucket of its tables or open it to others."
  }
}

run "medium" {
  override_resource { target = module.kite.helm_release.kite } # the chart is rendered for real, but installed nowhere
  variables {
    size                = "medium"
    deletion_protection = false
  }
  assert {
    condition     = !anytrue([for r in local.reads.worker : endswith(r, "kite-serve-*")]) && length(local.reads.worker) == length(local.reads.app) - 2 && length(aws_iam_role.kite) == 4
    error_message = "the workers have an identity of their own, without the secrets that only serve reads"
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
