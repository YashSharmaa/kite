terraform {
  required_version = ">= 1.11"
  required_providers {
    google     = { source = "hashicorp/google", version = "~> 8.12" }
    helm       = { source = "hashicorp/helm", version = "~> 3.3" }
    kubernetes = { source = "hashicorp/kubernetes", version = "~> 3.6" }
    random     = { source = "hashicorp/random", version = "~> 3.9" }
  }
  # State holds no secret, but it names everything: keep it in a bucket of yours.
  # backend "gcs" {}
}

provider "google" {
  project        = var.project
  region         = var.region
  default_labels = merge({ application = var.name }, var.tags)
}

locals {
  cluster = {
    host = "https://${google_container_cluster.kite.endpoint}"
    ca   = try(base64decode(google_container_cluster.kite.master_auth[0].cluster_ca_certificate), null)
    exec = { api_version = "client.authentication.k8s.io/v1beta1", command = "gke-gcloud-auth-plugin" }
  }
}

provider "helm" {
  kubernetes = {
    host                   = local.cluster.host
    cluster_ca_certificate = local.cluster.ca
    exec                   = local.cluster.exec
  }
}

provider "kubernetes" {
  host                   = local.cluster.host
  cluster_ca_certificate = local.cluster.ca
  exec {
    api_version = local.cluster.exec.api_version
    command     = local.cluster.exec.command
  }
}
