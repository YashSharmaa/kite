terraform {
  required_version = ">= 1.11"
  required_providers {
    aws        = { source = "hashicorp/aws", version = "~> 6.75" }
    helm       = { source = "hashicorp/helm", version = "~> 3.3" }
    kubernetes = { source = "hashicorp/kubernetes", version = "~> 3.6" }
    random     = { source = "hashicorp/random", version = "~> 3.9" }
  }
  # State holds no secret, but it names everything: keep it in a bucket of yours.
  # backend "s3" {}
}

provider "aws" {
  region = var.region
  default_tags { tags = merge({ application = var.name }, var.tags) }
}

locals {
  cluster = {
    host = try(aws_eks_cluster.kite[0].endpoint, "https://none.invalid")
    ca   = try(base64decode(aws_eks_cluster.kite[0].certificate_authority[0].data), null)
    exec = { api_version = "client.authentication.k8s.io/v1beta1", command = "aws", args = ["eks", "get-token", "--region", var.region, "--cluster-name", var.name] }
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
    args        = local.cluster.exec.args
  }
}
