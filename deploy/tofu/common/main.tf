# What the three clouds have in common: the values of the chart that follow from what was created, the chart itself in
# Kubernetes, and its settings as plain variables for a container service, rendered from the same chart.
terraform {
  required_version = ">= 1.11"
  required_providers {
    helm = { source = "hashicorp/helm", version = "~> 3.3" }
  }
}

variable "platform" { type = string }
variable "size" { type = string }
variable "namespace" { type = string }
variable "name" { type = string }
variable "values" { type = any }                # what the module created
variable "extra_values" { type = list(string) } # of the customer, taking precedence

locals {
  chart = "${path.module}/../../chart"
  files = [file("${local.chart}/values-${var.size}.yaml"), yamlencode(var.values)]
}

resource "helm_release" "kite" {
  count            = var.platform == "kubernetes" ? 1 : 0
  name             = var.name
  namespace        = var.namespace
  create_namespace = true
  chart            = local.chart
  values           = concat(local.files, var.extra_values)
  atomic           = true
  timeout          = 4200 # as operate.py: longer than a change of the tables may take
  max_history      = 10
}

# Rendered for Kubernetes as well, so that values the chart refuses fail before anything is installed.
data "helm_template" "kite" {
  name         = var.name
  namespace    = var.namespace
  chart        = local.chart
  kube_version = "1.34.0"
  values = concat(
    local.files, var.platform == "containers" ? [yamlencode({ mode = "single", network = { strict = false } })] : [], var.extra_values
  )
}

locals {
  documents = [for text in split("\n---", data.helm_template.kite.manifest) : try(yamldecode(text), null)]
  works     = [for d in local.documents : d if try(contains(["Deployment", "Job", "CronJob"], d.kind), false)]
  pods      = { for d in local.works : d.kind => try(d.spec.jobTemplate.spec.template.spec, d.spec.template.spec)... }
  all = concat(
    [for c in try(local.pods["Deployment"][0].containers, []) : merge(c, { name = c.name == "kite" ? "serve" : c.name })],
    [for c in try(local.pods["Deployment"][0].initContainers, []) : c],
    [for c in try(local.pods["CronJob"][0].containers, []) : c],
    [for c in flatten([for job in try(local.pods["Job"], []) : [for kind in ["containers", "initContainers"] : try(job[kind], [])]]) : c if contains(["database", "topics", "check"], c.name)],
  )
}

output "kinds" {
  description = "How many of each kind the chart installs"
  value       = { for k in distinct([for d in local.documents : d.kind if try(d.kind, null) != null]) : k => length([for d in local.documents : d if try(d.kind, null) == k]) }
}

output "containers" {
  description = "Image, command, arguments and environment of each container, for a service that is not Kubernetes"
  value = { for c in local.all : c.name => {
    image   = c.image
    command = try(c.command, [])
    args    = try(c.args, [])
    env     = { for e in try(c.env, []) : e.name => e.value if can(e.value) }
  } if var.platform == "containers" }
}
