data "google_project" "this" {}

resource "random_string" "suffix" { # names of buckets are taken world-wide, those of databases for a week
  length  = 6
  upper   = false
  special = false
}

locals {
  unique      = "${var.name}-${random_string.suffix.result}"
  new_net     = var.network.network == null
  net         = local.new_net ? google_compute_network.kite[0].id : var.network.network
  subnet      = local.new_net ? google_compute_subnetwork.kite[0].id : var.network.subnetwork
  scaled      = var.size != "small"
  connections = { small = 100, medium = 800, large = 2000 }[var.size] # more than Cloud SQL gives by itself; enough for all pods
  own_db      = var.database == null
  own_bus     = var.bus == null && local.scaled
  own_tables  = var.catalog == null && local.scaled
  known       = jsondecode(file("${path.module}/../../chart/files/derived.json")) # what Kite's own code names
  topics      = { for t in local.known.topics : t => lookup(yamldecode(file("${path.module}/../../chart/values.yaml")).bus.topics, t, var.size == "large" ? 48 : 12) }
}

resource "google_project_service" "kite" {
  for_each = toset(concat(
    ["compute", "container", "dns", "secretmanager", "servicenetworking", "sqladmin", "storage", "cloudkms", "iam"],
    local.scaled ? ["managedkafka", "biglake"] : [],
  ))
  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false
}

resource "google_compute_network" "kite" {
  count                   = local.new_net ? 1 : 0
  name                    = var.name
  auto_create_subnetworks = false
  depends_on              = [google_project_service.kite]
}

resource "google_compute_subnetwork" "kite" {
  count                    = local.new_net ? 1 : 0
  name                     = var.name
  region                   = var.region
  network                  = google_compute_network.kite[0].id
  ip_cidr_range            = cidrsubnet(var.network.address_space, 4, 0)
  private_ip_google_access = true
  secondary_ip_range {
    range_name    = var.network.pods_range
    ip_cidr_range = cidrsubnet(var.network.address_space, 2, 1)
  }
  secondary_ip_range {
    range_name    = var.network.services_range
    ip_cidr_range = cidrsubnet(var.network.address_space, 4, 1)
  }
  log_config {
    aggregation_interval = "INTERVAL_10_MIN"
    flow_sampling        = 0.1
    metadata             = "INCLUDE_ALL_METADATA"
  }
}

resource "google_compute_router" "kite" {
  count   = local.new_net ? 1 : 0
  name    = var.name
  region  = var.region
  network = google_compute_network.kite[0].id
}

resource "google_compute_router_nat" "kite" {
  count                              = local.new_net && var.internet ? 1 : 0
  name                               = var.name
  region                             = var.region
  router                             = google_compute_router.kite[0].name
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
}

resource "google_compute_global_address" "services" {
  count         = var.network.private_access ? 0 : 1
  name          = "${var.name}-services"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  address       = cidrhost(cidrsubnet(var.network.address_space, 4, 15), 0)
  prefix_length = tonumber(split("/", cidrsubnet(var.network.address_space, 4, 15))[1])
  network       = local.net
}

resource "google_service_networking_connection" "services" {
  count                   = var.network.private_access ? 0 : 1
  network                 = local.net
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.services[0].name]
  deletion_policy         = "ABANDON" # it cannot be removed while a deleted database still lingers
}

# Google's own services under four private addresses, so that the network policies can name them.
locals {
  google_cidr = "199.36.153.8/30" # private.googleapis.com
}

resource "google_dns_managed_zone" "google" {
  count      = local.new_net ? 1 : 0
  name       = "${var.name}-googleapis"
  dns_name   = "googleapis.com."
  visibility = "private"
  private_visibility_config {
    networks { network_url = local.net }
  }
  depends_on = [google_project_service.kite]
}

resource "google_dns_record_set" "google" {
  for_each     = local.new_net ? { A = ["private.googleapis.com.", [for i in range(4) : cidrhost(local.google_cidr, i)]], CNAME = ["*.googleapis.com.", ["private.googleapis.com."]] } : {}
  managed_zone = google_dns_managed_zone.google[0].name
  name         = each.value[0]
  type         = each.key
  ttl          = 300
  rrdatas      = each.value[1]
}
