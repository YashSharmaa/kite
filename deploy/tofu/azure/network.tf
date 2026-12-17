data "azurerm_client_config" "me" {}

data "azurerm_resource_group" "given" {
  count = var.resource_group == null ? 0 : 1
  name  = var.resource_group
}

resource "azurerm_resource_group" "kite" {
  count    = var.resource_group == null ? 1 : 0
  name     = "${var.name}-kite"
  location = var.location
  tags     = var.tags
}

resource "random_string" "suffix" { # names of storage and vault are taken world-wide
  length  = 6
  upper   = false
  special = false
}

locals {
  group      = var.resource_group == null ? azurerm_resource_group.kite[0].name : data.azurerm_resource_group.given[0].name
  unique     = "${var.name}${random_string.suffix.result}"
  new_net    = var.network.vnet == null
  vnet       = local.new_net ? azurerm_virtual_network.kite[0].id : var.network.vnet
  nodes      = local.new_net ? azurerm_subnet.nodes[0].id : var.network.nodes_subnet
  endpoints  = local.new_net ? azurerm_subnet.endpoints[0].id : var.network.endpoints_subnet
  kubernetes = var.platform == "kubernetes"
  scaled     = var.size != "small"
  own_db     = var.database == null
  own_bus    = var.bus == null && local.scaled
  files      = !local.kubernetes
  known      = jsondecode(file("${path.module}/../../chart/files/derived.json")) # what Kite's own code names
  topics     = { for t in local.known.topics : t => lookup(yamldecode(file("${path.module}/../../chart/values.yaml")).bus.topics, t, var.size == "large" ? 48 : 12) }
  zones = merge(
    { blob = "privatelink.blob.core.windows.net", vault = "privatelink.vaultcore.azure.net" },
    local.own_db ? { postgres = "privatelink.postgres.database.azure.com" } : {},
    local.own_bus ? { bus = "privatelink.servicebus.windows.net" } : {},
    local.files ? { files = "privatelink.file.core.windows.net" } : {},
  )
  new_zones = var.network.dns_zones == null ? local.zones : {}
  zone_ids  = { for k, name in local.zones : k => var.network.dns_zones == null ? azurerm_private_dns_zone.kite[k].id : var.network.dns_zones[name] }
}

resource "azurerm_virtual_network" "kite" {
  count               = local.new_net ? 1 : 0
  name                = var.name
  location            = var.location
  resource_group_name = local.group
  address_space       = [var.network.address_space]
  tags                = var.tags
}

resource "azurerm_subnet" "nodes" {
  count                = local.new_net ? 1 : 0
  name                 = "nodes"
  resource_group_name  = local.group
  virtual_network_name = azurerm_virtual_network.kite[0].name
  address_prefixes     = [cidrsubnet(var.network.address_space, 4, 0)]
  dynamic "delegation" {
    for_each = local.kubernetes ? [] : [1]
    content {
      name = "container-apps"
      service_delegation { name = "Microsoft.App/environments" }
    }
  }
}

resource "azurerm_subnet" "endpoints" {
  count                = local.new_net ? 1 : 0
  name                 = "endpoints"
  resource_group_name  = local.group
  virtual_network_name = azurerm_virtual_network.kite[0].name
  address_prefixes     = [cidrsubnet(var.network.address_space, 8, 16)]
}

data "azurerm_subnet" "endpoints" {
  count                = local.new_net ? 0 : 1
  name                 = split("/", var.network.endpoints_subnet)[10]
  virtual_network_name = split("/", var.network.endpoints_subnet)[8]
  resource_group_name  = split("/", var.network.endpoints_subnet)[4]
}

locals {
  endpoint_cidrs = local.new_net ? azurerm_subnet.endpoints[0].address_prefixes : data.azurerm_subnet.endpoints[0].address_prefixes
}

resource "azurerm_private_dns_zone" "kite" {
  for_each            = local.new_zones
  name                = each.value
  resource_group_name = local.group
  tags                = var.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "kite" {
  for_each            = local.new_zones
  name                = "${var.name}-${each.key}"
  private_dns_zone_id = azurerm_private_dns_zone.kite[each.key].id
  virtual_network_id  = local.vnet
}

locals {
  private = merge(
    { blob = { id = azurerm_storage_account.kite.id, part = "blob", zone = "blob" } },
    { backup = { id = azurerm_storage_account.backup.id, part = "blob", zone = "blob" } },
    { audit = { id = azurerm_storage_account.audit.id, part = "blob", zone = "blob" } },
    { vault = { id = azurerm_key_vault.kite.id, part = "vault", zone = "vault" } },
    local.own_db ? { postgres = { id = azurerm_postgresql_flexible_server.kite[0].id, part = "postgresqlServer", zone = "postgres" } } : {},
    local.own_bus ? { bus = { id = azurerm_eventhub_namespace.kite[0].id, part = "namespace", zone = "bus" } } : {},
    local.files ? { files = { id = azurerm_storage_account.files[0].id, part = "file", zone = "files" } } : {},
  )
}

resource "azurerm_private_endpoint" "kite" {
  for_each            = local.private
  name                = "${var.name}-${each.key}"
  location            = var.location
  resource_group_name = local.group
  subnet_id           = local.endpoints
  tags                = var.tags
  private_service_connection {
    name                           = each.key
    private_connection_resource_id = each.value.id
    subresource_names              = [each.value.part]
    is_manual_connection           = false
  }
  private_dns_zone_group {
    name                 = "default"
    private_dns_zone_ids = [local.zone_ids[each.value.zone]]
  }
}
