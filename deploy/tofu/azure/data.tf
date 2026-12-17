# One identity for each: what people reach, the workers, the job that changes the tables, and the copy for backups. None
# has a password. The workers read every key but "calls", which only serve needs.
resource "azurerm_user_assigned_identity" "kite" {
  for_each            = toset(concat(["app", "owner", "backup"], local.scaled ? ["worker"] : []))
  name                = "${var.name}-${each.key}"
  location            = var.location
  resource_group_name = local.group
  tags                = var.tags
}

locals {
  kites  = local.scaled ? ["app", "worker"] : ["app"]
  worker = local.scaled ? azurerm_user_assigned_identity.kite["worker"] : null
  app    = azurerm_user_assigned_identity.kite["app"]
  owner  = azurerm_user_assigned_identity.kite["owner"]
  backup = azurerm_user_assigned_identity.kite["backup"]
}

resource "azurerm_storage_account" "kite" {
  name                              = local.unique
  location                          = var.location
  resource_group_name               = local.group
  account_tier                      = "Standard"
  account_replication_type          = "ZRS"
  shared_access_key_enabled         = false
  public_network_access             = "Disabled"
  allow_nested_items_to_be_public   = false
  min_tls_version                   = "TLS1_2"
  infrastructure_encryption_enabled = true
  tags                              = var.tags
  network_rules {
    default_action = "Deny"
    bypass         = ["AzureServices"]
  }
  blob_properties {
    versioning_enabled = true
    delete_retention_policy { days = 14 }
    container_delete_retention_policy { days = 14 }
  }
}

# What was deleted or written over goes as well: 14 days as an old version, then 14 as a deleted one.
resource "azurerm_storage_management_policy" "kite" {
  storage_account_id = azurerm_storage_account.kite.id
  rule {
    name    = "old-versions"
    enabled = true
    filters { blob_types = ["blockBlob"] }
    actions {
      version { delete_after_days_since_creation = 14 }
    }
  }
}

resource "azurerm_storage_account" "backup" {
  name                              = "${local.unique}b"
  location                          = var.location
  resource_group_name               = local.group
  account_tier                      = "Standard"
  account_replication_type          = var.second_region_copies ? "GZRS" : "ZRS"
  access_tier                       = "Cool"
  shared_access_key_enabled         = false
  public_network_access             = "Disabled"
  allow_nested_items_to_be_public   = false
  min_tls_version                   = "TLS1_2"
  infrastructure_encryption_enabled = true
  tags                              = var.tags
  network_rules {
    default_action = "Deny"
    bypass         = ["AzureServices"]
  }
  blob_properties {
    delete_retention_policy { days = 30 }
    container_delete_retention_policy { days = 30 }
  }
}

# Checkpoints of the audit log, where Kite may add and read but nobody may change or delete.
resource "azurerm_storage_account" "audit" {
  name                              = "${local.unique}a"
  location                          = var.location
  resource_group_name               = local.group
  account_tier                      = "Standard"
  account_replication_type          = var.second_region_copies ? "GZRS" : "ZRS"
  shared_access_key_enabled         = false
  public_network_access             = "Disabled"
  allow_nested_items_to_be_public   = false
  min_tls_version                   = "TLS1_2"
  infrastructure_encryption_enabled = true
  tags                              = var.tags
  network_rules {
    default_action = "Deny"
    bypass         = ["AzureServices"]
  }
}

resource "azurerm_storage_container" "audit" {
  name               = "audit"
  storage_account_id = azurerm_storage_account.audit.id
}

resource "azurerm_storage_container_immutability_policy" "audit" {
  storage_container_resource_manager_id = azurerm_storage_container.audit.id
  immutability_period_in_days           = var.audit.days
  locked                                = var.audit.locked
}

resource "azurerm_role_definition" "audit" { # no built-in role writes without deleting
  name        = "${local.unique} audit"
  scope       = azurerm_storage_account.audit.id
  description = "Adds and reads checkpoints of Kite's audit log"
  permissions {
    actions = ["Microsoft.Storage/storageAccounts/blobServices/containers/read"]
    data_actions = [
      "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read",
      "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/write",
      "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/add/action",
    ]
  }
}

resource "azurerm_role_assignment" "audit" {
  for_each           = toset(local.kites)
  scope              = azurerm_storage_account.audit.id
  role_definition_id = azurerm_role_definition.audit.role_definition_resource_id
  principal_id       = azurerm_user_assigned_identity.kite[each.key].principal_id
}

resource "azurerm_storage_container" "kite" {
  for_each           = { data = azurerm_storage_account.kite.id, backup = azurerm_storage_account.backup.id }
  name               = each.key
  storage_account_id = each.value
}

# The Git repository of ontology and policies, for more than one node or for Container Apps. NFS knows neither keys nor
# HTTPS, so the share is reached over the private endpoint only.
#trivy:ignore:AZU-0008
#trivy:ignore:AZU-0059
resource "azurerm_storage_account" "files" {
  count                             = local.files ? 1 : 0
  name                              = "${local.unique}f"
  location                          = var.location
  resource_group_name               = local.group
  account_kind                      = "FileStorage"
  account_tier                      = "Premium"
  account_replication_type          = "ZRS"
  https_traffic_only_enabled        = false
  shared_access_key_enabled         = false
  public_network_access             = "Disabled"
  allow_nested_items_to_be_public   = false
  min_tls_version                   = "TLS1_2"
  infrastructure_encryption_enabled = true
  tags                              = var.tags
  network_rules {
    default_action = "Deny"
    bypass         = ["AzureServices"]
  }
}

resource "azurerm_storage_share" "files" {
  count              = local.files ? 1 : 0
  name               = "kite"
  storage_account_id = azurerm_storage_account.files[0].id
  enabled_protocol   = "NFS"
  quota              = 100
}

resource "azurerm_postgresql_flexible_server" "kite" {
  count                         = local.own_db ? 1 : 0
  name                          = local.unique
  location                      = var.location
  resource_group_name           = local.group
  version                       = "17"
  sku_name                      = { small = "B_Standard_B2s", medium = "GP_Standard_D4ds_v5", large = "GP_Standard_D16ds_v5" }[var.size]
  storage_mb                    = { small = 65536, medium = 262144, large = 1048576 }[var.size]
  auto_grow_enabled             = true
  backup_retention_days         = 14
  geo_redundant_backup_enabled  = var.second_region_copies
  public_network_access_enabled = false
  tags                          = var.tags
  authentication {
    active_directory_auth_enabled = true
    password_auth_enabled         = false
    tenant_id                     = data.azurerm_client_config.me.tenant_id
  }
  dynamic "high_availability" {
    for_each = local.scaled ? [1] : []
    content { mode = "ZoneRedundant" }
  }
  lifecycle { ignore_changes = [zone, high_availability[0].standby_availability_zone, storage_mb] }
}

resource "azurerm_postgresql_flexible_server_configuration" "kite" {
  for_each  = local.own_db ? { log_connections = "on", log_disconnections = "on", log_checkpoints = "on", "connection_throttle.enable" = "on" } : {}
  name      = each.key
  value     = each.value
  server_id = azurerm_postgresql_flexible_server.kite[0].id
}

resource "azurerm_monitor_diagnostic_setting" "kite" {
  for_each                   = merge(local.own_db ? { database = azurerm_postgresql_flexible_server.kite[0].id } : {}, { vault = azurerm_key_vault.kite.id })
  name                       = "kite"
  target_resource_id         = each.value
  log_analytics_workspace_id = azurerm_log_analytics_workspace.kite.id
  enabled_log { category_group = "audit" }
}

resource "azurerm_postgresql_flexible_server_database" "kite" {
  count     = local.own_db ? 1 : 0
  name      = "kite"
  server_id = azurerm_postgresql_flexible_server.kite[0].id
}

resource "azurerm_postgresql_flexible_server_active_directory_administrator" "owner" {
  count               = local.own_db ? 1 : 0
  server_name         = azurerm_postgresql_flexible_server.kite[0].name
  resource_group_name = local.group
  tenant_id           = data.azurerm_client_config.me.tenant_id
  object_id           = local.owner.principal_id
  principal_name      = local.owner.name
  principal_type      = "ServicePrincipal"
}

resource "azurerm_eventhub_namespace" "kite" {
  count                         = local.own_bus ? 1 : 0
  name                          = local.unique
  location                      = var.location
  resource_group_name           = local.group
  sku                           = "Premium"
  capacity                      = var.size == "large" ? 4 : 1
  local_authentication_enabled  = false
  public_network_access_enabled = false
  minimum_tls_version           = "1.2"
  tags                          = var.tags
}

resource "azurerm_eventhub" "kite" {
  for_each        = local.own_bus ? local.topics : {}
  name            = each.key
  namespace_id    = azurerm_eventhub_namespace.kite[0].id
  partition_count = each.value
  retention_description {
    cleanup_policy          = "Delete"
    retention_time_in_hours = 24 * var.bus_keep_days
  }
}

resource "azurerm_key_vault" "kite" {
  name                          = local.unique
  location                      = var.location
  resource_group_name           = local.group
  tenant_id                     = data.azurerm_client_config.me.tenant_id
  sku_name                      = "standard"
  rbac_authorization_enabled    = true
  purge_protection_enabled      = true
  soft_delete_retention_days    = 30
  public_network_access_enabled = length(var.admin_cidrs) > 0
  tags                          = var.tags
  network_acls {
    bypass         = "AzureServices"
    default_action = "Deny"
    ip_rules       = var.admin_cidrs
  }
}

locals {
  grants = merge(
    {
      app_objects    = [azurerm_storage_account.kite.id, "Storage Blob Data Contributor", local.app.principal_id]
      app_vault      = [azurerm_key_vault.kite.id, "Key Vault Secrets User", local.app.principal_id]
      owner_vault    = [azurerm_key_vault.kite.id, "Key Vault Secrets User", local.owner.principal_id]
      backup_reads   = [azurerm_storage_account.kite.id, "Storage Blob Data Contributor", local.backup.principal_id] # it also writes a clock
      backup_writes  = [azurerm_storage_account.backup.id, "Storage Blob Data Contributor", local.backup.principal_id]
      owner_restores = [azurerm_storage_account.kite.id, "Storage Blob Data Contributor", local.owner.principal_id]
      owner_reads    = [azurerm_storage_account.backup.id, "Storage Blob Data Reader", local.owner.principal_id]
      me_vault       = [azurerm_key_vault.kite.id, "Key Vault Secrets Officer", data.azurerm_client_config.me.object_id]
      me_keys        = [azurerm_key_vault.kite.id, "Key Vault Crypto Officer", data.azurerm_client_config.me.object_id]
      me_containers  = [azurerm_storage_account.kite.id, "Storage Blob Data Contributor", data.azurerm_client_config.me.object_id]
    },
    local.own_bus ? { backup_bus = [azurerm_eventhub_namespace.kite[0].id, "Azure Event Hubs Data Sender", local.backup.principal_id], app_bus = [azurerm_eventhub_namespace.kite[0].id, "Azure Event Hubs Data Owner", local.app.principal_id] } : {},
    local.scaled ? { worker_objects = [azurerm_storage_account.kite.id, "Storage Blob Data Contributor", local.worker.principal_id] } : {},
    local.scaled && local.own_bus ? { worker_bus = [azurerm_eventhub_namespace.kite[0].id, "Azure Event Hubs Data Owner", local.worker.principal_id] } : {},
  )
}

resource "azurerm_role_assignment" "kite" {
  for_each             = local.grants
  scope                = each.value[0]
  role_definition_name = each.value[1]
  principal_id         = each.value[2]
}

# The keys are made here and written to the vault; the state never sees them. They are never made again.
ephemeral "random_bytes" "key" {
  for_each = toset(["audit", "sources", "calls", "identity", "approvals", "links"])
  length   = 32
}

resource "azurerm_key_vault_secret" "key" {
  for_each         = toset(["audit", "sources", "calls", "identity", "approvals", "links", "repository"])
  name             = each.key
  key_vault_id     = azurerm_key_vault.kite.id
  content_type     = "32 random bytes in base64"
  value_wo         = each.key == "repository" ? var.repository_token : ephemeral.random_bytes.key[each.key].base64
  value_wo_version = 1
  depends_on       = [azurerm_role_assignment.kite]
}

# A vault gives rights to one secret or to all, never to a pattern of names.
resource "azurerm_role_assignment" "worker_secret" {
  for_each             = local.scaled ? toset(concat([for k in keys(azurerm_key_vault_secret.key) : k if k != "calls"], var.source_secrets)) : []
  scope                = "${azurerm_key_vault.kite.id}/secrets/${each.key}"
  role_definition_name = "Key Vault Secrets User"
  principal_id         = local.worker.principal_id
  depends_on           = [azurerm_key_vault_secret.key]
}

# The master key of people's records never leaves the vault, and may do nothing but wrap and unwrap other keys.
resource "azurerm_key_vault_key" "privacy" {
  for_each     = toset(var.privacy_keys)
  name         = "privacy-${each.key}"
  key_vault_id = azurerm_key_vault.kite.id
  key_type     = "RSA"
  key_size     = 3072
  key_opts     = ["wrapKey", "unwrapKey"]
  depends_on   = [azurerm_role_assignment.kite]
}

resource "azurerm_role_assignment" "privacy" { # this role reads the public part, wraps and unwraps
  for_each             = { for pair in setproduct(var.privacy_keys, concat(local.kites, ["owner"])) : join("-", pair) => pair }
  scope                = azurerm_key_vault_key.privacy[each.value[0]].resource_versionless_id
  role_definition_name = "Key Vault Crypto Service Encryption User"
  principal_id         = azurerm_user_assigned_identity.kite[each.value[1]].principal_id
}
