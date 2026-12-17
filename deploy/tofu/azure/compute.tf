resource "azurerm_log_analytics_workspace" "kite" {
  name                = var.name
  location            = var.location
  resource_group_name = local.group
  sku                 = "PerGB2018"
  retention_in_days   = 90
  tags                = var.tags
}

resource "azurerm_user_assigned_identity" "cluster" {
  count               = local.kubernetes ? 1 : 0
  name                = "${var.name}-cluster"
  location            = var.location
  resource_group_name = local.group
  tags                = var.tags
}

resource "azurerm_role_assignment" "cluster_network" {
  for_each             = local.kubernetes ? { nodes = local.nodes, endpoints = local.endpoints } : {}
  scope                = each.value
  role_definition_name = "Network Contributor"
  principal_id         = azurerm_user_assigned_identity.cluster[0].principal_id
}

resource "azurerm_kubernetes_cluster" "kite" {
  count                             = local.kubernetes ? 1 : 0
  name                              = var.name
  location                          = var.location
  resource_group_name               = local.group
  dns_prefix                        = var.name
  sku_tier                          = local.scaled ? "Standard" : "Free"
  automatic_upgrade_channel         = "stable"
  node_os_upgrade_channel           = "NodeImage"
  oidc_issuer_enabled               = true
  workload_identity_enabled         = true
  local_account_disabled            = true
  azure_policy_enabled              = true
  private_cluster_enabled           = length(var.admin_cidrs) == 0
  role_based_access_control_enabled = true
  tags                              = var.tags
  default_node_pool {
    name                        = "kite"
    vm_size                     = { small = "Standard_D4ds_v5", medium = "Standard_D8ds_v5", large = "Standard_E16ds_v5" }[var.size] # two pods of large fit on one
    vnet_subnet_id              = local.nodes
    auto_scaling_enabled        = true
    min_count                   = local.scaled ? 3 : 1
    max_count                   = { small = 3, medium = 12, large = 34 }[var.size]
    zones                       = ["1", "2", "3"]
    host_encryption_enabled     = false # needs a feature of the subscription; switch it on where it is registered
    temporary_name_for_rotation = "rotate"
    upgrade_settings { max_surge = "33%" }
  }
  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.cluster[0].id]
  }
  azure_active_directory_role_based_access_control {
    azure_rbac_enabled     = true
    admin_group_object_ids = var.admin_groups
    tenant_id              = data.azurerm_client_config.me.tenant_id
  }
  dynamic "api_server_access_profile" {
    for_each = length(var.admin_cidrs) == 0 ? [] : [1]
    content { authorized_ip_ranges = var.admin_cidrs }
  }
  network_profile {
    network_plugin      = "azure"
    network_plugin_mode = "overlay"
    network_data_plane  = "cilium"
    network_policy      = "cilium"
  }
  node_provisioning_profile { mode = "Manual" }
  oms_agent {
    log_analytics_workspace_id      = azurerm_log_analytics_workspace.kite.id
    msi_auth_for_monitoring_enabled = true
  }
  lifecycle { ignore_changes = [default_node_pool[0].node_count, kubernetes_version] }
  depends_on = [azurerm_role_assignment.cluster_network]
}

resource "azurerm_role_assignment" "me_cluster" {
  count                = local.kubernetes ? 1 : 0
  scope                = azurerm_kubernetes_cluster.kite[0].id
  role_definition_name = "Azure Kubernetes Service RBAC Cluster Admin"
  principal_id         = data.azurerm_client_config.me.object_id
}

resource "azurerm_role_assignment" "pull" {
  count                = var.registry_id == null ? 0 : 1
  scope                = var.registry_id
  role_definition_name = "AcrPull"
  principal_id         = local.kubernetes ? azurerm_kubernetes_cluster.kite[0].kubelet_identity[0].object_id : local.app.principal_id
}

resource "azurerm_federated_identity_credential" "kite" {
  for_each                  = local.kubernetes ? merge({ app = "kite", owner = "kite-prepare", backup = "kite-backup" }, local.scaled ? { worker = "kite-worker" } : {}) : {}
  name                      = each.key
  user_assigned_identity_id = azurerm_user_assigned_identity.kite[each.key].id
  issuer                    = azurerm_kubernetes_cluster.kite[0].oidc_issuer_url
  subject                   = "system:serviceaccount:kite:${each.value}"
  audience                  = ["api://AzureADTokenExchange"]
}

locals {
  vault  = "azure-kv://${azurerm_key_vault.kite.name}"
  master = [for k in var.privacy_keys : "azure-key://${azurerm_key_vault.kite.name}/${azurerm_key_vault_key.privacy[k].name}"]
  database = jsondecode(local.own_db ? jsonencode({
    hosts          = ["${azurerm_postgresql_flexible_server.kite[0].fqdn}:5432"]
    name           = "kite", user = local.app.name, workerUser = local.scaled ? local.worker.name : "", auth = "azure"
    owner          = { user = local.owner.name, auth = "azure" }
    maxConnections = { small = 414, medium = 1703, large = 4985 }[var.size] # of the server's size, less what Azure keeps
  }) : jsonencode({ for k, v in var.database : k => v if k != "cidrs" }))
  bus = jsondecode(local.own_bus ? jsonencode({
    kind   = "kafka", servers = "${azurerm_eventhub_namespace.kite[0].name}.servicebus.windows.net:9093"
    auth   = "azure", protocol = "SASL_SSL"
    create = false # event hubs are created here; an upgrade looks whether all are there
  }) : var.bus == null ? jsonencode({ kind = "local" }) : jsonencode({ for k, v in var.bus : k => v if k != "cidrs" }))
  private_cidrs = [for c in local.endpoint_cidrs : { ipBlock = { cidr = c } }]

  values = {
    url        = var.url
    image      = { for k, v in var.image : k => v if v != null }
    tenant     = var.tenant
    telemetry  = var.telemetry == "none" ? { exporter = "none", endpoint = "" } : { exporter = "otlp", endpoint = var.telemetry }
    repository = merge({ signers = [for s in var.signers : { for k, v in s : k => v if v != false }] }, { for k, v in { remote = var.repository.remote, username = var.repository.username, token = "${local.vault}/repository" } : k => v })
    signIn     = var.sign_in
    privacy    = { region = var.privacy_region }
    audit      = { store = "azure", url = "az://${azurerm_storage_account.audit.name}/audit" }
    keys       = { audit = "${local.vault}/audit", privacy = local.master[0], privacyEarlier = slice(local.master, 1, length(local.master)), sources = ["${local.vault}/sources"], calls = ["${local.vault}/calls"], identity = "${local.vault}/identity", approvals = ["${local.vault}/approvals"], links = "${local.vault}/links" }
    database   = local.database
    objects    = { store = "azure", url = "az://${azurerm_storage_account.kite.name}/data" }
    bus        = local.bus
    tables     = jsondecode(var.catalog == null ? jsonencode({ catalog = "sqlite" }) : jsonencode(var.catalog))
    backup     = { enabled = true, store = "azure", url = "az://${azurerm_storage_account.backup.name}/backup", user = local.backup.name }
    sources    = var.sources
    podLabels  = { "azure.workload.identity/use" = "true" }
    serviceAccount = {
      annotations       = { "azure.workload.identity/client-id" = local.app.client_id }
      workerAnnotations = local.scaled ? { "azure.workload.identity/client-id" = local.worker.client_id } : {}
      ownerAnnotations  = { "azure.workload.identity/client-id" = local.owner.client_id }
      backupAnnotations = { "azure.workload.identity/client-id" = local.backup.client_id }
    }
    network = {
      policies       = local.kubernetes
      trustedProxies = local.kubernetes ? [] : ["100.100.0.0/16"] # where Container Apps keeps its own proxies
      egress = merge(
        { objects = { to = local.private_cidrs }, audit-store = { to = local.private_cidrs }, vault = { to = local.private_cidrs } },
        { database = { to = local.own_db ? local.private_cidrs : [for c in var.database.cidrs : { ipBlock = { cidr = c } }] } },
        local.own_bus ? { bus = { to = local.private_cidrs } } : {},
      )
    }
  }
}

module "kite" {
  source       = "../common"
  platform     = var.platform
  size         = var.size
  name         = "kite"
  namespace    = "kite"
  values       = local.values
  extra_values = var.values
  depends_on = [
    azurerm_private_endpoint.kite, azurerm_private_dns_zone_virtual_network_link.kite, azurerm_role_assignment.kite,
    azurerm_role_assignment.audit, azurerm_role_assignment.worker_secret, azurerm_role_assignment.privacy, azurerm_storage_container_immutability_policy.audit,
    azurerm_role_assignment.me_cluster, azurerm_role_assignment.pull, azurerm_federated_identity_credential.kite,
    azurerm_key_vault_secret.key, azurerm_storage_container.kite, azurerm_eventhub.kite,
    azurerm_postgresql_flexible_server_database.kite,
    azurerm_postgresql_flexible_server_active_directory_administrator.owner,
  ]
}

# The small way without Kubernetes: one copy in Container Apps, on the same network, data and identities.
resource "azurerm_container_app_environment" "kite" {
  count                    = local.kubernetes ? 0 : 1
  name                     = var.name
  location                 = var.location
  resource_group_name      = local.group
  infrastructure_subnet_id = local.nodes
  # without addresses in admin_cidrs it is reached from the network only
  internal_load_balancer_enabled = length(var.admin_cidrs) == 0
  logs_destination               = "log-analytics"
  log_analytics_workspace_id     = azurerm_log_analytics_workspace.kite.id
  tags                           = var.tags
  workload_profile {
    name                  = "Consumption"
    workload_profile_type = "Consumption"
  }
}

resource "azurerm_container_app_environment_storage" "kite" {
  count                        = local.kubernetes ? 0 : 1
  name                         = "data"
  container_app_environment_id = azurerm_container_app_environment.kite[0].id
  nfs_server_url               = "${azurerm_storage_account.files[0].name}.file.core.windows.net"
  share_name                   = "/${azurerm_storage_account.files[0].name}/${azurerm_storage_share.files[0].name}"
  access_mode                  = "ReadWrite"
}

locals {
  containers = local.kubernetes ? {} : module.kite.containers
  # Kite signs in as `app`; the container that changes the tables says that it is `owner`.
  client = { database = local.owner.client_id, agree = local.app.client_id, policy = local.app.client_id, check = local.app.client_id, serve = local.app.client_id, backup = local.backup.client_id, watch = local.backup.client_id, status = local.backup.client_id }
}

resource "azurerm_container_app" "kite" {
  count                        = local.kubernetes ? 0 : 1
  name                         = var.name
  container_app_environment_id = azurerm_container_app_environment.kite[0].id
  resource_group_name          = local.group
  revision_mode                = "Single"
  workload_profile_name        = "Consumption"
  tags                         = var.tags
  identity {
    type         = "UserAssigned"
    identity_ids = [local.app.id, local.owner.id, local.backup.id]
  }
  dynamic "registry" {
    for_each = var.registry_id == null ? [] : [1]
    content {
      server   = split("/", var.image.registry)[0]
      identity = local.app.id
    }
  }
  ingress {
    external_enabled = true
    target_port      = 8080
    transport        = "http"
    dynamic "ip_security_restriction" {
      for_each = var.admin_cidrs
      content {
        name             = "people-${ip_security_restriction.key}"
        action           = "Allow" # and nobody else
        ip_address_range = ip_security_restriction.value
      }
    }
    traffic_weight {
      latest_revision = true
      percentage      = 100
    }
  }
  template {
    min_replicas                     = 1
    max_replicas                     = 1
    termination_grace_period_seconds = 60
    volume {
      name         = "data"
      storage_name = azurerm_container_app_environment_storage.kite[0].name
      storage_type = "NfsAzureFile"
    }
    volume {
      name         = "tmp"
      storage_type = "EmptyDir"
    }
    dynamic "init_container" {
      for_each = { for k in ["database", "agree", "policy", "check"] : k => local.containers[k] if contains(keys(local.containers), k) }
      content {
        name    = init_container.key
        image   = init_container.value.image
        command = init_container.value.command
        args    = init_container.value.args
        cpu     = 0.5
        memory  = "1Gi"
        dynamic "env" {
          for_each = merge(init_container.value.env, { AZURE_CLIENT_ID = local.client[init_container.key] })
          content {
            name  = env.key
            value = env.value
          }
        }
        volume_mounts {
          name = "data"
          path = "/var/lib/kite"
        }
        volume_mounts {
          name = "tmp"
          path = "/tmp"
        }
      }
    }
    dynamic "container" {
      for_each = { for k in ["backup", "watch"] : k => local.containers[k] if contains(keys(local.containers), k) }
      content {
        name    = container.key
        image   = container.value.image
        command = container.value.command
        args    = container.value.args
        cpu     = 0.25
        memory  = "0.5Gi"
        dynamic "env" {
          for_each = merge(container.value.env, { AZURE_CLIENT_ID = local.client[container.key] })
          content {
            name  = env.key
            value = env.value
          }
        }
        volume_mounts {
          name = "data"
          path = "/var/lib/kite"
        }
        volume_mounts {
          name = "tmp"
          path = "/tmp"
        }
      }
    }
    container {
      name   = "kite"
      image  = local.containers["serve"].image
      args   = local.containers["serve"].args
      cpu    = 2
      memory = "4Gi"
      dynamic "env" {
        for_each = merge(local.containers["serve"].env, { AZURE_CLIENT_ID = local.client["serve"], KITE__DUCKDB__MEMORY_LIMIT = "1GB", KITE__DUCKDB__PATH = "/tmp/duckdb" })
        content {
          name  = env.key
          value = env.value
        }
      }
      volume_mounts {
        name = "data"
        path = "/var/lib/kite"
      }
      volume_mounts {
        name = "tmp"
        path = "/tmp"
      }
      startup_probe {
        transport               = "HTTP"
        port                    = 8080
        path                    = "/healthz"
        interval_seconds        = 5
        failure_count_threshold = 30
      }
      liveness_probe {
        transport        = "HTTP"
        port             = 8080
        path             = "/healthz"
        interval_seconds = 20
        timeout          = 10
      }
      readiness_probe {
        transport        = "HTTP"
        port             = 8080
        path             = "/readyz"
        interval_seconds = 5
      }
    }
  }
}

resource "azurerm_container_app_job" "backup_status" { # fails, and raises an alert, when the last copy is too old
  count                        = local.kubernetes ? 0 : 1
  name                         = "${var.name}-backup-status"
  location                     = var.location
  container_app_environment_id = azurerm_container_app_environment.kite[0].id
  resource_group_name          = local.group
  workload_profile_name        = "Consumption"
  replica_timeout_in_seconds   = 600
  replica_retry_limit          = 0
  tags                         = var.tags
  schedule_trigger_config { cron_expression = "*/15 * * * *" }
  identity {
    type         = "UserAssigned"
    identity_ids = [local.app.id, local.backup.id]
  }
  dynamic "registry" {
    for_each = var.registry_id == null ? [] : [1]
    content {
      server   = split("/", var.image.registry)[0]
      identity = local.app.id
    }
  }
  template {
    container {
      name    = "status"
      image   = local.containers["status"].image
      command = local.containers["status"].command
      args    = local.containers["status"].args
      cpu     = 0.25
      memory  = "0.5Gi"
      dynamic "env" {
        for_each = merge(local.containers["status"].env, { AZURE_CLIENT_ID = local.client["status"] })
        content {
          name  = env.key
          value = env.value
        }
      }
    }
  }
}

resource "azurerm_management_lock" "data" {
  for_each   = var.deletion_protection ? merge({ objects = azurerm_storage_account.kite.id, backup = azurerm_storage_account.backup.id }, local.own_db ? { database = azurerm_postgresql_flexible_server.kite[0].id } : {}) : {}
  name       = "keep-${each.key}"
  scope      = each.value
  lock_level = "CanNotDelete"
  notes      = "Set deletion_protection to false to destroy"
}

output "address" {
  description = "What the name in `url` has to point to: an ingress of yours in front of the service kite/kite, or the address of the container app"
  value       = local.kubernetes ? "service kite/kite in ${azurerm_kubernetes_cluster.kite[0].name}" : one(azurerm_container_app.kite[*].ingress[0].fqdn)
}
output "kubeconfig" {
  value = local.kubernetes ? "az aks get-credentials --resource-group ${local.group} --name ${azurerm_kubernetes_cluster.kite[0].name} && kubelogin convert-kubeconfig -l azurecli" : null
}
output "vault" { value = azurerm_key_vault.kite.name }
