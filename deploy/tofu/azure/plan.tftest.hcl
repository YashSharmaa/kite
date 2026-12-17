# Plans and applies against providers that only pretend: no cloud is contacted.
mock_provider "azurerm" {
  mock_resource "azurerm_key_vault_key" {
    defaults = { resource_versionless_id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.KeyVault/vaults/kite/keys/privacy" }
  }
  mock_resource "azurerm_storage_container" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.Storage/storageAccounts/kite/blobServices/default/containers/one" }
  }
  mock_resource "azurerm_role_definition" {
    defaults = { role_definition_resource_id = "/subscriptions/00000000-0000-0000-0000-000000000000/providers/Microsoft.Authorization/roleDefinitions/55555555-5555-5555-5555-555555555555" }
  }
  mock_resource "azurerm_virtual_network" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.Network/virtualNetworks/kite" }
  }
  mock_resource "azurerm_subnet" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.Network/virtualNetworks/kite/subnets/one" }
  }
  mock_resource "azurerm_private_dns_zone" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.Network/privateDnsZones/example.com" }
  }
  mock_resource "azurerm_key_vault" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.KeyVault/vaults/kite" }
  }
  mock_resource "azurerm_log_analytics_workspace" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.OperationalInsights/workspaces/kite" }
  }
  mock_resource "azurerm_container_app_environment" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.App/managedEnvironments/kite" }
  }
  mock_resource "azurerm_eventhub_namespace" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.EventHub/namespaces/kite" }
  }
  mock_resource "azurerm_storage_account" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.Storage/storageAccounts/kite" }
  }
  mock_resource "azurerm_postgresql_flexible_server" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.DBforPostgreSQL/flexibleServers/kite", fqdn = "kite.postgres.database.azure.com" }
  }
  mock_resource "azurerm_user_assigned_identity" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.ManagedIdentity/userAssignedIdentities/kite", client_id = "11111111-1111-1111-1111-111111111111", principal_id = "22222222-2222-2222-2222-222222222222" }
  }
  mock_resource "azurerm_kubernetes_cluster" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/kite/providers/Microsoft.ContainerService/managedClusters/kite", oidc_issuer_url = "https://oidc.example.com/" }
  }
  mock_data "azurerm_client_config" {
    defaults = { tenant_id = "33333333-3333-3333-3333-333333333333", object_id = "44444444-4444-4444-4444-444444444444" }
  }
}
mock_provider "kubernetes" {}
variables {
  privacy_region   = "eu"
  subscription_id  = "00000000-0000-0000-0000-000000000000"
  location         = "westeurope"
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
    condition     = !azurerm_storage_account.kite.shared_access_key_enabled && !azurerm_postgresql_flexible_server.kite[0].public_network_access_enabled
    error_message = "Data is reached over private addresses and without keys."
  }
}

run "containers_before" { # so that the next run knows the settings when it plans
  plan_options { target = [module.kite] }
  variables { platform = "containers" }
}

run "containers" {
  variables { platform = "containers" }
  assert {
    condition     = module.kite.containers.serve.env["KITE__ADAPTERS__STATE"] == "\"postgres\"" && module.kite.containers.database.command[2] == "database"
    error_message = "The container service has to run what the chart says."
  }
}

run "containers_open_to_addresses" {
  variables { platform = "containers" }
  assert {
    condition     = !azurerm_container_app_environment.kite[0].internal_load_balancer_enabled && [for r in azurerm_container_app.kite[0].ingress[0].ip_security_restriction : r.ip_address_range] == ["192.0.2.10/32"]
    error_message = "With addresses in admin_cidrs, these may reach Kite and nobody else."
  }
}

run "containers_closed_before" {
  plan_options { target = [module.kite] }
  variables {
    platform    = "containers"
    admin_cidrs = []
  }
}

run "containers_closed" {
  variables {
    platform    = "containers"
    admin_cidrs = []
  }
  assert {
    condition     = azurerm_container_app_environment.kite[0].internal_load_balancer_enabled
    error_message = "Without addresses, Kite is reached from the network only."
  }
}

run "audit" {
  override_resource { target = module.kite.helm_release.kite }
  assert {
    condition     = !anytrue([for a in azurerm_role_definition.audit.permissions[0].data_actions : strcontains(a, "delete")]) && azurerm_storage_container_immutability_policy.audit.immutability_period_in_days == 365
    error_message = "Kite adds to the audit bucket; nobody changes or deletes there."
  }
}

run "medium" {
  override_resource { target = module.kite.helm_release.kite } # the chart is rendered for real, but installed nowhere
  variables {
    size                = "medium"
    deletion_protection = false
    catalog             = { catalog = "rest", uri = "https://catalog.example.com", warehouse = "kite" }
  }
  assert {
    condition     = !contains(keys(azurerm_role_assignment.worker_secret), "calls") && contains(keys(azurerm_role_assignment.worker_secret), "audit") && length(azurerm_role_assignment.audit) == 2
    error_message = "the workers have an identity of their own, without the secrets that only serve reads"
  }
  assert {
    condition     = contains(keys(azurerm_eventhub.kite), "outside") && azurerm_eventhub.kite["audit"].partition_count == 1 && azurerm_eventhub.kite["signals"].partition_count == 12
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
