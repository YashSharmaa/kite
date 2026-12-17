variable "subscription_id" { type = string }
variable "location" { type = string }
variable "name" {
  type        = string
  default     = "kite"
  description = "Start of the name of everything that is created: 3 to 12 lower-case letters and digits"
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{2,11}$", var.name))
    error_message = "Use 3 to 12 lower-case letters and digits, starting with a letter."
  }
}
variable "resource_group" {
  type        = string
  default     = null
  description = "An existing resource group; a new one otherwise"
}
variable "tags" {
  type    = map(string)
  default = {}
}

variable "platform" {
  type        = string
  default     = "kubernetes"
  description = "kubernetes (AKS), or containers (Container Apps, one copy) for small installations"
  validation {
    condition     = contains(["kubernetes", "containers"], var.platform)
    error_message = "Use kubernetes or containers."
  }
}
variable "size" {
  type    = string
  default = "small"
  validation {
    condition     = contains(["small", "medium", "large"], var.size)
    error_message = "Use small, medium or large."
  }
}

variable "url" {
  type        = string
  description = "Where people will reach Kite, such as https://kite.example.com"
}
variable "tenant" {
  type        = string
  description = "Whom background work serves: what your sign-in puts into sign_in.tenantClaim; with Entra the id of your directory"
  validation {
    condition     = length(var.tenant) > 0
    error_message = "With another value than the sign-in gives, people sign in and never see a signal."
  }
}

variable "sign_in" {
  type = object({
    issuer         = string
    audience       = string
    jwksUrl        = string
    tenantClaim    = optional(string, "tid")
    rolesClaim     = optional(string, "roles")
    scopesClaim    = optional(string, "scp")
    requiredScopes = optional(list(string), [])
  })
}
variable "image" {
  type        = object({ registry = string, tag = optional(string, ""), digest = optional(string, "") })
  description = "Your registry that holds the image kite. AKS and Container Apps need to be allowed to pull from it."
}
variable "registry_id" {
  type        = string
  default     = null
  description = "Resource id of an Azure Container Registry that may be pulled from"
}
variable "values" {
  type        = list(string)
  default     = []
  description = "Further values of the chart as YAML, taking precedence"
}

variable "network" {
  type = object({
    address_space    = optional(string, "10.60.0.0/16")
    nodes_subnet     = optional(string)
    endpoints_subnet = optional(string)
    vnet             = optional(string)
    dns_zones        = optional(map(string))
  })
  default     = {}
  description = "Ids of an existing network: nodes_subnet (also for Container Apps, then delegated to them), endpoints_subnet, vnet, and the private DNS zones by name if they exist centrally"
}
variable "sources" {
  type = object({
    inside     = optional(list(string), [])
    public     = optional(bool, true)
    closed     = optional(list(string), [])
    connectors = optional(list(string), [])
    ports      = optional(list(number), [])
  })
  default     = {}
  description = "Where the systems are that people may connect: your networks and names, whether the internet too, and the products whose ports are opened. `sources` of chart/values.yaml explains each"
}
variable "admin_cidrs" {
  type        = list(string)
  description = "Public addresses that this runs from: they reach the Kubernetes API and the key vault. Empty when it runs inside the network."
}
variable "admin_groups" {
  type        = list(string)
  default     = []
  description = "Object ids of the Entra groups that administer the cluster"
}

variable "database" {
  type = object({
    hosts    = list(string)
    name     = optional(string, "kite")
    user     = string
    auth     = optional(string, "password")
    password = optional(string, "")
    owner    = object({ user = string, auth = optional(string, "password"), password = optional(string, "") })
    cidrs    = list(string)
  })
  default     = null
  description = "An existing PostgreSQL, in the form of the chart; passwords are references such as azure-kv://vault/secret"
}
variable "bus" {
  type        = any
  default     = null
  description = "An existing Kafka-compatible bus as `bus` of the chart, with `cidrs`; Event Hubs otherwise for medium and large"
}
variable "catalog" {
  type        = any
  default     = null
  description = "`tables` of the chart: an Iceberg REST catalog. Medium and large need one; Azure has none of its own."
}
variable "deletion_protection" {
  type        = bool
  default     = true
  description = "Set to false and apply before `destroy`"
}

variable "privacy_region" {
  type        = string
  description = "Whose law applies, such as us or eu"
  validation {
    condition     = length(var.privacy_region) > 0
    error_message = "Say whose law applies, such as us or eu."
  }
}
variable "audit" {
  type        = object({ days = optional(number, 365), locked = optional(bool, false) })
  default     = {}
  description = "How long nobody may change or delete a checkpoint of the audit log. locked: not even you can shorten it or delete the bucket before; that cannot be undone"
}

variable "privacy_keys" {
  type        = list(string)
  default     = ["1"]
  description = "Master keys of people's records, the one in use first. To replace it: [\"2\", \"1\"], apply, `operate.py rotate`, then [\"2\"], which destroys the old one"
  validation {
    condition     = length(var.privacy_keys) > 0
    error_message = "One master key is needed."
  }
}

variable "second_region_copies" {
  type        = bool
  default     = false
  description = "Keep backups, the checkpoints of the audit log and backups of the database in a second region as well. Azure picks it, it goes with `location` and cannot be changed. Without it, losing the region loses Kite"
}

variable "repository" {
  type        = object({ remote = string, username = optional(string, "") })
  description = "Your Git server for ontology, metrics and policies, such as https://git.example.com/kite/brain.git. People approve changes there, by signing them"
}

variable "repository_token" {
  type        = string
  default     = null
  ephemeral   = true
  sensitive   = true
  description = "Reads and writes the repository. It goes into the vault, and neither into the state nor into a file"
}

variable "bus_keep_days" {
  type        = number
  default     = 7
  description = "How long the event bus keeps events. People are named in some, so a request for erasure is finished only after this time"
}

variable "signers" {
  type        = list(object({ name = string, key = string, server = optional(bool, false) }))
  description = "Who approves changes of policies, purposes and retention: names and public SSH keys. At least two people, or your Git server (server = true) when its branch rules ask for reviews of every change"
  validation {
    condition     = length(var.signers) > 1 || anytrue([for s in var.signers : s.server])
    error_message = "Name two people, or your Git server: otherwise whoever can write the definitions could change who may see what."
  }
}

variable "telemetry" {
  type        = string
  description = "Where metrics, traces and logs go (OTLP over HTTP), such as http://collector.monitoring:4318, or \"none\" to say that nobody watches: then nobody hears that a worker stands still"
  validation {
    condition     = var.telemetry == "none" || startswith(var.telemetry, "http")
    error_message = "Give the address of a collector, or none."
  }
}

variable "source_secrets" {
  type        = list(string)
  default     = []
  description = "Names of secrets that you have put into Kite's vault for its sources, such as kite-source-crm. The workers may read these and Kite's own"
  validation {
    condition     = alltrue([for s in var.source_secrets : startswith(s, "kite-source-")])
    error_message = "Kite reads secrets of sources under names that begin with kite-source-."
  }
}
