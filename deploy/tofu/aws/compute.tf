# One role for each: what people reach, the workers, the job that changes the tables, and the copy for backups. None has
# a key. The workers read every secret but "calls" and those named kite-serve-*, which only serve needs.
locals {
  trust  = local.kubernetes ? "pods.eks.amazonaws.com" : "ecs-tasks.amazonaws.com"
  users  = local.own_db ? "${local.arn}:rds-db:${var.region}:${data.aws_caller_identity.me.account_id}:dbuser:${aws_rds_cluster.kite[0].cluster_resource_id}" : null
  master = [for k in var.privacy_keys : "aws-kms://${var.region}/${aws_kms_key.privacy[k].key_id}"]
  wrap   = { actions = ["kms:Encrypt", "kms:Decrypt"], on = [for k in var.privacy_keys : aws_kms_key.privacy[k].arn] }
  keys   = [for s in aws_secretsmanager_secret.key : s.arn]
  named  = "${local.arn}:secretsmanager:${var.region}:${data.aws_caller_identity.me.account_id}:secret"
  bus    = local.own_bus ? aws_msk_cluster.kite[0].arn : null
  topics = local.own_bus ? [
    replace(aws_msk_cluster.kite[0].arn, ":cluster/", ":topic/"), replace(aws_msk_cluster.kite[0].arn, ":cluster/", ":group/")
  ] : []
  bucket       = { for k, b in aws_s3_bucket.kite : k => [b.arn, "${b.arn}/*"] }
  table_places = local.own_tables ? [aws_s3tables_table_bucket.kite[0].arn, "${aws_s3tables_table_bucket.kite[0].arn}/table/*"] : []
  # named one by one: a pattern would take in the rights to delete the bucket and to open it to others
  tables = local.own_tables ? [{ actions = [
    "s3tables:GetTableBucket", "s3tables:CreateNamespace", "s3tables:GetNamespace", "s3tables:ListNamespaces", "s3tables:ListTables", "s3tables:CreateTable", "s3tables:GetTable",
    "s3tables:DeleteTable", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation", "s3tables:GetTableData", "s3tables:PutTableData"
  ], on = local.table_places }] : []
  reads = {
    app    = concat(local.keys, ["${local.named}:kite-source-*", "${local.named}:kite-serve-*"])
    worker = concat([for k, s in aws_secretsmanager_secret.key : s.arn if k != "calls"], ["${local.named}:kite-source-*"])
  }
  kite = { for who, secrets in local.reads : who => concat(
    [
      { actions = ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"], on = local.bucket.data },
      { actions = ["s3:ListBucket", "s3:GetObject", "s3:PutObject"], on = local.bucket.audit }, # and no deletion
      { actions = ["secretsmanager:GetSecretValue"], on = secrets },
      { actions = ["kms:Decrypt", "kms:GenerateDataKey"], on = [aws_kms_key.kite.arn] },
    ],
    local.own_db ? [{ actions = ["rds-db:connect"], on = ["${local.users}/kite"] }] : [],
    [local.wrap],
    local.tables,
    local.own_bus ? [
      { actions = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:WriteDataIdempotently"], on = [local.bus] },
      { actions = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData", "kafka-cluster:WriteData", "kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"], on = [for t in local.topics : "${t}/*"] },
    ] : [],
  ) if who == "app" || local.scaled }
  may = merge(local.kite, {
    owner = concat(
      [local.wrap], # to wrap keys anew
      local.tables, # to make them again in a restore
      [{ actions = ["secretsmanager:GetSecretValue"], on = concat(local.keys, local.own_db ? [aws_rds_cluster.kite[0].master_user_secret[0].secret_arn] : []) }],
      [
        { actions = ["kms:Decrypt", "kms:GenerateDataKey"], on = [aws_kms_key.kite.arn] },
        { actions = ["s3:ListBucket", "s3:GetObject", "s3:PutObject"], on = local.bucket.data }, # to bring objects back
        { actions = ["s3:ListBucket", "s3:GetObject"], on = local.bucket.backup },
      ],
      local.own_bus ? [
        { actions = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"], on = [local.bus] },
        { actions = ["kafka-cluster:DescribeTopic", "kafka-cluster:CreateTopic"], on = ["${local.topics[0]}/*"] },
      ] : [],
    )
    backup = concat(
      local.own_tables ? [{ actions = ["s3tables:ListNamespaces", "s3tables:ListTables", "s3tables:GetNamespace", "s3tables:GetTable", "s3tables:GetTableMetadataLocation", "s3tables:GetTableData", "s3tables:GetTableBucket"], on = local.table_places }] : [],
      [
        { actions = ["s3:ListBucket", "s3:GetObject"], on = local.bucket.data },
        { actions = ["s3:PutObject"], on = ["${aws_s3_bucket.kite["data"].arn}/backup/*", "${aws_s3_bucket.kite["data"].arn}/repository/*"] }, # its clock and the repository
        { actions = ["s3:DeleteObject"], on = ["${aws_s3_bucket.kite["data"].arn}/repository/*", "${aws_s3_bucket.kite["backup"].arn}/*"] },   # what is older than backup.keepDays; S3 keeps it for 30 days more
        { actions = ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"], on = local.bucket.backup },
        { actions = ["secretsmanager:GetSecretValue"], on = local.keys },
        { actions = ["kms:Decrypt", "kms:GenerateDataKey"], on = [aws_kms_key.kite.arn] },
      ],
      local.own_db ? [{ actions = ["rds-db:connect"], on = ["${local.users}/kite_backup"] }] : [],
      local.own_bus ? [
        { actions = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:WriteDataIdempotently"], on = [local.bus] },
        { actions = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"], on = ["${local.topics[0]}/*/audit"] }, # its alert
      ] : [],
    )
  })
}

data "aws_iam_policy_document" "trust" {
  statement {
    actions = local.kubernetes ? ["sts:AssumeRole", "sts:TagSession"] : ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = [local.trust]
    }
  }
}

resource "aws_iam_role" "kite" {
  for_each           = local.may
  name               = "${local.unique}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.trust.json
}

data "aws_iam_policy_document" "kite" {
  for_each = local.may
  dynamic "statement" {
    for_each = each.value
    content {
      actions   = statement.value.actions
      resources = statement.value.on
    }
  }
}

resource "aws_iam_role_policy" "kite" {
  for_each = local.may
  name     = "kite"
  role     = aws_iam_role.kite[each.key].id
  policy   = data.aws_iam_policy_document.kite[each.key].json
}

# EKS runs its own nodes, disks and load balancers here ("auto mode").
resource "aws_iam_role" "cluster" {
  for_each = local.kubernetes ? { cluster = "eks.amazonaws.com", node = "ec2.amazonaws.com" } : {}
  name     = "${local.unique}-${each.key}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["sts:AssumeRole", "sts:TagSession"], Principal = { Service = each.value } }]
  })
}

resource "aws_iam_role_policy_attachment" "cluster" {
  for_each = local.kubernetes ? {
    AmazonEKSClusterPolicy             = "cluster"
    AmazonEKSComputePolicy             = "cluster"
    AmazonEKSBlockStoragePolicy        = "cluster"
    AmazonEKSLoadBalancingPolicy       = "cluster"
    AmazonEKSNetworkingPolicy          = "cluster"
    AmazonEKSWorkerNodeMinimalPolicy   = "node"
    AmazonEC2ContainerRegistryPullOnly = "node"
  } : {}
  role       = aws_iam_role.cluster[each.value].name
  policy_arn = "${local.arn}:iam::aws:policy/${each.key}"
}

# Its API is public only for the addresses in admin_cidrs, and not at all when there are none.
#trivy:ignore:AWS-0040
#trivy:ignore:AWS-0041
resource "aws_eks_cluster" "kite" {
  count                         = local.kubernetes ? 1 : 0
  name                          = var.name
  role_arn                      = aws_iam_role.cluster["cluster"].arn
  bootstrap_self_managed_addons = false
  deletion_protection           = var.deletion_protection
  enabled_cluster_log_types     = ["api", "audit", "authenticator", "controllerManager", "scheduler"]
  access_config {
    authentication_mode                         = "API"
    bootstrap_cluster_creator_admin_permissions = true
  }
  compute_config {
    enabled       = true
    node_pools    = ["general-purpose", "system"]
    node_role_arn = aws_iam_role.cluster["node"].arn
  }
  kubernetes_network_config {
    elastic_load_balancing { enabled = true }
  }
  storage_config {
    block_storage { enabled = true }
  }
  encryption_config {
    resources = ["secrets"]
    provider { key_arn = aws_kms_key.kite.arn }
  }
  vpc_config {
    subnet_ids              = local.private
    endpoint_private_access = true
    endpoint_public_access  = length(var.admin_cidrs) > 0
    public_access_cidrs     = length(var.admin_cidrs) > 0 ? var.admin_cidrs : null
  }
  depends_on = [aws_iam_role_policy_attachment.cluster]
}

resource "aws_eks_pod_identity_association" "kite" {
  for_each        = local.kubernetes ? merge({ app = "kite", owner = "kite-prepare", backup = "kite-backup" }, local.scaled ? { worker = "kite-worker" } : {}) : {}
  cluster_name    = aws_eks_cluster.kite[0].name
  namespace       = "kite"
  service_account = each.value
  role_arn        = aws_iam_role.kite[each.key].arn
}

resource "aws_eks_addon" "metrics" { # pods are added and taken away by their processor use
  count        = local.kubernetes ? 1 : 0
  cluster_name = aws_eks_cluster.kite[0].name
  addon_name   = "metrics-server"
}

# Without it EKS takes network policies and enforces none.
resource "kubernetes_config_map_v1" "network_policies" {
  count = local.kubernetes ? 1 : 0
  metadata {
    name      = "amazon-vpc-cni"
    namespace = "kube-system"
  }
  data = { "enable-network-policy-controller" = "true" }
}

resource "kubernetes_storage_class_v1" "disk" {
  count = local.kubernetes && !local.scaled ? 1 : 0
  metadata { name = "kite" }
  storage_provisioner    = "ebs.csi.eks.amazonaws.com"
  volume_binding_mode    = "WaitForFirstConsumer"
  allow_volume_expansion = true
  reclaim_policy         = "Retain"
  parameters             = { type = "gp3", encrypted = "true", kmsKeyId = aws_kms_key.kite.arn }
}

locals {
  vault = { for k, s in aws_secretsmanager_secret.key : k => "aws-sm://${var.region}/${s.name}" }
  peers = [{ ipBlock = { cidr = data.aws_vpc.this.cidr_block } }]
  values = {
    url        = var.url
    image      = { for k, v in var.image : k => v if v != null }
    tenant     = var.tenant
    telemetry  = var.telemetry == "none" ? { exporter = "none", endpoint = "" } : { exporter = "otlp", endpoint = var.telemetry }
    repository = merge({ signers = [for s in var.signers : { for k, v in s : k => v if v != false }] }, { for k, v in { remote = var.repository.remote, username = var.repository.username, token = local.vault.repository } : k => v })
    signIn     = var.sign_in
    privacy    = { region = var.privacy_region }
    audit      = { store = "s3", url = "s3://${aws_s3_bucket.kite["audit"].bucket}", options = { region = var.region } }
    keys       = { audit = local.vault.audit, privacy = local.master[0], privacyEarlier = slice(local.master, 1, length(local.master)), sources = [local.vault.sources], calls = [local.vault.calls], identity = local.vault.identity, approvals = [local.vault.approvals], links = local.vault.links }
    database = jsondecode(local.own_db ? jsonencode({
      hosts = ["${aws_rds_cluster.kite[0].endpoint}:5432"]
      name  = "kite", user = "kite", auth = "aws", region = var.region
      ca    = "/app/aws-database-ca.pem" # in the image: Amazon's authorities for databases are not public ones
      owner = { user = "kite_owner", auth = "password", password = "aws-sm://${var.region}/${aws_rds_cluster.kite[0].master_user_secret[0].secret_arn}#password" }
    }) : jsonencode({ for k, v in var.database : k => v if k != "cidrs" }))
    objects = { store = "s3", url = "s3://${aws_s3_bucket.kite["data"].bucket}", options = { region = var.region } }
    bus = jsondecode(local.own_bus ? jsonencode({
      kind = "kafka", servers = aws_msk_cluster.kite[0].bootstrap_brokers_sasl_iam
      auth = "aws", protocol = "SASL_SSL", region = var.region, keepDays = var.bus_keep_days
    }) : var.bus == null ? jsonencode({ kind = "local" }) : jsonencode({ for k, v in var.bus : k => v if k != "cidrs" }))
    tables = jsondecode(local.own_tables ? jsonencode({
      catalog    = "rest", uri = "https://s3tables.${var.region}.amazonaws.com/iceberg", warehouse = aws_s3tables_table_bucket.kite[0].arn
      properties = { "rest.sigv4-enabled" = "true", "rest.signing-name" = "s3tables", "rest.signing-region" = var.region, "s3.region" = var.region }
    }) : var.catalog == null ? jsonencode({ catalog = "sqlite" }) : jsonencode(var.catalog))
    backup  = { enabled = true, store = "s3", url = "s3://${aws_s3_bucket.kite["backup"].bucket}", options = { region = var.region } }
    storage = { className = "kite" }
    sources = local.sources
    network = {
      trustedProxies = local.kubernetes ? [] : [data.aws_vpc.this.cidr_block] # the load balancer
      egress = merge(
        { database = { to = local.own_db ? local.peers : [for c in var.database.cidrs : { ipBlock = { cidr = c } }] } },
        local.new_net ? { vault = { to = local.peers } } : {},
        local.own_bus ? { bus = { to = local.peers } } : {},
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
    aws_eks_pod_identity_association.kite, aws_iam_role_policy.kite, aws_secretsmanager_secret_version.key, aws_s3_bucket_object_lock_configuration.audit,
    aws_rds_cluster_instance.kite, aws_msk_cluster.kite, aws_efs_mount_target.kite, aws_vpc_endpoint.services,
    aws_vpc_endpoint.s3, aws_route_table_association.private, kubernetes_storage_class_v1.disk, kubernetes_config_map_v1.network_policies,
  ]
}

output "address" {
  description = "What the name in `url` has to point to: an ingress of yours in front of the service kite/kite, or this load balancer"
  value       = local.kubernetes ? "service kite/kite in ${var.name}" : aws_lb.kite[0].dns_name
}
output "kubeconfig" { value = local.kubernetes ? "aws eks update-kubeconfig --region ${var.region} --name ${var.name}" : null }
