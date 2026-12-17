resource "aws_kms_key" "kite" {
  description             = "Data and secrets of ${var.name}"
  enable_key_rotation     = true
  deletion_window_in_days = 30
}

resource "aws_kms_alias" "kite" {
  name          = "alias/${var.name}"
  target_key_id = aws_kms_key.kite.id
}

# The balancer and S3 itself write logs, and neither can use a key of ours.
#trivy:ignore:AWS-0132[bucket=logs]
resource "aws_s3_bucket" "kite" {
  for_each            = local.buckets
  bucket              = "${local.unique}-${each.key}"
  force_destroy       = !var.deletion_protection && each.key != "audit"
  object_lock_enabled = each.key == "audit"
}

# Checkpoints of the audit log: what was written stays, whoever asks. Without `locked`, an administrator with the right
# to bypass it can still delete; Kite never has that right.
resource "aws_s3_bucket_object_lock_configuration" "audit" {
  bucket = aws_s3_bucket.kite["audit"].id
  rule {
    default_retention {
      mode = var.audit.locked ? "COMPLIANCE" : "GOVERNANCE"
      days = var.audit.days
    }
  }
  depends_on = [aws_s3_bucket_versioning.kite]
}

locals {
  buckets = toset(["data", "backup", "logs", "audit"])
}

resource "aws_s3_bucket_public_access_block" "kite" {
  for_each                = local.buckets
  bucket                  = aws_s3_bucket.kite[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "kite" {
  for_each = local.buckets
  bucket   = aws_s3_bucket.kite[each.key].id
  rule {
    bucket_key_enabled = true
    apply_server_side_encryption_by_default {
      sse_algorithm     = each.key == "logs" ? "AES256" : "aws:kms" # the log services write without a key of ours
      kms_master_key_id = each.key == "logs" ? null : aws_kms_key.kite.arn
    }
  }
}

resource "aws_s3_bucket_versioning" "kite" {
  for_each = local.buckets
  bucket   = aws_s3_bucket.kite[each.key].id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_lifecycle_configuration" "kite" {
  for_each = setsubtract(local.buckets, ["audit"])
  bucket   = aws_s3_bucket.kite[each.key].id
  rule {
    id     = "old versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = 30 }
    abort_incomplete_multipart_upload { days_after_initiation = 7 }
    dynamic "expiration" {
      for_each = each.key == "logs" ? [90] : []
      content { days = expiration.value }
    }
  }
}

resource "aws_s3_bucket_logging" "kite" {
  for_each      = { for k in ["data", "backup"] : k => aws_s3_bucket.kite[k].id }
  bucket        = each.value
  target_bucket = aws_s3_bucket.kite["logs"].id
  target_prefix = "${each.key}/"
}

data "aws_iam_policy_document" "bucket" {
  for_each = local.buckets
  statement {
    sid       = "OnlyEncrypted"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.kite[each.key].arn, "${aws_s3_bucket.kite[each.key].arn}/*"]
    principals {
      type        = "AWS"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
  dynamic "statement" {
    for_each = each.key == "logs" ? [1] : []
    content {
      sid       = "Logs"
      actions   = ["s3:PutObject"]
      resources = ["${aws_s3_bucket.kite[each.key].arn}/*"]
      principals {
        type        = "Service"
        identifiers = ["logging.s3.amazonaws.com", "delivery.logs.amazonaws.com"]
      }
      condition {
        test     = "StringEquals"
        variable = "aws:SourceAccount"
        values   = [data.aws_caller_identity.me.account_id]
      }
    }
  }
}

resource "aws_s3_bucket_policy" "kite" {
  for_each   = local.buckets
  bucket     = aws_s3_bucket.kite[each.key].id
  policy     = data.aws_iam_policy_document.bucket[each.key].json
  depends_on = [aws_s3_bucket_public_access_block.kite]
}

# An Iceberg REST catalog of AWS, so that any number of copies can write tables.
resource "aws_s3tables_table_bucket" "kite" {
  count         = local.own_tables ? 1 : 0
  name          = "${local.unique}-tables"
  force_destroy = !var.deletion_protection
  encryption_configuration = {
    sse_algorithm = "aws:kms"
    kms_key_arn   = aws_kms_key.kite.arn
  }
}

resource "aws_db_subnet_group" "kite" {
  count      = local.own_db ? 1 : 0
  name       = var.name
  subnet_ids = local.private
}

resource "aws_rds_cluster_parameter_group" "kite" {
  count  = local.own_db ? 1 : 0
  name   = var.name
  family = "aurora-postgresql17"
  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }
}

resource "aws_rds_cluster" "kite" {
  count                               = local.own_db ? 1 : 0
  cluster_identifier                  = var.name
  engine                              = "aurora-postgresql"
  engine_version                      = "17"
  database_name                       = "kite"
  master_username                     = "kite_owner"
  manage_master_user_password         = true # made, kept and rotated by AWS
  master_user_secret_kms_key_id       = aws_kms_key.kite.arn
  iam_database_authentication_enabled = true
  storage_encrypted                   = true
  kms_key_id                          = aws_kms_key.kite.arn
  db_subnet_group_name                = aws_db_subnet_group.kite[0].name
  db_cluster_parameter_group_name     = aws_rds_cluster_parameter_group.kite[0].name
  vpc_security_group_ids              = [aws_security_group.services.id]
  backup_retention_period             = 14
  copy_tags_to_snapshot               = true
  deletion_protection                 = var.deletion_protection
  skip_final_snapshot                 = !var.deletion_protection
  final_snapshot_identifier           = "${local.unique}-last"
  enabled_cloudwatch_logs_exports     = ["postgresql"]
  serverlessv2_scaling_configuration {
    min_capacity = { small = 0.5, medium = 2, large = 8 }[var.size]
    max_capacity = { small = 4, medium = 16, large = 64 }[var.size]
  }
}

resource "aws_rds_cluster_instance" "kite" {
  count                           = !local.own_db ? 0 : local.scaled ? 2 : 1
  identifier                      = "${var.name}-${count.index}"
  cluster_identifier              = aws_rds_cluster.kite[0].id
  engine                          = aws_rds_cluster.kite[0].engine
  instance_class                  = "db.serverless"
  performance_insights_enabled    = true
  performance_insights_kms_key_id = aws_kms_key.kite.arn
}

resource "aws_cloudwatch_log_group" "kite" {
  for_each          = toset(concat(local.kubernetes ? [] : ["ecs"], local.own_bus ? ["msk"] : []))
  name              = "/kite/${var.name}/${each.key}"
  retention_in_days = 90
  kms_key_id        = aws_kms_key.kite.arn
  depends_on        = [aws_kms_key_policy.kite]
}

data "aws_iam_policy_document" "key" {
  statement {
    sid       = "Account"
    actions   = ["kms:*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["${local.arn}:iam::${data.aws_caller_identity.me.account_id}:root"]
    }
  }
  statement {
    sid       = "Services"
    actions   = ["kms:Encrypt*", "kms:Decrypt*", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:Describe*"]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["logs.${var.region}.amazonaws.com", "maintenance.s3tables.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.me.account_id]
    }
  }
}

resource "aws_kms_key_policy" "kite" {
  key_id = aws_kms_key.kite.id
  policy = data.aws_iam_policy_document.key.json
}

resource "aws_msk_configuration" "kite" {
  count             = local.own_bus ? 1 : 0
  name              = local.unique
  kafka_versions    = ["3.9.x"]
  server_properties = "auto.create.topics.enable=false\nmin.insync.replicas=2\ndefault.replication.factor=3\n"
}

resource "aws_msk_cluster" "kite" {
  count                  = local.own_bus ? 1 : 0
  cluster_name           = var.name
  kafka_version          = "3.9.x"
  number_of_broker_nodes = 3
  broker_node_group_info {
    instance_type   = var.size == "large" ? "kafka.m7g.2xlarge" : "kafka.m7g.large"
    client_subnets  = slice(local.private, 0, 3)
    security_groups = [aws_security_group.services.id]
    storage_info {
      ebs_storage_info { volume_size = var.size == "large" ? 2000 : 200 }
    }
  }
  client_authentication {
    unauthenticated = false
    sasl { iam = true }
  }
  encryption_info {
    encryption_at_rest_kms_key_arn = aws_kms_key.kite.arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }
  configuration_info {
    arn      = aws_msk_configuration.kite[0].arn
    revision = aws_msk_configuration.kite[0].latest_revision
  }
  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.kite["msk"].name
      }
    }
  }
}

resource "aws_efs_file_system" "kite" {
  count           = local.files ? 1 : 0
  encrypted       = true
  kms_key_id      = aws_kms_key.kite.arn
  throughput_mode = "elastic"
}

resource "aws_efs_backup_policy" "kite" {
  count          = local.files ? 1 : 0
  file_system_id = aws_efs_file_system.kite[0].id
  backup_policy { status = "ENABLED" }
}

resource "aws_efs_mount_target" "kite" {
  count           = local.files ? 3 : 0
  file_system_id  = aws_efs_file_system.kite[0].id
  subnet_id       = local.private[count.index]
  security_groups = [aws_security_group.services.id]
}

resource "aws_efs_access_point" "kite" {
  count          = local.files ? 1 : 0
  file_system_id = aws_efs_file_system.kite[0].id
  posix_user {
    uid = 65532
    gid = 0
  }
  root_directory {
    path = "/kite"
    creation_info {
      owner_uid   = 65532
      owner_gid   = 0
      permissions = "0770"
    }
  }
}

# The keys are made here and written to the vault; the state never sees them. They are never made again.
ephemeral "random_bytes" "key" {
  for_each = toset(["audit", "sources", "calls", "identity", "approvals", "links"])
  length   = 32
}

resource "aws_secretsmanager_secret" "key" {
  for_each                = toset(["audit", "sources", "calls", "identity", "approvals", "links", "repository"])
  name                    = "${local.unique}/${each.key}"
  description             = "32 random bytes in base64"
  kms_key_id              = aws_kms_key.kite.arn
  recovery_window_in_days = 30
}

resource "aws_secretsmanager_secret_version" "key" {
  for_each                 = aws_secretsmanager_secret.key
  secret_id                = each.value.id
  secret_string_wo         = each.key == "repository" ? var.repository_token : ephemeral.random_bytes.key[each.key].base64
  secret_string_wo_version = 1
}

# The master key of people's records never leaves the key service, and Kite may only wrap and unwrap other keys with it.
resource "aws_kms_key" "privacy" {
  for_each                = toset(var.privacy_keys)
  description             = "Wraps the keys of people's records of ${var.name} (${each.key})"
  enable_key_rotation     = true
  deletion_window_in_days = 30
}
