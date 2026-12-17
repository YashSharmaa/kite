data "aws_caller_identity" "me" {}
data "aws_partition" "here" {}
data "aws_availability_zones" "here" {
  state = "available"
  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"]
  }
}

resource "random_string" "suffix" { # names of buckets are taken world-wide
  length  = 6
  upper   = false
  special = false
}

locals {
  unique     = "${var.name}-${random_string.suffix.result}"
  zones      = slice(data.aws_availability_zones.here.names, 0, 3)
  new_net    = var.network.vpc == null
  vpc        = local.new_net ? aws_vpc.kite[0].id : var.network.vpc
  private    = local.new_net ? aws_subnet.private[*].id : var.network.private_subnets
  public     = local.new_net ? aws_subnet.public[*].id : var.network.public_subnets
  kubernetes = var.platform == "kubernetes"
  scaled     = var.size != "small"
  own_db     = var.database == null
  own_bus    = var.bus == null && local.scaled
  own_tables = var.catalog == null && local.scaled
  gateways   = local.scaled ? 3 : 1 # in small a lost zone may take the way out with it, as it takes the pod
  files      = !local.kubernetes
  known      = jsondecode(file("${path.module}/../../chart/files/derived.json"))                                                          # what Kite's own code names
  sources    = merge(var.sources, { inside = distinct(concat(var.sources.inside, local.new_net ? [] : [data.aws_vpc.this.cidr_block])) }) # you named that network
  source_ports = distinct(concat(var.sources.ports, flatten([for c in var.sources.connectors : local.known.connectors[c]]),
  length(var.sources.connectors) + length(var.sources.ports) > 0 ? [] : [1433, 1521, 3306, 5432, 5439]))
  arn = "arn:${data.aws_partition.here.partition}"
}

resource "aws_vpc" "kite" {
  count                = local.new_net ? 1 : 0
  cidr_block           = var.network.address_space
  enable_dns_hostnames = true
  tags                 = { Name = var.name }
}

resource "aws_default_security_group" "closed" { # nothing uses it, and nothing may
  count  = local.new_net ? 1 : 0
  vpc_id = aws_vpc.kite[0].id
}

resource "aws_flow_log" "kite" {
  count                = local.new_net ? 1 : 0
  vpc_id               = aws_vpc.kite[0].id
  traffic_type         = "REJECT"
  log_destination_type = "s3"
  log_destination      = "${aws_s3_bucket.kite["logs"].arn}/flow"
}

resource "aws_subnet" "private" {
  count             = local.new_net ? 3 : 0
  vpc_id            = aws_vpc.kite[0].id
  availability_zone = local.zones[count.index]
  cidr_block        = cidrsubnet(var.network.address_space, 4, count.index)
  tags              = { Name = "${var.name}-private-${count.index}", "kubernetes.io/role/internal-elb" = "1" }
}

resource "aws_subnet" "public" {
  count             = local.new_net ? 3 : 0
  vpc_id            = aws_vpc.kite[0].id
  availability_zone = local.zones[count.index]
  cidr_block        = cidrsubnet(var.network.address_space, 8, 240 + count.index)
  tags              = { Name = "${var.name}-public-${count.index}", "kubernetes.io/role/elb" = "1" }
}

resource "aws_internet_gateway" "kite" {
  count  = local.new_net ? 1 : 0
  vpc_id = aws_vpc.kite[0].id
}

resource "aws_route_table" "public" {
  count  = local.new_net ? 1 : 0
  vpc_id = aws_vpc.kite[0].id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.kite[0].id
  }
}

resource "aws_route_table_association" "public" {
  count          = local.new_net ? 3 : 0
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public[0].id
}

resource "aws_eip" "nat" {
  count  = local.new_net && var.internet ? local.gateways : 0
  domain = "vpc"
}

resource "aws_nat_gateway" "kite" {
  count         = local.new_net && var.internet ? local.gateways : 0
  subnet_id     = aws_subnet.public[count.index].id
  allocation_id = aws_eip.nat[count.index].id
  depends_on    = [aws_internet_gateway.kite]
}

resource "aws_route_table" "private" {
  count  = local.new_net ? 3 : 0
  vpc_id = aws_vpc.kite[0].id
  dynamic "route" {
    for_each = var.internet ? [1] : []
    content {
      cidr_block     = "0.0.0.0/0"
      nat_gateway_id = aws_nat_gateway.kite[count.index % local.gateways].id
    }
  }
}

resource "aws_route_table_association" "private" {
  count          = local.new_net ? 3 : 0
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private[count.index].id
}

data "aws_vpc" "this" { id = local.vpc }

resource "aws_security_group" "services" {
  name        = "${var.name}-services"
  description = "Managed services of Kite, reached from inside the network only"
  vpc_id      = local.vpc
}

resource "aws_vpc_security_group_ingress_rule" "services" {
  for_each          = { https = 443, database = 5432, bus = 9098, files = 2049 }
  security_group_id = aws_security_group.services.id
  description       = each.key
  cidr_ipv4         = data.aws_vpc.this.cidr_block
  ip_protocol       = "tcp"
  from_port         = each.value
  to_port           = each.value
}

# AWS services over private addresses, so that nothing of Kite's own traffic uses the internet.
# They lead to this account only, so that nobody carries data out through them to an account of his own. Images of
# Amazon's registry come from a bucket of Amazon.
data "aws_iam_policy_document" "endpoints" {
  for_each = toset(["s3", "services"])
  statement {
    actions   = ["*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["*"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:PrincipalAccount"
      values   = [data.aws_caller_identity.me.account_id]
    }
    dynamic "condition" {
      for_each = each.key == "s3" ? [1] : []
      content {
        test     = "StringEquals"
        variable = "aws:ResourceAccount"
        values   = [data.aws_caller_identity.me.account_id]
      }
    }
  }
  dynamic "statement" {
    for_each = each.key == "s3" ? [1] : []
    content {
      actions   = ["s3:GetObject"]
      resources = ["${local.arn}:s3:::prod-${var.region}-starport-layer-bucket/*"]
      principals {
        type        = "AWS"
        identifiers = ["*"]
      }
    }
  }
}

resource "aws_vpc_endpoint" "s3" {
  count             = local.new_net ? 1 : 0
  vpc_id            = local.vpc
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = aws_route_table.private[*].id
  policy            = data.aws_iam_policy_document.endpoints["s3"].json
}

resource "aws_vpc_endpoint" "services" {
  for_each            = local.new_net ? toset(local.scaled || !var.internet ? ["sts", "secretsmanager", "kms", "ecr.api", "ecr.dkr", "logs", "ec2", "eks-auth", "s3tables"] : ["secretsmanager", "kms"]) : [] # small: what carries secrets
  vpc_id              = local.vpc
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  private_dns_enabled = true
  subnet_ids          = local.private
  security_group_ids  = [aws_security_group.services.id]
  policy              = each.key == "sts" || each.key == "eks-auth" ? null : data.aws_iam_policy_document.endpoints["services"].json # these two come before there is an account
}
