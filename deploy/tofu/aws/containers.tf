# The small way without Kubernetes: one copy on Fargate, on the same network and data.
resource "aws_ecs_cluster" "kite" {
  count = local.kubernetes ? 0 : 1
  name  = var.name
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_iam_role" "start" { # pulls the image and writes the log; Kite never has it
  count              = local.kubernetes ? 0 : 1
  name               = "${local.unique}-start"
  assume_role_policy = data.aws_iam_policy_document.trust.json
}

resource "aws_iam_role_policy_attachment" "start" {
  count      = local.kubernetes ? 0 : 1
  role       = aws_iam_role.start[0].name
  policy_arn = "${local.arn}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "one_role" { # a task has one role, so here Kite could also sign in as the owner
  for_each = local.kubernetes ? [] : toset(["owner", "backup"])
  name     = each.key
  role     = aws_iam_role.kite["app"].id
  policy   = data.aws_iam_policy_document.kite[each.key].json
}

locals {
  containers = local.kubernetes ? {} : module.kite.containers
  log = { for k in ["kite", "database", "agree", "policy", "check", "backup", "watch", "status"] : k => {
    logDriver = "awslogs"
    options   = { awslogs-group = "/kite/${var.name}/ecs", awslogs-region = var.region, awslogs-stream-prefix = k }
  } }
  mounts = [{ sourceVolume = "data", containerPath = "/var/lib/kite", readOnly = false }, { sourceVolume = "tmp", containerPath = "/tmp", readOnly = false }]
  hard   = { readonlyRootFilesystem = true, user = "65532:0", linuxParameters = { initProcessEnabled = false, capabilities = { drop = ["ALL"], add = [] } } }
  steps  = [for k in ["database", "agree", "policy", "check"] : k if contains(keys(local.containers), k)]
  task = local.kubernetes ? "[]" : jsonencode(concat(
    [for i, k in local.steps : merge(local.hard, {
      name             = k
      image            = local.containers[k].image
      essential        = false
      entryPoint       = local.containers[k].command
      command          = local.containers[k].args
      environment      = [for n, v in local.containers[k].env : { name = n, value = v }]
      dependsOn        = i == 0 ? [] : [{ containerName = local.steps[i - 1], condition = "SUCCESS" }]
      mountPoints      = local.mounts
      logConfiguration = local.log[k]
    })],
    [merge(local.hard, {
      name             = "kite"
      image            = local.containers.serve.image
      essential        = true
      command          = local.containers.serve.args
      environment      = [for n, v in merge(local.containers.serve.env, { KITE__DUCKDB__PATH = "/tmp/duckdb" }) : { name = n, value = v }]
      dependsOn        = [{ containerName = local.steps[length(local.steps) - 1], condition = "SUCCESS" }]
      portMappings     = [{ containerPort = 8080, protocol = "tcp" }]
      mountPoints      = local.mounts
      stopTimeout      = 60
      logConfiguration = local.log["kite"]
    })],
    [for k in ["backup", "watch"] : merge(local.hard, {
      name             = k
      image            = local.containers[k].image
      essential        = false
      entryPoint       = local.containers[k].command
      command          = local.containers[k].args
      environment      = [for n, v in local.containers[k].env : { name = n, value = v }]
      dependsOn        = [{ containerName = local.steps[length(local.steps) - 1], condition = "SUCCESS" }]
      mountPoints      = local.mounts
      logConfiguration = local.log[k]
      restartPolicy    = { enabled = true }
    }) if contains(keys(local.containers), k)],
  ))
}

resource "aws_ecs_task_definition" "kite" {
  count                    = local.kubernetes ? 0 : 1
  family                   = var.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 2048
  memory                   = 8192
  execution_role_arn       = aws_iam_role.start[0].arn
  task_role_arn            = aws_iam_role.kite["app"].arn
  container_definitions    = local.task
  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }
  ephemeral_storage { size_in_gib = 60 }
  volume { name = "tmp" }
  volume {
    name = "data"
    efs_volume_configuration {
      file_system_id     = aws_efs_file_system.kite[0].id
      transit_encryption = "ENABLED"
      authorization_config {
        access_point_id = aws_efs_access_point.kite[0].id
        iam             = "DISABLED"
      }
    }
  }
}

resource "aws_security_group" "kite" {
  for_each    = local.kubernetes ? {} : { task = "Kite", balancer = "Load balancer in front of Kite" }
  name        = "${var.name}-${each.key}"
  description = each.value
  vpc_id      = local.vpc
}

resource "aws_vpc_security_group_egress_rule" "kite" {
  for_each          = local.kubernetes ? {} : { for p in distinct(concat([53, 80, 443, 587, 2049, 5432], local.source_ports)) : tostring(p) => p }
  security_group_id = aws_security_group.kite["task"].id
  description       = "facts.yaml: egress"
  cidr_ipv4         = contains([53, 2049], each.value) || (each.value == 5432 && !contains(local.source_ports, 5432)) ? data.aws_vpc.this.cidr_block : "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = each.value
  to_port           = each.value
}

resource "aws_vpc_security_group_egress_rule" "balancer" {
  count                        = local.kubernetes ? 0 : 1
  security_group_id            = aws_security_group.kite["balancer"].id
  description                  = "To Kite only"
  referenced_security_group_id = aws_security_group.kite["task"].id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}

resource "aws_vpc_security_group_ingress_rule" "task" {
  count                        = local.kubernetes ? 0 : 1
  security_group_id            = aws_security_group.kite["task"].id
  description                  = "From the load balancer"
  referenced_security_group_id = aws_security_group.kite["balancer"].id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}

resource "aws_vpc_security_group_ingress_rule" "people" {
  for_each          = local.kubernetes ? [] : toset(length(var.admin_cidrs) > 0 ? var.admin_cidrs : [data.aws_vpc.this.cidr_block])
  security_group_id = aws_security_group.kite["balancer"].id
  description       = "People"
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_lb" "kite" {
  count                      = local.kubernetes ? 0 : 1
  name                       = var.name
  internal                   = length(local.public) == 0 || length(var.admin_cidrs) == 0
  subnets                    = length(local.public) == 0 || length(var.admin_cidrs) == 0 ? local.private : local.public
  security_groups            = [aws_security_group.kite["balancer"].id]
  drop_invalid_header_fields = true
  enable_deletion_protection = var.deletion_protection
  access_logs {
    bucket  = aws_s3_bucket.kite["logs"].id
    prefix  = "balancer"
    enabled = true
  }
  depends_on = [aws_s3_bucket_policy.kite]
}

resource "aws_lb_target_group" "kite" {
  count       = local.kubernetes ? 0 : 1
  name        = var.name
  vpc_id      = local.vpc
  target_type = "ip"
  protocol    = "HTTP"
  port        = 8080
  health_check { path = "/healthz" } # not /readyz: a new task would not bring a database back
}

resource "aws_lb_listener" "kite" {
  count             = local.kubernetes ? 0 : 1
  load_balancer_arn = aws_lb.kite[0].arn
  protocol          = "HTTPS"
  port              = 443
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.certificate
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.kite[0].arn
  }
}

resource "aws_ecs_service" "kite" {
  count                              = local.kubernetes ? 0 : 1
  name                               = var.name
  cluster                            = aws_ecs_cluster.kite[0].id
  task_definition                    = aws_ecs_task_definition.kite[0].arn
  launch_type                        = "FARGATE"
  desired_count                      = 1
  deployment_minimum_healthy_percent = 0 # one copy only: the old one stops before the new one starts
  deployment_maximum_percent         = 100
  health_check_grace_period_seconds  = 180
  wait_for_steady_state              = true
  network_configuration {
    subnets         = local.private
    security_groups = [aws_security_group.kite["task"].id]
  }
  load_balancer {
    container_name   = "kite"
    container_port   = 8080
    target_group_arn = aws_lb_target_group.kite[0].arn
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  depends_on = [aws_lb_listener.kite, aws_iam_role_policy.one_role, aws_efs_mount_target.kite]
}

# Fails, and raises an alert, when the last copy is too old.
resource "aws_ecs_task_definition" "backup_status" {
  count                    = local.kubernetes ? 0 : 1
  family                   = "${var.name}-backup-status"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 1024
  execution_role_arn       = aws_iam_role.start[0].arn
  task_role_arn            = aws_iam_role.kite["backup"].arn
  container_definitions = local.kubernetes ? "[]" : jsonencode([merge(local.hard, {
    name             = "status"
    image            = local.containers.status.image
    essential        = true
    entryPoint       = local.containers.status.command
    command          = local.containers.status.args
    environment      = [for n, v in local.containers.status.env : { name = n, value = v }]
    mountPoints      = local.mounts
    logConfiguration = local.log["status"]
  })])
  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }
  volume { name = "tmp" }
  volume { name = "data" }
}

resource "aws_iam_role" "schedule" {
  count = local.kubernetes ? 0 : 1
  name  = "${local.unique}-schedule"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "scheduler.amazonaws.com" } }]
  })
}

data "aws_iam_policy_document" "schedule" {
  count = local.kubernetes ? 0 : 1
  statement {
    actions   = ["ecs:RunTask"]
    resources = [aws_ecs_task_definition.backup_status[0].arn]
  }
  statement {
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.start[0].arn, aws_iam_role.kite["backup"].arn]
  }
}

resource "aws_iam_role_policy" "schedule" {
  count  = local.kubernetes ? 0 : 1
  name   = "run"
  role   = aws_iam_role.schedule[0].id
  policy = data.aws_iam_policy_document.schedule[0].json
}

resource "aws_scheduler_schedule" "backup_status" {
  count               = local.kubernetes ? 0 : 1
  name                = "${var.name}-backup-status"
  schedule_expression = "rate(15 minutes)"
  flexible_time_window { mode = "OFF" }
  target {
    arn      = aws_ecs_cluster.kite[0].arn
    role_arn = aws_iam_role.schedule[0].arn
    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.backup_status[0].arn
      launch_type         = "FARGATE"
      network_configuration {
        subnets         = local.private
        security_groups = [aws_security_group.kite["task"].id]
      }
    }
  }
}
