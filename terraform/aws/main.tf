
terraform {
  required_version = "~> 1.17.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.7"
    }
  }
}

locals {
  name   = "paperstraw"
  region = "us-west-2"

  domain = "example.com"
  fqdn   = "${local.name}.${local.domain}"

  image = "ghcr.io/tkalus/paperstraw:latest"
  port  = 8080

  cpu           = 256
  memory        = 512
  architecture  = "X86_64"
  desired_count = 1

  log_retention_days = 7
  idle_timeout       = 300

  target_groups = {
    http1 = {
      protocol_version = "HTTP1"
      health_path      = "/healthz"
      health_matcher   = "200"
    }
    http2 = {
      protocol_version = "HTTP2"
      health_path      = "/healthz"
      health_matcher   = "200"
    }
    grpc = {
      protocol_version = "GRPC"
      health_path      = "/AWS.ALB/healthcheck"
      health_matcher   = "0"
    }
  }

  tags = {
    Application = local.name
    ManagedBy   = "Terraform"
  }
}

provider "aws" {
  region = local.region

  default_tags {
    tags = local.tags
  }
}

resource "random_id" "auth_seed" {
  byte_length = 32
}

# -----------------------------------------------------------------------------
# Existing infrastructure
# -----------------------------------------------------------------------------

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }

  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

data "aws_route53_zone" "main" {
  name         = local.domain
  private_zone = false
}

# -----------------------------------------------------------------------------
# ACM
# -----------------------------------------------------------------------------

resource "aws_acm_certificate" "main" {
  domain_name       = local.fqdn
  validation_method = "DNS"

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_route53_record" "validation" {
  for_each = {
    for dvo in aws_acm_certificate.main.domain_validation_options :
    dvo.domain_name => {
      name   = dvo.resource_record_name
      type   = dvo.resource_record_type
      record = dvo.resource_record_value
    }
  }

  zone_id = data.aws_route53_zone.main.zone_id
  name    = each.value.name
  type    = each.value.type
  ttl     = 60
  records = [each.value.record]
}

resource "aws_acm_certificate_validation" "main" {
  certificate_arn = aws_acm_certificate.main.arn

  validation_record_fqdns = [
    for record in aws_route53_record.validation : record.fqdn
  ]
}

# -----------------------------------------------------------------------------
# Security groups
# -----------------------------------------------------------------------------

resource "aws_security_group" "alb" {
  name        = "${local.name}-alb"
  description = "Public HTTPS ingress"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_security_group" "ecs" {
  name        = "${local.name}-ecs"
  description = "Ingress exclusively from ALB"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_vpc_security_group_ingress_rule" "alb" {
  for_each = toset(["80", "443"])

  security_group_id = aws_security_group.alb.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = tonumber(each.key)
  to_port           = tonumber(each.key)
}

resource "aws_vpc_security_group_egress_rule" "alb" {
  security_group_id            = aws_security_group.alb.id
  referenced_security_group_id = aws_security_group.ecs.id

  ip_protocol = "tcp"
  from_port   = local.port
  to_port     = local.port
}

resource "aws_vpc_security_group_ingress_rule" "ecs" {
  security_group_id            = aws_security_group.ecs.id
  referenced_security_group_id = aws_security_group.alb.id

  ip_protocol = "tcp"
  from_port   = local.port
  to_port     = local.port
}

resource "aws_vpc_security_group_egress_rule" "ecs" {
  security_group_id = aws_security_group.ecs.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# -----------------------------------------------------------------------------
# Application Load Balancer
# -----------------------------------------------------------------------------

resource "aws_lb" "main" {
  name               = local.name
  internal           = false
  load_balancer_type = "application"

  subnets         = data.aws_subnets.default.ids
  security_groups = [aws_security_group.alb.id]

  enable_http2               = true
  idle_timeout               = local.idle_timeout
  drop_invalid_header_fields = true
}

resource "aws_lb_target_group" "main" {
  for_each = local.target_groups

  name             = "${local.name}-${each.key}"
  vpc_id           = data.aws_vpc.default.id
  target_type      = "ip"
  port             = local.port
  protocol         = "HTTP"
  protocol_version = each.value.protocol_version

  deregistration_delay = 30

  health_check {
    enabled             = true
    protocol            = "HTTP"
    port                = "traffic-port"
    path                = each.value.health_path
    matcher             = each.value.health_matcher
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

# -----------------------------------------------------------------------------
# ALB listeners
# -----------------------------------------------------------------------------

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.main.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type = "redirect"

    redirect {
      port        = "443"
      protocol    = "HTTPS"
      status_code = "HTTP_301"
    }
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.main.arn
  port              = 443
  protocol          = "HTTPS"

  certificate_arn = aws_acm_certificate_validation.main.certificate_arn
  ssl_policy      = "ELBSecurityPolicy-TLS13-1-2-2021-06"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.main["http1"].arn
  }
}

# Native gRPC, excluding gRPC-Web.

resource "aws_lb_listener_rule" "grpc" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 100

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.main["grpc"].arn
  }

  condition {
    http_header {
      http_header_name = "Content-Type"

      values = [
        "application/grpc",
        "application/grpc+*",
        "application/grpc;*",
      ]
    }
  }
}

# Explicit HTTP/2 upstream selection.

resource "aws_lb_listener_rule" "http2" {
  listener_arn = aws_lb_listener.https.arn
  priority     = 200

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.main["http2"].arn
  }

  condition {
    http_header {
      http_header_name = "X-Protocol"
      values           = ["h2"]
    }
  }
}

# -----------------------------------------------------------------------------
# DNS
# -----------------------------------------------------------------------------

resource "aws_route53_record" "main" {
  zone_id = data.aws_route53_zone.main.zone_id
  name    = local.fqdn
  type    = "A"

  alias {
    name                   = aws_lb.main.dns_name
    zone_id                = aws_lb.main.zone_id
    evaluate_target_health = true
  }
}

# -----------------------------------------------------------------------------
# CloudWatch
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "main" {
  name              = "/ecs/${local.name}"
  retention_in_days = local.log_retention_days
}

# -----------------------------------------------------------------------------
# IAM
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "ecs_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "execution" {
  name               = "${local.name}-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume_role.json
}

resource "aws_iam_role_policy_attachment" "execution" {
  role = aws_iam_role.execution.name

  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# -----------------------------------------------------------------------------
# ECS cluster
# -----------------------------------------------------------------------------

resource "aws_ecs_cluster" "main" {
  name = local.name
}

# -----------------------------------------------------------------------------
# ECS task definition
# -----------------------------------------------------------------------------

resource "aws_ecs_task_definition" "main" {
  family                   = local.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"

  cpu    = tostring(local.cpu)
  memory = tostring(local.memory)

  execution_role_arn = aws_iam_role.execution.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = local.architecture
  }

  container_definitions = jsonencode([
    {
      name      = local.name
      image     = local.image
      essential = true
      command   = ["server", "--listen", ":${local.port}", "--public-url", "https://${local.fqdn}"]
      environment = [
        {
          name  = "PAPERSTRAW_AUTH_SEED"
          value = random_id.auth_seed.b64_url
        }
      ]

      portMappings = [
        {
          containerPort = local.port
          protocol      = "tcp"
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"

        options = {
          awslogs-group         = aws_cloudwatch_log_group.main.name
          awslogs-region        = local.region
          awslogs-stream-prefix = local.name
        }
      }
    }
  ])
}

# -----------------------------------------------------------------------------
# ECS service
# -----------------------------------------------------------------------------

resource "aws_ecs_service" "main" {
  name            = local.name
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.main.arn

  launch_type      = "FARGATE"
  platform_version = "LATEST"
  desired_count    = local.desired_count

  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100

  health_check_grace_period_seconds = 60

  enable_ecs_managed_tags = true
  propagate_tags          = "SERVICE"

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = data.aws_subnets.default.ids
    security_groups  = [aws_security_group.ecs.id]
    assign_public_ip = true
  }

  dynamic "load_balancer" {
    for_each = aws_lb_target_group.main

    content {
      target_group_arn = load_balancer.value.arn
      container_name   = local.name
      container_port   = local.port
    }
  }

  depends_on = [
    aws_lb_listener.https,
    aws_lb_listener_rule.grpc,
    aws_lb_listener_rule.http2,
    aws_iam_role_policy_attachment.execution,
  ]
}

# -----------------------------------------------------------------------------
# Outputs
# -----------------------------------------------------------------------------

output "url" {
  value = "https://${local.fqdn}"
}

output "grpc_endpoint" {
  value = "${local.fqdn}:443"
}

output "alb_dns_name" {
  value = aws_lb.main.dns_name
}

output "ecs_cluster" {
  value = aws_ecs_cluster.main.name
}

output "ecs_service" {
  value = aws_ecs_service.main.name
}

output "log_group" {
  value = aws_cloudwatch_log_group.main.name
}

output "auth_seed" {
  value = random_id.auth_seed.b64_url
}
