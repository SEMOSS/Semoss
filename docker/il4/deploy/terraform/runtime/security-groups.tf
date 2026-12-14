###############################################################################
# security-groups.tf — only what is needed, security-group to security-group
# wherever possible.
#
#   clients (allowed_client_cidrs) --listener port--> NLB SG
#   NLB SG --8443--> task SG --5432--> RDS SG        (db-init Lambda SG --5432--> RDS SG)
#                    task SG --2181--> ZooKeeper SG  (ZK nodes talk 2888/3888 among themselves)
#   task / ZK / Lambda --443--> VPC endpoints + S3 prefix list   (create_vpc_endpoints = true)
#                       --443--> task_egress_https_cidrs          (otherwise; NAT assumption)
#
# No rule opens 0.0.0.0/0 inbound unless allow_unrestricted_ingress is set.
# Rules are separate resources so an SG is never replaced just to change a rule.
###############################################################################

resource "aws_security_group" "nlb" {
  name        = "${var.name_prefix}-nlb"
  description = "SEMOSS NLB"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "task" {
  name        = "${var.name_prefix}-semoss-task"
  description = "SEMOSS ECS tasks"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "zookeeper" {
  name        = "${var.name_prefix}-zookeeper"
  description = "SEMOSS ZooKeeper ensemble"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "rds" {
  name        = "${var.name_prefix}-rds"
  description = "SEMOSS PostgreSQL"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "db_init" {
  name        = "${var.name_prefix}-db-init"
  description = "SEMOSS db-init Lambda"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "endpoints" {
  count = var.create_vpc_endpoints ? 1 : 0

  name        = "${var.name_prefix}-vpc-endpoints"
  description = "Interface VPC endpoints used by SEMOSS"
  vpc_id      = var.vpc_id
}

# ---------------------------------------------------------------------------
# Clients -> NLB -> tasks
# ---------------------------------------------------------------------------

resource "aws_vpc_security_group_ingress_rule" "nlb_from_clients" {
  for_each = toset(var.allowed_client_cidrs)

  security_group_id = aws_security_group.nlb.id
  description       = "SEMOSS clients"
  ip_protocol       = "tcp"
  from_port         = var.nlb_listener_port
  to_port           = var.nlb_listener_port
  cidr_ipv4         = each.value

  lifecycle {
    precondition {
      condition     = var.allow_unrestricted_ingress || alltrue([for c in var.allowed_client_cidrs : !endswith(c, "/0")])
      error_message = "allowed_client_cidrs contains a /0 range. Narrow it, or set allow_unrestricted_ingress = true if exposing the service to the whole network is intended."
    }
  }
}

resource "aws_vpc_security_group_egress_rule" "nlb_to_tasks" {
  security_group_id            = aws_security_group.nlb.id
  description                  = "Tomcat on the tasks (traffic and health checks)"
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
  referenced_security_group_id = aws_security_group.task.id
}

resource "aws_vpc_security_group_ingress_rule" "task_from_nlb" {
  security_group_id            = aws_security_group.task.id
  description                  = "Tomcat from the NLB"
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
  referenced_security_group_id = aws_security_group.nlb.id
}

# ---------------------------------------------------------------------------
# Tasks -> RDS, ZooKeeper
# ---------------------------------------------------------------------------

resource "aws_vpc_security_group_egress_rule" "task_to_rds" {
  security_group_id            = aws_security_group.task.id
  description                  = "PostgreSQL"
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  referenced_security_group_id = aws_security_group.rds.id
}

resource "aws_vpc_security_group_egress_rule" "task_to_zookeeper" {
  security_group_id            = aws_security_group.task.id
  description                  = "ZooKeeper client port"
  ip_protocol                  = "tcp"
  from_port                    = 2181
  to_port                      = 2181
  referenced_security_group_id = aws_security_group.zookeeper.id
}

resource "aws_vpc_security_group_ingress_rule" "rds_from_task" {
  security_group_id            = aws_security_group.rds.id
  description                  = "PostgreSQL from the SEMOSS tasks"
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  referenced_security_group_id = aws_security_group.task.id
}

resource "aws_vpc_security_group_ingress_rule" "rds_from_db_init" {
  security_group_id            = aws_security_group.rds.id
  description                  = "PostgreSQL from the db-init Lambda"
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  referenced_security_group_id = aws_security_group.db_init.id
}

resource "aws_vpc_security_group_egress_rule" "db_init_to_rds" {
  security_group_id            = aws_security_group.db_init.id
  description                  = "PostgreSQL"
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  referenced_security_group_id = aws_security_group.rds.id
}

resource "aws_vpc_security_group_ingress_rule" "zookeeper_from_task" {
  security_group_id            = aws_security_group.zookeeper.id
  description                  = "ZooKeeper client port from the SEMOSS tasks"
  ip_protocol                  = "tcp"
  from_port                    = 2181
  to_port                      = 2181
  referenced_security_group_id = aws_security_group.task.id
}

# Ensemble traffic: followers -> leader (2888) and leader election (3888).
resource "aws_vpc_security_group_ingress_rule" "zookeeper_peers" {
  for_each = toset(["2888", "3888"])

  security_group_id            = aws_security_group.zookeeper.id
  description                  = "ZooKeeper ensemble port ${each.value}"
  ip_protocol                  = "tcp"
  from_port                    = tonumber(each.value)
  to_port                      = tonumber(each.value)
  referenced_security_group_id = aws_security_group.zookeeper.id
}

resource "aws_vpc_security_group_egress_rule" "zookeeper_peers" {
  for_each = toset(["2888", "3888"])

  security_group_id            = aws_security_group.zookeeper.id
  description                  = "ZooKeeper ensemble port ${each.value}"
  ip_protocol                  = "tcp"
  from_port                    = tonumber(each.value)
  to_port                      = tonumber(each.value)
  referenced_security_group_id = aws_security_group.zookeeper.id
}

# ---------------------------------------------------------------------------
# HTTPS to the AWS APIs (ECR, Logs, Secrets Manager, KMS, Bedrock, S3)
# ---------------------------------------------------------------------------

locals {
  # Security groups that call AWS APIs. Keys are static; values may be unknown at plan time.
  https_clients = {
    task      = aws_security_group.task.id
    zookeeper = aws_security_group.zookeeper.id
    db_init   = aws_security_group.db_init.id
  }

  # Only these pull layers from ECR (S3 behind it); the Lambda does not.
  s3_clients = {
    task      = aws_security_group.task.id
    zookeeper = aws_security_group.zookeeper.id
  }

  https_cidr_rules = var.create_vpc_endpoints ? {} : {
    for pair in setproduct(keys(local.https_clients), var.task_egress_https_cidrs) :
    "${pair[0]}|${pair[1]}" => { sg = local.https_clients[pair[0]], cidr = pair[1] }
  }
}

resource "aws_vpc_security_group_egress_rule" "https_to_endpoints" {
  for_each = var.create_vpc_endpoints ? local.https_clients : {}

  security_group_id            = each.value
  description                  = "AWS APIs through the VPC endpoints"
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  referenced_security_group_id = aws_security_group.endpoints[0].id
}

resource "aws_vpc_security_group_egress_rule" "https_to_s3" {
  for_each = var.create_vpc_endpoints ? local.s3_clients : {}

  security_group_id = each.value
  description       = "S3 through the gateway endpoint (ECR layers, SEMOSS data)"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  prefix_list_id    = data.aws_prefix_list.s3[0].id
}

resource "aws_vpc_security_group_egress_rule" "https_to_cidr" {
  for_each = local.https_cidr_rules

  security_group_id = each.value.sg
  description       = "AWS APIs over HTTPS (task_egress_https_cidrs)"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = each.value.cidr
}

resource "aws_vpc_security_group_egress_rule" "https_to_prefix_list" {
  for_each = var.create_vpc_endpoints ? {} : {
    for pair in setproduct(keys(local.s3_clients), var.task_egress_prefix_list_ids) :
    "${pair[0]}|${pair[1]}" => { sg = local.s3_clients[pair[0]], pl = pair[1] }
  }

  security_group_id = each.value.sg
  description       = "HTTPS to a managed prefix list (task_egress_prefix_list_ids), e.g. an existing S3 gateway endpoint"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  prefix_list_id    = each.value.pl
}

resource "aws_vpc_security_group_ingress_rule" "endpoints_from_clients" {
  for_each = var.create_vpc_endpoints ? local.https_clients : {}

  security_group_id            = aws_security_group.endpoints[0].id
  description                  = "HTTPS from ${each.key}"
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  referenced_security_group_id = each.value
}

resource "aws_vpc_security_group_ingress_rule" "endpoints_from_additional_clients" {
  for_each = var.create_vpc_endpoints ? toset(var.endpoint_additional_client_security_group_ids) : toset([])

  security_group_id            = aws_security_group.endpoints[0].id
  description                  = "HTTPS from another workload in this VPC"
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  referenced_security_group_id = each.value
}
