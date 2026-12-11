###############################################################################
# zookeeper.tf — ZooKeeper for SEMOSS cluster mode (SEMOSS_IS_CLUSTER_ZK): the
# tasks use it to tell each other that a project, engine or user changed.
#
# Design: ONE ECS service per node, each with its own task definition (so it can
# carry its own ZOO_MY_ID) and its own Cloud Map service, giving every node a
# stable DNS name that survives task replacement:
#
#   zookeeper-1.<domain>   server id 1
#   zookeeper-2.<domain>   server id 2      (zookeeper_node_count = 3 only)
#   zookeeper-3.<domain>   server id 3      (zookeeper_node_count = 3 only)
#
# SEMOSS gets the comma-separated list of every node in ZK_SERVER and ZK (a
# ZooKeeper client connect string), so it survives the loss of one node of three.
#
#   1 node   standalone ZooKeeper. A single point of failure: trials only.
#   3 nodes  a quorum ensemble; tolerates losing one node. Production setting.
#            Each node lists its OWN entry as 0.0.0.0, the other two by DNS name,
#            so it can bind its election port before Cloud Map has published its
#            own record. Nodes are spread across the private subnets.
#
# Image: var.zookeeper_image_uri, an approved and scanned image in the site's ECR.
# Data (/data) is the task's ephemeral disk: a replaced node rejoins empty and
# re-syncs from the others, so replace ONE node at a time and never two at once.
# The ensemble has no authentication; it is protected by its security group
# (2181 only from the SEMOSS tasks, 2888/3888 only between the nodes).
###############################################################################

locals {
  sd_domain = coalesce(var.service_discovery_domain, "${var.name_prefix}.local")

  zk_nodes = {
    for i in range(var.zookeeper_node_count) : tostring(i + 1) => {
      id     = i + 1
      name   = "zookeeper-${i + 1}"
      fqdn   = "zookeeper-${i + 1}.${local.sd_domain}"
      subnet = var.private_subnet_ids[i % length(var.private_subnet_ids)]
    }
  }

  # What SEMOSS connects to: every node, client port 2181.
  zk_connect_string = join(",", [for k in sort(keys(local.zk_nodes)) : "${local.zk_nodes[k].fqdn}:2181"])
}

resource "aws_service_discovery_private_dns_namespace" "this" {
  name        = local.sd_domain
  description = "${var.name_prefix} SEMOSS internal service discovery"
  vpc         = var.vpc_id
}

resource "aws_service_discovery_service" "zookeeper" {
  for_each = local.zk_nodes

  name = each.value.name

  dns_config {
    namespace_id   = aws_service_discovery_private_dns_namespace.this.id
    routing_policy = "MULTIVALUE"

    dns_records {
      type = "A"
      ttl  = 10
    }
  }

  health_check_custom_config {}

  # The API returns an empty custom health check as absent, so without this
  # every plan proposes to replace the service (and with it the DNS records
  # the ZooKeeper ensemble resolves).
  lifecycle {
    ignore_changes = [health_check_custom_config]
  }
}

resource "aws_cloudwatch_log_group" "zookeeper" {
  name              = local.log_group_names.zookeeper
  retention_in_days = var.log_retention_days
  kms_key_id        = local.kms_key_arn

  depends_on = [aws_kms_key.this]
}

resource "aws_ecs_task_definition" "zookeeper" {
  for_each = local.zk_nodes

  family                   = "${var.name_prefix}-zookeeper-${each.value.id}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.zookeeper_cpu
  memory                   = var.zookeeper_memory
  execution_role_arn       = aws_iam_role.zookeeper_execution.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  container_definitions = jsonencode([
    {
      name      = "zookeeper"
      image     = var.zookeeper_image_uri
      essential = true

      portMappings = [
        { containerPort = 2181, protocol = "tcp" },
      ]

      environment = [for k in sort(keys(local.zk_env[each.key])) : { name = k, value = local.zk_env[each.key][k] }]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.zookeeper.name
          "awslogs-region"        = var.region
          "awslogs-stream-prefix" = "zookeeper-${each.value.id}"
        }
      }
    }
  ])
}

locals {
  zk_env = {
    for k, n in local.zk_nodes : k => merge(
      {
        ZOO_MY_ID                  = tostring(n.id)
        ZOO_4LW_COMMANDS_WHITELIST = "ruok,srvr"
        ZOO_ADMINSERVER_ENABLED    = "false"
        ZOO_STANDALONE_ENABLED     = var.zookeeper_node_count == 1 ? "true" : "false"
        JVMFLAGS                   = "-Xmx512m"
      },
      var.zookeeper_node_count == 1 ? {} : {
        ZOO_SERVERS = join(" ", [
          for m in values(local.zk_nodes) : "server.${m.id}=${m.id == n.id ? "0.0.0.0" : m.fqdn}:2888:3888;2181"
        ])
      },
    )
  }
}

resource "aws_ecs_service" "zookeeper" {
  for_each = local.zk_nodes

  name            = "${var.name_prefix}-zookeeper-${each.value.id}"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.zookeeper[each.key].arn
  desired_count   = 1
  launch_type     = "FARGATE"

  # One task per node, replaced in place (stop, then start): a second copy of the
  # same server id must never run next to the first.
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  enable_ecs_managed_tags = true
  propagate_tags          = "SERVICE"

  network_configuration {
    subnets          = [each.value.subnet]
    security_groups  = [aws_security_group.zookeeper.id]
    assign_public_ip = false
  }

  service_registries {
    registry_arn = aws_service_discovery_service.zookeeper[each.key].arn
  }

  depends_on = [
    aws_iam_role_policy_attachment.zookeeper_execution_managed,
    aws_vpc_security_group_egress_rule.https_to_endpoints,
    aws_vpc_security_group_egress_rule.https_to_s3,
    aws_vpc_security_group_egress_rule.https_to_cidr,
    aws_vpc_endpoint.interface,
    aws_vpc_endpoint.s3,
  ]
}
