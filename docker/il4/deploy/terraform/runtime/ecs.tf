###############################################################################
# ecs.tf — Fargate cluster, task definition and service for the SEMOSS image.
#
# Storage is S3 (s3.tf), not a shared file system: nothing the task writes to its
# own disk has to survive it. Records live in PostgreSQL, app files in the bucket,
# the TLS and CAC material in Secrets Manager.
#
# Task layout (one task = these containers on one ENI):
#
#   tls-init          (essential=false) writes the four TLS/CAC secrets to the shared
#                     scratch volume /run/secrets, owned by uid 10001, mode 600.
#                     ECS `secrets` can only inject environment variables, not files.
#   prepare-volumes   (only with readonly_root_filesystem) root init step that gives
#                     the scratch volumes to uid 10001 and seeds /opt/semosshome
#                     from the image payload.
#   semoss            (essential) Tomcat on 8443 as 10001:10001. Starts only after the
#                     init containers exited 0.
###############################################################################

resource "aws_ecs_cluster" "this" {
  name = "${var.name_prefix}-cluster"

  setting {
    name  = "containerInsights"
    value = var.container_insights
  }
}

resource "aws_cloudwatch_log_group" "semoss" {
  name              = local.log_group_names.semoss
  retention_in_days = var.log_retention_days
  kms_key_id        = local.kms_key_arn

  depends_on = [aws_kms_key.this]
}

###############################################################################
# Environment contract of the image (entrypoint.sh, render_system_smss.py,
# render_bedrock_models.py, seed_platform_projects.py, seed_engine_tags.py,
# session_store.py). A database that is only partly configured stops the container.
###############################################################################

locals {
  db_hostport = "${aws_db_instance.this.address}:${aws_db_instance.this.port}"

  # sslmode=verify-full checks the chain and host name against the GovCloud RDS roots
  # baked into the image's truststore (DefaultJavaSSLFactory).
  db_url_params = "currentSchema=public&sslmode=verify-full&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory&connectTimeout=10&socketTimeout=120"

  # CUSTOM_<P>_{DRIVER,RDBMS_TYPE,SCHEMA,DATABASE,CONNECTION_URL} for the eight
  # system databases (+ the feature flag each optional one wants). USERNAME and
  # PASSWORD come from Secrets Manager (local.semoss_secrets).
  system_db_env = merge([
    for p, d in local.system_databases : merge(
      {
        "CUSTOM_${p}_DRIVER"         = "org.postgresql.Driver"
        "CUSTOM_${p}_RDBMS_TYPE"     = "POSTGRES"
        "CUSTOM_${p}_SCHEMA"         = "public"
        "CUSTOM_${p}_DATABASE"       = d.database
        "CUSTOM_${p}_CONNECTION_URL" = "jdbc:postgresql://${local.db_hostport}/${d.database}?${local.db_url_params}"
      },
      d.flag == null ? {} : { (d.flag) = "true" },
    )
  ]...)

  # Shared login sessions (SESSION_STORE=jdbc): a table in the security database.
  session_env = var.session_store == "jdbc" ? {
    SESSION_STORE     = "jdbc"
    SESSION_STORE_URL = "jdbc:postgresql://${local.db_hostport}/${local.system_databases["SECURITY"].database}?sslmode=verify-full&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory"
  } : { SESSION_STORE = "memory" }

  # Module-owned values win over extra_environment.
  semoss_env = merge(
    var.extra_environment,
    local.system_db_env,
    local.session_env,
    {
      SECURITY_ON                    = "true"
      ENABLE_NATIVE                  = "true"
      ENABLE_NATIVE_REGISTRATION     = tostring(var.enable_native_registration)
      SEMOSS_CAC_ACCESS_KEYS_ALLOWED = tostring(var.cac_access_keys_allowed)
      SEMOSS_REQUIRE_POSTGRES        = "true" # refuse to start rather than silently use throwaway H2 storage
      CAC_PIV_REQUIRED               = tostring(var.cac_piv_required)
      CAC_PIV_CLIENT_AUTH            = "true" # the connector requests a client certificate; trust store mounted from the CAC secrets

      AWS_USE_FIPS_ENDPOINT = "true"
      AWS_REGION            = var.region
      AWS_DEFAULT_REGION    = var.region
      BEDROCK_REGION        = local.bedrock_region
      BEDROCK_MODELS        = local.bedrock_models_json # see bedrock.tf
      FE_ROUTE              = var.fe_route

      # Object storage and cluster mode (s3.tf, zookeeper.tf)
      SEMOSS_STORAGE_PROVIDER = "AWS"
      S3_BUCKET               = aws_s3_bucket.data.bucket
      S3_REGION               = var.region
      SEMOSS_IS_CLUSTER       = "true"
      SEMOSS_IS_CLUSTER_ZK    = "true"
      ZK_SERVER               = local.zk_connect_string
      ZK                      = local.zk_connect_string
    },
    local.engine_tags_json == "" ? {} : { SEMOSS_ENGINE_TAGS = local.engine_tags_json },
  )

  semoss_environment = [for k in sort(keys(local.semoss_env)) : { name = k, value = local.semoss_env[k] }]

  # Credentials never appear in the task definition: ECS resolves "<secret>:<json key>::".
  semoss_secrets = concat(
    flatten([
      for p in sort(keys(local.system_databases)) : [
        { name = "CUSTOM_${p}_USERNAME", valueFrom = "${aws_secretsmanager_secret.semoss_app_db.arn}:username::" },
        { name = "CUSTOM_${p}_PASSWORD", valueFrom = "${aws_secretsmanager_secret.semoss_app_db.arn}:password::" },
      ]
    ]),
    var.session_store == "jdbc" ? [
      { name = "SESSION_STORE_USER", valueFrom = "${aws_secretsmanager_secret.semoss_app_db.arn}:username::" },
      { name = "SESSION_STORE_PASSWORD", valueFrom = "${aws_secretsmanager_secret.semoss_app_db.arn}:password::" },
    ] : [],
  )
}

###############################################################################
# tls-init
###############################################################################

locals {
  tls_init_uses_app_image = var.tls_init_image_uri == null
  tls_init_image          = coalesce(var.tls_init_image_uri, var.image_uri)

  # Default: the app image's own Python (boto3) - nothing extra to mirror. Binary
  # secrets are written byte for byte, strings as UTF-8; files are created 0600 and
  # handed to uid 10001, the image's runtime user.
  tls_init_python = <<-PY
    import os
    import boto3
    client = boto3.client("secretsmanager")
    for env, name, binary in (
        ("TLS_KEYSTORE_SECRET_ARN", "server.bcfks", True),
        ("TLS_PASSWORD_SECRET_ARN", "server.password", False),
        ("CAC_TRUSTSTORE_SECRET_ARN", "cac-truststore.bcfks", True),
        ("CAC_TRUSTSTORE_PASSWORD_SECRET_ARN", "cac-truststore.password", False),
    ):
        value = client.get_secret_value(SecretId=os.environ[env])
        data = value["SecretBinary"] if binary else value["SecretString"].encode()
        path = "/run/secrets/" + name
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.chown(path, 10001, 10001)
        print("wrote", path, len(data), "bytes")
  PY

  # Alternative when tls_init_image_uri is an AWS CLI v2 image.
  tls_init_shell = <<-SH
    set -e
    aws secretsmanager get-secret-value --secret-id "$TLS_KEYSTORE_SECRET_ARN" --query SecretBinary --output text | base64 -d > /run/secrets/server.bcfks
    aws secretsmanager get-secret-value --secret-id "$TLS_PASSWORD_SECRET_ARN" --query SecretString --output text > /run/secrets/server.password
    aws secretsmanager get-secret-value --secret-id "$CAC_TRUSTSTORE_SECRET_ARN" --query SecretBinary --output text | base64 -d > /run/secrets/cac-truststore.bcfks
    aws secretsmanager get-secret-value --secret-id "$CAC_TRUSTSTORE_PASSWORD_SECRET_ARN" --query SecretString --output text > /run/secrets/cac-truststore.password
    chown 10001:10001 /run/secrets/server.bcfks /run/secrets/server.password /run/secrets/cac-truststore.bcfks /run/secrets/cac-truststore.password
    chmod 600 /run/secrets/server.bcfks /run/secrets/server.password /run/secrets/cac-truststore.bcfks /run/secrets/cac-truststore.password
  SH

  tls_init_container = {
    name      = "tls-init"
    image     = local.tls_init_image
    essential = false
    user      = "0" # must chown the files to 10001
    mountPoints = [
      { sourceVolume = "tls-secrets", containerPath = "/run/secrets" },
    ]
    environment = [
      { name = "TLS_KEYSTORE_SECRET_ARN", value = aws_secretsmanager_secret.tls["tls_keystore"].arn },
      { name = "TLS_PASSWORD_SECRET_ARN", value = aws_secretsmanager_secret.tls["tls_keystore_password"].arn },
      { name = "CAC_TRUSTSTORE_SECRET_ARN", value = aws_secretsmanager_secret.tls["cac_truststore"].arn },
      { name = "CAC_TRUSTSTORE_PASSWORD_SECRET_ARN", value = aws_secretsmanager_secret.tls["cac_truststore_password"].arn },
      { name = "AWS_REGION", value = var.region },
      { name = "AWS_DEFAULT_REGION", value = var.region },
      { name = "AWS_USE_FIPS_ENDPOINT", value = "true" },
      { name = "PYTHONDONTWRITEBYTECODE", value = "1" },
    ]
    entryPoint             = local.tls_init_uses_app_image ? ["/opt/semoss-python/bin/python", "-I", "-c"] : ["/bin/sh", "-c"]
    command                = [local.tls_init_uses_app_image ? local.tls_init_python : local.tls_init_shell]
    readonlyRootFilesystem = local.tls_init_uses_app_image # writes only into the mounted volume
    logConfiguration       = local.log_configuration_tls_init
  }
}

###############################################################################
# Read-only root filesystem support (readonly_root_filesystem = true)
#
# Fargate has no tmpfs, so the paths the image needs writable (README: /tmp,
# Tomcat temp/work/logs, the SEMOSS home, public_home) become task-scoped scratch
# volumes. A fresh volume is owned by root and empty, so prepare-volumes (root)
# hands each to 10001:10001 and copies the image's home payload into the home volume.
###############################################################################

locals {
  writable_volumes = var.readonly_root_filesystem ? {
    "semosshome"  = "/opt/semosshome"
    "public-home" = "/opt/tomcat/webapps/Monolith/public_home"
    "tmp"         = "/tmp"
    "tomcat-temp" = "/opt/tomcat/temp"
    "tomcat-work" = "/opt/tomcat/work"
    "tomcat-logs" = "/opt/tomcat/logs"
  } : {}

  prepare_volumes_script = <<-SH
    set -eu
    cp -a /opt/semosshome/. /mnt/semosshome/
    chown 10001:10001 ${join(" ", [for v in sort(keys(local.writable_volumes)) : "/mnt/${v}"])}
    chmod 1777 /mnt/tmp
  SH

  prepare_volumes_container = {
    name      = "prepare-volumes"
    image     = var.image_uri
    essential = false
    user      = "0"
    mountPoints = [
      for v in sort(keys(local.writable_volumes)) : { sourceVolume = v, containerPath = "/mnt/${v}" }
    ]
    entryPoint       = ["/bin/sh", "-c"]
    command          = [local.prepare_volumes_script]
    logConfiguration = local.log_configuration_prepare
  }
}

###############################################################################
# Task definition
###############################################################################

locals {
  log_configuration_tls_init = {
    logDriver = "awslogs"
    options = {
      "awslogs-group"         = aws_cloudwatch_log_group.semoss.name
      "awslogs-region"        = var.region
      "awslogs-stream-prefix" = "tls-init"
    }
  }
  log_configuration_prepare = {
    logDriver = "awslogs"
    options = {
      "awslogs-group"         = aws_cloudwatch_log_group.semoss.name
      "awslogs-region"        = var.region
      "awslogs-stream-prefix" = "prepare-volumes"
    }
  }
  log_configuration_semoss = {
    logDriver = "awslogs"
    options = {
      "awslogs-group"         = aws_cloudwatch_log_group.semoss.name
      "awslogs-region"        = var.region
      "awslogs-stream-prefix" = "semoss"
    }
  }

  semoss_container = {
    name         = "semoss"
    image        = var.image_uri
    essential    = true
    user         = "10001:10001"                                                 # the image's own runtime user
    portMappings = [{ containerPort = 8443, hostPort = 8443, protocol = "tcp" }] # hostPort = containerPort on awsvpc; ECS returns it, so state it

    dependsOn = concat(
      [{ containerName = "tls-init", condition = "SUCCESS" }],
      var.readonly_root_filesystem ? [{ containerName = "prepare-volumes", condition = "SUCCESS" }] : [],
    )

    mountPoints = concat(
      [{ sourceVolume = "tls-secrets", containerPath = "/run/secrets", readOnly = true }],
      [for v in sort(keys(local.writable_volumes)) : { sourceVolume = v, containerPath = local.writable_volumes[v] }],
    )

    environment = local.semoss_environment
    secrets     = local.semoss_secrets

    readonlyRootFilesystem = var.readonly_root_filesystem
    linuxParameters = {
      capabilities = { add = [], drop = ["ALL"] } # Tomcat listens on 8443; it needs no capability
    }
    ulimits = [
      { name = "nofile", softLimit = 65535, hardLimit = 65535 },
    ]
    stopTimeout      = var.stop_timeout_seconds
    logConfiguration = local.log_configuration_semoss
  }

  # ECS returns these fields (empty) for every container. Stating them keeps
  # the rendered JSON identical to what the API stores, so a plan with no
  # changes stays empty instead of replacing the task definition each run.
  ecs_container_api_defaults = {
    portMappings   = []
    systemControls = []
    volumesFrom    = []
  }

  semoss_container_definitions = [
    for c in concat(
      [local.tls_init_container],
      var.readonly_root_filesystem ? [local.prepare_volumes_container] : [],
      [local.semoss_container],
    ) : merge(local.ecs_container_api_defaults, c)
  ]
}

resource "aws_ecs_task_definition" "semoss" {
  family                   = "${var.name_prefix}-semoss"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.task_cpu
  memory                   = var.task_memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64" # the image is built for linux/amd64
  }

  ephemeral_storage {
    size_in_gib = var.ephemeral_storage_gib
  }

  # Shared by tls-init (writes) and semoss (reads, read-only).
  volume {
    name                = "tls-secrets"
    configure_at_launch = false
  }

  dynamic "volume" {
    for_each = local.writable_volumes
    content {
      name = volume.key
    }
  }

  container_definitions = jsonencode(local.semoss_container_definitions)
}

resource "aws_ecs_service" "semoss" {
  name             = "${var.name_prefix}-semoss"
  cluster          = aws_ecs_cluster.this.id
  task_definition  = aws_ecs_task_definition.semoss.arn
  desired_count    = var.desired_count
  launch_type      = "FARGATE"
  platform_version = "LATEST"

  health_check_grace_period_seconds  = var.health_check_grace_period_seconds
  deployment_minimum_healthy_percent = var.deployment_minimum_healthy_percent
  deployment_maximum_percent         = var.deployment_maximum_percent

  # A task definition that cannot start (bad image, empty secrets, unreachable
  # database) must not be retried forever: the deployment fails and, when a previous
  # one was healthy, rolls back to it.
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  enable_execute_command  = var.enable_execute_command
  enable_ecs_managed_tags = true
  propagate_tags          = "SERVICE"
  wait_for_steady_state   = var.wait_for_steady_state

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.task.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.semoss.arn
    container_name   = "semoss"
    container_port   = 8443
  }

  depends_on = [
    aws_lambda_invocation.db_init, # the databases and the semoss_app role exist
    aws_lb_listener.semoss,
    aws_iam_role_policy_attachment.execution_managed,
    aws_iam_role_policy.execution,
    aws_iam_role_policy.task_s3,
    aws_iam_role_policy.task_tls_read,
    aws_iam_role_policy.task_bedrock,
    aws_service_discovery_service.zookeeper,
    aws_ecs_service.zookeeper,
    aws_vpc_security_group_ingress_rule.rds_from_task,
    aws_vpc_security_group_egress_rule.task_to_rds,
    aws_vpc_security_group_egress_rule.task_to_zookeeper,
    aws_vpc_security_group_egress_rule.https_to_endpoints,
    aws_vpc_security_group_egress_rule.https_to_s3,
    aws_vpc_security_group_egress_rule.https_to_cidr,
    aws_vpc_endpoint.interface,
    aws_vpc_endpoint.s3,
  ]

  lifecycle {
    precondition {
      condition     = !(var.readonly_root_filesystem && var.enable_execute_command)
      error_message = "readonly_root_filesystem and enable_execute_command cannot both be true: the ECS Exec agent needs a writable root filesystem and stops (observed in a clean-room run). Choose one; for a production task keep the read-only root and leave Exec off."
    }
  }
}
