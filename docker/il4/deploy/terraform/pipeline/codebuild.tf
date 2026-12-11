locals {
  partition      = data.aws_partition.current.partition
  account_id     = data.aws_caller_identity.current.account_id
  project_name   = "${var.name_prefix}-semoss-il4-image-build"
  log_group_name = "/aws/codebuild/${local.project_name}"

  kms_key_arn        = coalesce(var.kms_key_arn, one(aws_kms_key.pipeline[*].arn))
  security_group_ids = concat(var.security_group_ids, aws_security_group.build[*].id)
}

resource "aws_cloudwatch_log_group" "codebuild" {
  name              = local.log_group_name
  retention_in_days = var.log_retention_days
  kms_key_id        = local.kms_key_arn
}

# Optional. No inbound rules. HTTPS (and HTTP, for package mirrors that redirect) outbound; tighten once the first
# build shows what it really uses. DNS to the VPC resolver is not subject to security groups.
resource "aws_security_group" "build" {
  count = var.create_security_group ? 1 : 0

  name        = "${var.name_prefix}-semoss-il4-image-build"
  description = "SEMOSS IL4 image build: outbound only"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_egress_rule" "https" {
  count = var.create_security_group ? 1 : 0

  security_group_id = aws_security_group.build[0].id
  description       = "HTTPS to GitHub, Maven Central, Iron Bank, package sources, AWS APIs"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "http" {
  count = var.create_security_group ? 1 : 0

  security_group_id = aws_security_group.build[0].id
  description       = "HTTP for package mirrors"
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_codebuild_project" "semoss_il4_image" {
  name                   = local.project_name
  description            = "Builds the SEMOSS IL4 container image from docker/il4 (same steps as .github/workflows/il4-container.yml) and pushes it to ECR"
  service_role           = aws_iam_role.codebuild.arn
  build_timeout          = var.build_timeout_minutes
  concurrent_build_limit = 1 # one build per address in the subnets, and the ECR tag is immutable

  artifacts {
    type = "NO_ARTIFACTS" # the pushed image is the output
  }

  # No cache: the GitHub workflow builds on an ephemeral runner, and stage 2 uses --no-cache.
  cache {
    type = "NO_CACHE"
  }

  environment {
    compute_type                = var.compute_type
    image                       = var.build_image
    type                        = "LINUX_CONTAINER"
    image_pull_credentials_type = "CODEBUILD"
    privileged_mode             = true # nested Docker daemon for buildx

    environment_variable {
      name  = "ECR_REPO_URI"
      value = aws_ecr_repository.semoss_il4.repository_url
    }

    environment_variable {
      name  = "MONOLITH_REPO_URL"
      value = var.monolith_repo_url
    }

    environment_variable {
      name  = "IMAGE_REPORTS"
      value = var.enable_image_reports ? "true" : "false"
    }

    dynamic "environment_variable" {
      for_each = var.image_reports_bucket == null ? [] : [var.image_reports_bucket]

      content {
        name  = "IMAGE_REPORTS_S3_URI"
        value = "s3://${environment_variable.value}/il4-image-reports"
      }
    }

    environment_variable {
      name  = "IRONBANK_USERNAME"
      type  = "SECRETS_MANAGER"
      value = "${aws_secretsmanager_secret.ironbank.arn}:Username"
    }

    environment_variable {
      name  = "IRONBANK_PASSWORD"
      type  = "SECRETS_MANAGER"
      value = "${aws_secretsmanager_secret.ironbank.arn}:Password"
    }
  }

  source {
    type                = "GITHUB"
    location            = var.source_repo_url
    git_clone_depth     = var.git_clone_depth
    buildspec           = var.buildspec_path
    report_build_status = false
  }

  source_version = var.source_version

  vpc_config {
    vpc_id             = var.vpc_id
    subnets            = var.subnet_ids
    security_group_ids = local.security_group_ids
  }

  logs_config {
    cloudwatch_logs {
      status     = "ENABLED"
      group_name = aws_cloudwatch_log_group.codebuild.name
    }
  }

  # The role's policy (network interface permissions in particular) must exist before CodeBuild validates the VPC.
  depends_on = [aws_iam_role_policy.codebuild]

  lifecycle {
    precondition {
      condition     = length(local.security_group_ids) > 0
      error_message = "Set security_group_ids, or set create_security_group = true."
    }
  }
}
