###############################################################################
# iam.tf — three kinds of roles, each with the least it needs.
#
#   execution role   ECS itself: pull the image, write logs, inject the database
#                    credential into the container environment.
#   task role        the running containers (including tls-init): the S3 data
#                    bucket, the four TLS/CAC secrets, the chosen Bedrock models.
#   zookeeper role   execution only (pull image, write logs); ZooKeeper calls no
#                    AWS API, so it has no task role.
###############################################################################

data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

# ---------------------------------------------------------------------------
# SEMOSS execution role
# ---------------------------------------------------------------------------

resource "aws_iam_role" "execution" {
  name               = "${var.name_prefix}-ecs-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

resource "aws_iam_role_policy_attachment" "execution_managed" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "execution" {
  statement {
    sid       = "ReadDatabaseCredential"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.semoss_app_db.arn]
  }

  statement {
    sid       = "DecryptSecrets"
    effect    = "Allow"
    actions   = ["kms:Decrypt"]
    resources = [local.kms_key_arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["secretsmanager.${var.region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "execution" {
  name   = "ReadDatabaseCredential"
  role   = aws_iam_role.execution.id
  policy = data.aws_iam_policy_document.execution.json
}

# ---------------------------------------------------------------------------
# SEMOSS task role
# ---------------------------------------------------------------------------

resource "aws_iam_role" "task" {
  name               = "${var.name_prefix}-ecs-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "task_s3" {
  statement {
    sid    = "ListBucket"
    effect = "Allow"
    actions = [
      "s3:ListBucket",
      "s3:GetBucketLocation",
      # SEMOSS reads an app's version history (ListObjectVersions) and can fetch a
      # specific version (GetObject with a versionId).
      "s3:ListBucketVersions",
    ]
    resources = [aws_s3_bucket.data.arn]
  }

  statement {
    sid    = "ObjectReadWrite"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:GetObjectVersion",
      "s3:PutObject",
      # DeleteObject on a versioned bucket only adds a delete marker; the previous
      # versions stay recoverable until the lifecycle rule expires them.
      # s3:DeleteObjectVersion (permanent removal of a version) is deliberately NOT
      # granted: the application never deletes a specific version.
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.data.arn}/*"]
  }

  dynamic "statement" {
    for_each = var.s3_sse_kms ? [1] : []
    content {
      sid       = "UseBucketKey"
      effect    = "Allow"
      actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
      resources = [local.kms_key_arn]
      condition {
        test     = "StringEquals"
        variable = "kms:ViaService"
        values   = ["s3.${var.region}.amazonaws.com"]
      }
    }
  }
}

resource "aws_iam_role_policy" "task_s3" {
  name   = "S3SemossData"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task_s3.json
}

# tls-init runs as part of the task and reads the four TLS/CAC secrets itself,
# because ECS's native `secrets` can inject environment variables but not files.
data "aws_iam_policy_document" "task_tls_read" {
  statement {
    sid       = "ReadTlsAndCacSecrets"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [for s in aws_secretsmanager_secret.tls : s.arn]
  }

  statement {
    sid       = "DecryptSecrets"
    effect    = "Allow"
    actions   = ["kms:Decrypt"]
    resources = [local.kms_key_arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["secretsmanager.${var.region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "task_tls_read" {
  name   = "TlsInitRead"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task_tls_read.json
}

resource "aws_iam_role_policy" "task_bedrock" {
  name   = "BedrockInvokeSelectedModels"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task_bedrock.json
}

# ECS Exec needs the ssmmessages channel from the TASK role. Only with
# enable_execute_command; the actions do not support resource-level scoping.
data "aws_iam_policy_document" "task_exec" {
  statement {
    sid    = "EcsExecSsmMessages"
    effect = "Allow"
    actions = [
      "ssmmessages:CreateControlChannel",
      "ssmmessages:CreateDataChannel",
      "ssmmessages:OpenControlChannel",
      "ssmmessages:OpenDataChannel",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "task_exec" {
  count = var.enable_execute_command ? 1 : 0

  name   = "EcsExecSsmMessages"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task_exec.json
}

# ---------------------------------------------------------------------------
# ZooKeeper execution role (no secrets, no task role)
# ---------------------------------------------------------------------------

resource "aws_iam_role" "zookeeper_execution" {
  name               = "${var.name_prefix}-zookeeper-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

resource "aws_iam_role_policy_attachment" "zookeeper_execution_managed" {
  role       = aws_iam_role.zookeeper_execution.name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}
