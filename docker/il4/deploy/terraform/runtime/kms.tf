###############################################################################
# kms.tf — ONE customer-managed key for every encrypted thing this module
# creates: CloudWatch log groups, Secrets Manager secrets (including the
# RDS-managed master secret), the S3 data bucket (when s3_sse_kms), and RDS
# storage. One key keeps the key policy reviewable; split it per concern if
# your key-management policy requires that.
#
# Pass kms_key_arn to use a key you already manage instead. Its policy must:
#   * delegate to IAM (the usual "Enable IAM User Permissions" statement for the
#     account root), because the roles this module creates are granted kms:*
#     actions through IAM identity policies, and
#   * allow logs.<region>.amazonaws.com to use the key for the log groups listed
#     in local.log_group_arns (the second statement below).
###############################################################################

locals {
  create_kms_key = var.kms_key_arn == null
  kms_key_arn    = local.create_kms_key ? aws_kms_key.this[0].arn : var.kms_key_arn

  # Every log group the module creates (names are fixed here so the key policy can
  # scope the CloudWatch Logs grant to them).
  log_group_names = {
    semoss    = "/ecs/${var.name_prefix}-semoss"
    zookeeper = "/ecs/${var.name_prefix}-zookeeper"
    db_init   = "/aws/lambda/${var.name_prefix}-db-init"
    rds_pg    = "/aws/rds/instance/${var.name_prefix}-postgres/postgresql"
    rds_up    = "/aws/rds/instance/${var.name_prefix}-postgres/upgrade"
  }
  log_group_arns = [for n in values(local.log_group_names) : "arn:${local.partition}:logs:${var.region}:${local.account_id}:log-group:${n}"]
}

data "aws_iam_policy_document" "kms" {
  count = local.create_kms_key ? 1 : 0

  statement {
    sid       = "EnableIamUserPermissions"
    effect    = "Allow"
    actions   = ["kms:*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["arn:${local.partition}:iam::${local.account_id}:root"]
    }
  }

  statement {
    sid    = "AllowCloudWatchLogs"
    effect = "Allow"
    actions = [
      "kms:Encrypt*",
      "kms:Decrypt*",
      "kms:ReEncrypt*",
      "kms:GenerateDataKey*",
      "kms:Describe*",
    ]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["logs.${var.region}.amazonaws.com"]
    }
    condition {
      test     = "ArnLike"
      variable = "kms:EncryptionContext:aws:logs:arn"
      values   = local.log_group_arns
    }
  }
}

resource "aws_kms_key" "this" {
  count = local.create_kms_key ? 1 : 0

  description             = "${var.name_prefix} SEMOSS: logs, secrets, S3, RDS"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = data.aws_iam_policy_document.kms[0].json
}

resource "aws_kms_alias" "this" {
  count = local.create_kms_key ? 1 : 0

  name          = "alias/${var.name_prefix}-semoss"
  target_key_id = aws_kms_key.this[0].key_id
}
