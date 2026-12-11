# One key encrypts the build logs, the ECR repository and the Iron Bank secret. Skipped when var.kms_key_arn is given.
#
# CloudWatch Logs is the only service that needs its own key-policy statement (its principal is not covered by IAM
# delegation to the account root). ECR and Secrets Manager act with the calling role's permissions (iam.tf), and there
# is no S3 use of the key, so no statements are needed for them.

data "aws_iam_policy_document" "pipeline_kms" {
  count = var.kms_key_arn == null ? 1 : 0

  statement {
    sid       = "EnableIamPolicies"
    effect    = "Allow"
    actions   = ["kms:*"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:${local.partition}:iam::${local.account_id}:root"]
    }
  }

  statement {
    sid    = "AllowCloudWatchLogsForThisLogGroup"
    effect = "Allow"
    actions = [
      "kms:Encrypt",
      "kms:Decrypt",
      "kms:ReEncrypt*",
      "kms:GenerateDataKey*",
      "kms:DescribeKey",
    ]
    resources = ["*"]

    principals {
      type        = "Service"
      identifiers = ["logs.${var.region}.amazonaws.com"]
    }

    condition {
      test     = "ArnEquals"
      variable = "kms:EncryptionContext:aws:logs:arn"
      values   = ["arn:${local.partition}:logs:${var.region}:${local.account_id}:log-group:${local.log_group_name}"]
    }
  }
}

resource "aws_kms_key" "pipeline" {
  count = var.kms_key_arn == null ? 1 : 0

  description             = "${var.name_prefix} SEMOSS IL4 image pipeline: build logs, ECR repository, Iron Bank secret"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  policy                  = data.aws_iam_policy_document.pipeline_kms[0].json
}

resource "aws_kms_alias" "pipeline" {
  count = var.kms_key_arn == null ? 1 : 0

  name          = "alias/${var.name_prefix}-semoss-il4-pipeline"
  target_key_id = aws_kms_key.pipeline[0].key_id
}
