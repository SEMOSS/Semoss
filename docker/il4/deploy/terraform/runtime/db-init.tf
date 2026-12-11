###############################################################################
# db-init.tf — creates the eight system databases and the semoss_app role that
# owns them. A VPC-attached Lambda (python source committed under lambda/, zipped
# here by the archive provider; no zip is committed) connects to RDS as the
# RDS-managed master user over verified TLS, once per change of its trigger input.
# The application only ever gets the semoss_app credential.
###############################################################################

data "archive_file" "db_init" {
  type        = "zip"
  source_dir  = "${path.module}/lambda"
  output_path = "${path.module}/.build/db_init_lambda.zip"
  excludes    = ["__pycache__", "**/__pycache__", "**/*.pyc"]
}

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "db_init" {
  name               = "${var.name_prefix}-db-init"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_iam_role_policy_attachment" "db_init" {
  for_each = toset(["AWSLambdaBasicExecutionRole", "AWSLambdaVPCAccessExecutionRole"])

  role       = aws_iam_role.db_init.name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/${each.value}"
}

data "aws_iam_policy_document" "db_init" {
  statement {
    sid     = "ReadDbSecrets"
    effect  = "Allow"
    actions = ["secretsmanager:GetSecretValue"]
    resources = [
      aws_db_instance.this.master_user_secret[0].secret_arn,
      aws_secretsmanager_secret.semoss_app_db.arn,
    ]
  }

  statement {
    sid       = "DecryptDbSecrets"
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

resource "aws_iam_role_policy" "db_init" {
  name   = "DbInit"
  role   = aws_iam_role.db_init.id
  policy = data.aws_iam_policy_document.db_init.json
}

resource "aws_cloudwatch_log_group" "db_init" {
  name              = local.log_group_names.db_init
  retention_in_days = var.log_retention_days
  kms_key_id        = local.kms_key_arn

  depends_on = [aws_kms_key.this]
}

resource "aws_lambda_function" "db_init" {
  function_name = "${var.name_prefix}-db-init"
  role          = aws_iam_role.db_init.arn
  handler       = "db_init.handler"
  runtime       = "python3.13"
  timeout       = 120
  memory_size   = 256

  filename         = data.archive_file.db_init.output_path
  source_code_hash = data.archive_file.db_init.output_base64sha256

  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.db_init.id]
  }

  environment {
    variables = {
      DB_SECRET_ARN         = aws_db_instance.this.master_user_secret[0].secret_arn
      APP_DB_SECRET_ARN     = aws_secretsmanager_secret.semoss_app_db.arn
      DB_HOST               = aws_db_instance.this.address
      DB_PORT               = tostring(aws_db_instance.this.port)
      DEFAULT_DB            = local.db_default_name
      DB_NAMES              = join(",", [for k in sort(keys(local.system_databases)) : local.system_databases[k].database])
      AWS_USE_FIPS_ENDPOINT = "true"
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.db_init,
    aws_iam_role_policy.db_init,
    aws_iam_role_policy_attachment.db_init,
  ]
}

# Runs once the instance is up and again whenever the trigger changes (a new
# instance, a rotated application password, a changed database list). The Lambda
# is idempotent: it creates what is missing and re-asserts ownership.
resource "aws_lambda_invocation" "db_init" {
  function_name = aws_lambda_function.db_init.function_name

  input = jsonencode({
    trigger = sha256(join(",", [
      aws_db_instance.this.id,
      aws_secretsmanager_secret_version.semoss_app_db.version_id,
      join(",", [for k in sort(keys(local.system_databases)) : local.system_databases[k].database]),
      data.archive_file.db_init.output_base64sha256,
    ]))
  })

  depends_on = [
    aws_vpc_security_group_ingress_rule.rds_from_db_init,
    aws_vpc_security_group_egress_rule.db_init_to_rds,
    aws_vpc_security_group_egress_rule.https_to_endpoints,
    aws_vpc_security_group_egress_rule.https_to_cidr,
    aws_vpc_endpoint.interface,
  ]
}
