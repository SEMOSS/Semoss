###############################################################################
# rds.tf — PostgreSQL for the eight SEMOSS system databases. Encrypted, private,
# TLS required (rds.force_ssl=1; the application connects with sslmode=verify-full
# against the GovCloud RDS roots baked into the image). The master password is
# RDS-managed in Secrets Manager, so it never passes through Terraform or state.
###############################################################################

locals {
  db_master_username = "semoss_master"
  db_app_username    = "semoss_app"
  db_default_name    = "postgres"
  db_major           = split(".", var.db_engine_version)[0]

  # The eight system databases, keyed by the <P> in the CUSTOM_<P>_* environment
  # variables the image's render_system_smss.py reads. `flag` is the optional
  # feature switch SEMOSS wants set when that database is in use.
  system_databases = {
    SECURITY             = { database = "security", flag = null }
    LM                   = { database = "localmaster", flag = null }
    SCHEDULER            = { database = "scheduler", flag = null }
    THEMES               = { database = "themes", flag = null }
    USER_TRACKING        = { database = "user_tracking", flag = "USER_TRACKING_ENABLED" }
    MODEL_INFERENCE_LOGS = { database = "model_logs", flag = "MODEL_INFERENCE_LOGS_ENABLED" }
    PROMPT               = { database = "prompt_hub", flag = "PROMPT_DB_ENABLED" }
    AUDITLOGS            = { database = "audit_logs", flag = "AUDIT_LOGS_DATABASE_ENABLED" }
  }
}

resource "aws_db_subnet_group" "this" {
  name       = "${var.name_prefix}-db"
  subnet_ids = var.private_subnet_ids
}

resource "aws_db_parameter_group" "this" {
  name   = "${var.name_prefix}-postgres${local.db_major}"
  family = "postgres${local.db_major}"

  parameter {
    name         = "rds.force_ssl"
    value        = "1"
    apply_method = "pending-reboot" # what RDS reports back; "immediate" would show as a change on every plan
  }
}

# Created here (not by RDS) so the exported logs are encrypted and have a retention.
resource "aws_cloudwatch_log_group" "rds" {
  for_each = { postgresql = local.log_group_names.rds_pg, upgrade = local.log_group_names.rds_up }

  name              = each.value
  retention_in_days = var.log_retention_days
  kms_key_id        = local.kms_key_arn

  depends_on = [aws_kms_key.this]
}

resource "aws_db_instance" "this" {
  identifier     = "${var.name_prefix}-postgres"
  engine         = "postgres"
  engine_version = var.db_engine_version
  instance_class = var.db_instance_class

  allocated_storage     = var.db_allocated_storage_gb
  max_allocated_storage = var.db_max_allocated_storage_gb == 0 ? null : var.db_max_allocated_storage_gb
  storage_type          = "gp3"
  storage_encrypted     = true
  kms_key_id            = local.kms_key_arn

  db_name                       = local.db_default_name
  username                      = local.db_master_username
  manage_master_user_password   = true
  master_user_secret_kms_key_id = local.kms_key_arn

  db_subnet_group_name   = aws_db_subnet_group.this.name
  vpc_security_group_ids = [aws_security_group.rds.id]
  parameter_group_name   = aws_db_parameter_group.this.name
  publicly_accessible    = false
  ca_cert_identifier     = var.db_ca_cert_identifier
  multi_az               = var.db_multi_az

  backup_retention_period    = var.db_backup_retention_days
  copy_tags_to_snapshot      = true
  auto_minor_version_upgrade = true
  apply_immediately          = var.db_apply_immediately

  deletion_protection       = var.db_deletion_protection
  skip_final_snapshot       = var.db_skip_final_snapshot
  final_snapshot_identifier = var.db_skip_final_snapshot ? null : "${var.name_prefix}-postgres-final"

  enabled_cloudwatch_logs_exports = ["postgresql", "upgrade"]

  depends_on = [aws_cloudwatch_log_group.rds]
}
