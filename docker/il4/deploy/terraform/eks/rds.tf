###############################################################################
# rds.tf - Aurora PostgreSQL for the eight SEMOSS system databases. Encrypted,
# private, TLS required. The master password is managed by RDS in Secrets Manager
# and never passes through Terraform.
###############################################################################

locals {
  db_master_username = "semoss_master"
  db_app_username    = "semoss_app"
  db_default_name    = "postgres"
  db_major           = split(".", var.db_engine_version)[0]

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
  name       = "${var.name_prefix}-aurora"
  subnet_ids = var.db_subnet_ids
}

resource "aws_rds_cluster_parameter_group" "this" {
  name   = "${var.name_prefix}-aurora-pg${local.db_major}"
  family = "aurora-postgresql${local.db_major}"

  parameter {
    name         = "rds.force_ssl"
    value        = "1"
    apply_method = "immediate"
  }
}

resource "aws_cloudwatch_log_group" "rds" {
  name              = local.log_group_names.rds_pg
  retention_in_days = var.log_retention_days
  kms_key_id        = local.kms_key_arn

  depends_on = [aws_kms_key.this]
}

resource "aws_rds_cluster" "this" {
  cluster_identifier = "${var.name_prefix}-aurora"
  engine             = "aurora-postgresql"
  engine_version     = var.db_engine_version

  database_name                 = local.db_default_name
  master_username               = local.db_master_username
  manage_master_user_password   = true
  master_user_secret_kms_key_id = local.kms_key_arn

  storage_encrypted = true
  kms_key_id        = local.kms_key_arn

  db_subnet_group_name            = aws_db_subnet_group.this.name
  vpc_security_group_ids          = [aws_security_group.rds.id]
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.this.name

  backup_retention_period   = var.db_backup_retention_days
  copy_tags_to_snapshot     = true
  apply_immediately         = true
  deletion_protection       = var.db_deletion_protection
  skip_final_snapshot       = var.db_skip_final_snapshot
  final_snapshot_identifier = var.db_skip_final_snapshot ? null : "${var.name_prefix}-aurora-final"

  enabled_cloudwatch_logs_exports = ["postgresql"]

  depends_on = [aws_cloudwatch_log_group.rds]
}

# One writer plus one reader, in different AZs.
resource "aws_rds_cluster_instance" "this" {
  count = var.db_instance_count

  identifier                 = "${var.name_prefix}-aurora-${count.index}"
  cluster_identifier         = aws_rds_cluster.this.id
  engine                     = aws_rds_cluster.this.engine
  engine_version             = aws_rds_cluster.this.engine_version
  instance_class             = var.db_instance_class
  db_subnet_group_name       = aws_db_subnet_group.this.name
  ca_cert_identifier         = var.db_ca_cert_identifier
  publicly_accessible        = false
  auto_minor_version_upgrade = true
  apply_immediately          = true
}
