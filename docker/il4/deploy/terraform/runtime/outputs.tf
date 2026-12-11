###############################################################################
# outputs.tf — identifiers only. No secret value is ever an output; the secret
# outputs are ARNs (where to put or read a value), not contents.
###############################################################################

locals {
  nlb_port_suffix = var.nlb_listener_port == 443 ? "" : ":${var.nlb_listener_port}"
  app_host        = var.route53_zone_id != "" && var.route53_record_name != "" ? var.route53_record_name : aws_lb.semoss.dns_name
}

output "nlb_dns_name" {
  description = "DNS name of the NLB. Point your DNS name (the one on the server certificate) at it, or let route53_zone_id/route53_record_name do it."
  value       = aws_lb.semoss.dns_name
}

output "app_url" {
  description = "The SEMOSS web UI (needs a client certificate when CAC is required)."
  value       = "https://${local.app_host}${local.nlb_port_suffix}/SemossWeb/"
}

output "cluster_name" {
  description = "ECS cluster name."
  value       = aws_ecs_cluster.this.name
}

output "service_name" {
  description = "ECS service name of the SEMOSS tasks."
  value       = aws_ecs_service.semoss.name
}

output "task_definition_arn" {
  description = "Task definition revision the service currently points at."
  value       = aws_ecs_task_definition.semoss.arn
}

output "task_security_group_id" {
  description = "Security group of the SEMOSS tasks (for one-off tasks that need the same network access)."
  value       = aws_security_group.task.id
}

output "private_subnet_ids" {
  description = "Subnets the tasks run in (echoed for scripts)."
  value       = var.private_subnet_ids
}

output "data_bucket" {
  description = "S3 bucket holding SEMOSS apps, engines and published portals."
  value       = aws_s3_bucket.data.bucket
}

output "kms_key_arn" {
  description = "KMS key used for logs, secrets, S3 and RDS."
  value       = local.kms_key_arn
}

output "tls_secret_arns" {
  description = "The four EMPTY secrets to fill before the first task can start: tls_keystore (binary), tls_keystore_password, cac_truststore (binary), cac_truststore_password."
  value       = { for k, s in aws_secretsmanager_secret.tls : k => s.arn }
}

output "semoss_app_db_secret_arn" {
  description = "The semoss_app database credential (what the tasks use). The value is in Secrets Manager only."
  value       = aws_secretsmanager_secret.semoss_app_db.arn
}

output "rds_master_secret_arn" {
  description = "RDS-managed master credential (administration only; never given to the application)."
  value       = aws_db_instance.this.master_user_secret[0].secret_arn
}

output "db_instance_id" {
  description = "RDS instance identifier."
  value       = aws_db_instance.this.identifier
}

output "db_endpoint" {
  description = "PostgreSQL endpoint host name."
  value       = aws_db_instance.this.address
}

output "db_init_result" {
  description = "Which of the eight databases the db-init Lambda created on its last run versus found already present."
  value       = try(jsondecode(aws_lambda_invocation.db_init.result), null)
}

output "log_groups" {
  description = "CloudWatch log groups."
  value = {
    semoss    = aws_cloudwatch_log_group.semoss.name
    zookeeper = aws_cloudwatch_log_group.zookeeper.name
    db_init   = aws_cloudwatch_log_group.db_init.name
  }
}

output "zookeeper_dns_names" {
  description = "Cloud Map DNS names of the ZooKeeper nodes (client port 2181)."
  value       = [for k in sort(keys(local.zk_nodes)) : local.zk_nodes[k].fqdn]
}

output "first_run" {
  description = "What to do after the first apply."
  value       = <<-EOT
    SEMOSS is deployed but cannot start yet: the four TLS/CAC secrets are empty.

    1. Fill them (values never go through Terraform). Build the CAC trust store with
       ../../scripts/build_cac_truststore.sh (--secrets <store-arn> <password-arn>), and for a
       development self-signed server certificate use ../../scripts/populate_dev_tls.sh.
       For an organization-issued certificate put your own BCFKS files in directly:

         aws secretsmanager put-secret-value --region ${var.region} --secret-id ${aws_secretsmanager_secret.tls["tls_keystore"].arn} --secret-binary fileb://server.bcfks
         aws secretsmanager put-secret-value --region ${var.region} --secret-id ${aws_secretsmanager_secret.tls["tls_keystore_password"].arn} --secret-string file://server.password
         aws secretsmanager put-secret-value --region ${var.region} --secret-id ${aws_secretsmanager_secret.tls["cac_truststore"].arn} --secret-binary fileb://cac-truststore.bcfks
         aws secretsmanager put-secret-value --region ${var.region} --secret-id ${aws_secretsmanager_secret.tls["cac_truststore_password"].arn} --secret-string file://cac-truststore.password

    2. Start the tasks (the first deployment failed or is idle because the secrets were empty):

         aws ecs update-service --region ${var.region} --cluster ${aws_ecs_cluster.this.name} --service ${aws_ecs_service.semoss.name} --force-new-deployment

       Watch it come up:  aws logs tail ${aws_cloudwatch_log_group.semoss.name} --follow --region ${var.region}

    3. Register the first administrator BEFORE anyone logs in with a card, and make the Bedrock
       models public:  ../../scripts/bootstrap.sh --host ${local.app_host}${local.nlb_port_suffix} --admin-id <DoD ID>

    4. Check the deployment:
         REGION=${var.region} CLUSTER=${aws_ecs_cluster.this.name} SERVICE=${aws_ecs_service.semoss.name} \
         HOST=${local.app_host}${local.nlb_port_suffix} LOG_GROUP=${aws_cloudwatch_log_group.semoss.name} \
         DB_INSTANCE=${aws_db_instance.this.identifier} ../../scripts/verify_deployment.sh

    Then open https://${local.app_host}${local.nlb_port_suffix}/SemossWeb/ with a CAC.

    After bootstrap, consider enable_native_registration = false.
  EOT
}
