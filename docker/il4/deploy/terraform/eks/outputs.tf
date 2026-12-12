output "cluster_name" { value = aws_eks_cluster.this.name }
output "cluster_endpoint" { value = aws_eks_cluster.this.endpoint }
output "pod_role_arn" { value = aws_iam_role.pod.arn }
output "bucket" { value = aws_s3_bucket.data.bucket }
output "aurora_endpoint" { value = aws_rds_cluster.this.endpoint }
output "zookeeper_repo_url" { value = aws_ecr_repository.zookeeper.repository_url }
output "bastion_instance_id" { value = aws_instance.bastion.id }
output "kms_key_arn" { value = local.kms_key_arn }
output "tls_secret_names" { value = { for k, s in aws_secretsmanager_secret.tls : k => s.name } }
output "db_init_function" { value = aws_lambda_function.db_init.function_name }
