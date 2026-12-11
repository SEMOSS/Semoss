output "codebuild_project_name" {
  description = "Project to start builds on."
  value       = aws_codebuild_project.semoss_il4_image.name
}

output "start_build_command" {
  description = "Starts a build. Replace <commit-sha> with a reviewed full commit SHA for any release."
  value       = "aws codebuild start-build --region ${var.region} --project-name ${aws_codebuild_project.semoss_il4_image.name} --source-version <commit-sha>"
}

output "ecr_repository_url" {
  description = "Repository the image is pushed to. Tags are the 12-character source commit."
  value       = aws_ecr_repository.semoss_il4.repository_url
}

output "ecr_repository_arn" {
  description = "ARN of the repository."
  value       = aws_ecr_repository.semoss_il4.arn
}

output "image_lookup_command" {
  description = "Reads the digest of the image built from a commit. Deploy as <ecr_repository_url>@<digest> (the runtime module's image_uri)."
  value       = "aws ecr describe-images --region ${var.region} --repository-name ${aws_ecr_repository.semoss_il4.name} --image-ids imageTag=<first-12-characters-of-commit> --query 'imageDetails[0].imageDigest' --output text"
}

output "ironbank_secret_arn" {
  description = "Secret that must hold the Iron Bank credentials before the first build."
  value       = local.ironbank_secret_arn
}

output "ironbank_secret_instructions" {
  description = "How to fill the empty Iron Bank secret without putting the value in a file, in shell history or on a command line."
  value       = var.existing_ironbank_secret_arn != null ? "Using the existing secret you named; nothing to fill." : "The secret is empty. Before the first build, store {\"Username\": ..., \"Password\": ...} in ${aws_secretsmanager_secret.ironbank[0].name}. See the README section 'Fill the Iron Bank secret'."
}

output "codebuild_role_arn" {
  description = "Service role of the build project."
  value       = aws_iam_role.codebuild.arn
}

output "log_group_name" {
  description = "CloudWatch log group of the builds."
  value       = aws_cloudwatch_log_group.codebuild.name
}

output "kms_key_arn" {
  description = "Key protecting the logs, the repository and the secret."
  value       = local.kms_key_arn
}

output "security_group_id" {
  description = "Security group created by this module (null when create_security_group is false)."
  value       = one(aws_security_group.build[*].id)
}
