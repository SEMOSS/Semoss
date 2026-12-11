###############################################################################
# Site values - no defaults on purpose.
###############################################################################

variable "region" {
  description = "AWS region to deploy into, for example us-gov-west-1."
  type        = string
}

variable "name_prefix" {
  description = "Prefix for every resource name (CodeBuild project, ECR repository, IAM role, KMS alias, log group, secret)."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,29}$", var.name_prefix))
    error_message = "name_prefix must be 2-30 characters: lower-case letters, digits and hyphens, starting with a letter."
  }
}

variable "vpc_id" {
  description = "VPC the build runs in. It needs outbound internet access (NAT): the build reaches GitHub, Maven Central, Iron Bank, the UBI/PyPI/PyTorch/NLTK sources, and ECR. See the README."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets (with a route to a NAT gateway) for the build's network interfaces. Each concurrent build uses one address; use at least two subnets in different availability zones with spare addresses."
  type        = list(string)

  validation {
    condition     = length(var.subnet_ids) > 0
    error_message = "subnet_ids must contain at least one subnet."
  }
}

variable "security_group_ids" {
  description = "Existing security groups for the build's network interfaces. May be empty when create_security_group is true; both can be set."
  type        = list(string)
  default     = []
}

variable "create_security_group" {
  description = "Create a security group with no inbound rules and outbound HTTPS/HTTP to anywhere. Set false and pass security_group_ids to use your own."
  type        = bool
  default     = false
}

###############################################################################
# Source
###############################################################################

variable "source_repo_url" {
  description = "HTTPS URL of the public repository that holds docker/il4 and this module."
  type        = string
  default     = "https://github.com/SEMOSS/Semoss.git"
}

variable "source_version" {
  description = "Branch, tag or full commit SHA built by default. A branch moves; pin a reviewed commit SHA for any release (pass it per build with start-build --source-version)."
  type        = string
  default     = "IL4-dev"
}

variable "git_clone_depth" {
  description = "Clone depth for the source. 0 is a full clone, which always resolves an arbitrary commit SHA (the .git directory is excluded from the Docker build context, so it costs only download time). 1 is faster but may not resolve a pinned SHA that is not a branch tip."
  type        = number
  default     = 0
}

variable "buildspec_path" {
  description = "Repository-relative path of the buildspec. It is read from the checked-out source, so a build runs the buildspec that was reviewed with that commit."
  type        = string
  default     = "docker/il4/deploy/terraform/pipeline/buildspec.yml"
}

variable "monolith_repo_url" {
  description = "Repository the build clones Monolith from (the commit comes from the workflow file in the checked-out source). Point at an internal mirror if github.com is not reachable."
  type        = string
  default     = "https://github.com/SEMOSS/Monolith.git"
}

###############################################################################
# Build environment
###############################################################################

variable "compute_type" {
  description = "CodeBuild compute type. The build compiles two Maven projects and runs a large multi-stage image build; BUILD_GENERAL1_LARGE (8 vCPU, 15 GiB) is the smallest size proven to work."
  type        = string
  default     = "BUILD_GENERAL1_LARGE"

  validation {
    condition     = contains(["BUILD_GENERAL1_LARGE", "BUILD_GENERAL1_XLARGE", "BUILD_GENERAL1_2XLARGE"], var.compute_type)
    error_message = "compute_type must be BUILD_GENERAL1_LARGE, BUILD_GENERAL1_XLARGE or BUILD_GENERAL1_2XLARGE."
  }
}

variable "build_image" {
  description = "CodeBuild curated image. It must be x86-64 Linux with Docker, buildx and python3 >= 3.10 (the image is amd64-only)."
  type        = string
  default     = "aws/codebuild/amazonlinux2-x86_64-standard:5.0"
}

variable "build_timeout_minutes" {
  description = "Build timeout in minutes (the GitHub workflow allows 180)."
  type        = number
  default     = 180

  validation {
    condition     = var.build_timeout_minutes >= 5 && var.build_timeout_minutes <= 2160
    error_message = "build_timeout_minutes must be between 5 and 2160."
  }
}

variable "log_retention_days" {
  description = "Retention of the KMS-encrypted CloudWatch build log group. Set it to the program's audit retention requirement."
  type        = number
  default     = 365
}

variable "enable_image_reports" {
  description = "Run the optional report-only Trivy SBOM and vulnerability scan after a successful push. Off by default; findings never gate publishing."
  type        = bool
  default     = false
}

variable "image_reports_bucket" {
  description = "Optional existing S3 bucket that receives the reports under il4-image-reports/<commit>/. Without it, reports exist only in the build container. This module does not create or manage the bucket; its own encryption settings apply."
  type        = string
  default     = null
}

###############################################################################
# ECR
###############################################################################

variable "ecr_keep_last_images" {
  description = "Lifecycle rule: keep only the newest N images. Images older than that are DELETED, including ones you may still deploy; set it well above the number of releases you keep running or rolling back to."
  type        = number
  default     = 25

  validation {
    condition     = var.ecr_keep_last_images >= 1
    error_message = "ecr_keep_last_images must be at least 1."
  }
}

variable "ecr_pull_account_ids" {
  description = "Account IDs allowed to pull from the repository (cross-account pull). Empty means same-account only."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for id in var.ecr_pull_account_ids : can(regex("^[0-9]{12}$", id))])
    error_message = "Every entry of ecr_pull_account_ids must be a 12-digit account ID."
  }
}

###############################################################################
# Encryption and IAM
###############################################################################

variable "kms_key_arn" {
  description = "ARN of an existing KMS key to use for logs, ECR and the secret. Null creates a key. A supplied key's policy must let the CloudWatch Logs service principal use it (see kms.tf) and the account administer it."
  type        = string
  default     = null
}

variable "permissions_boundary_arn" {
  description = "Optional permissions boundary for the CodeBuild service role."
  type        = string
  default     = null
}

variable "tags" {
  description = "Tags applied to every resource (provider default_tags)."
  type        = map(string)
  default     = {}
}

variable "existing_ironbank_secret_arn" {
  description = "ARN of an existing Secrets Manager secret holding the Iron Bank credentials as JSON keys Username and Password (for example a robot account shared by several builds). Null creates an empty secret for you to fill. If the secret is encrypted with a customer-managed key, that key's policy must allow the build role to decrypt it."
  type        = string
  default     = null
}
