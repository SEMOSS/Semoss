###############################################################################
# variables.tf
#
# Required inputs have NO default (a plan without them fails loudly instead of
# guessing a site value): region, name_prefix, vpc_id, private_subnet_ids,
# db_subnet_ids, lb_subnet_ids, bastion_subnet_id, endpoint_sg_id, image_uri,
# zookeeper_image_uri, allowed_client_cidrs.
###############################################################################

# ---------------------------------------------------------------------------
# Site inputs (required)
# ---------------------------------------------------------------------------

variable "region" {
  description = "AWS GovCloud region to deploy into (us-gov-west-1 or us-gov-east-1). Also drives the FIPS endpoints the container uses."
  type        = string

  validation {
    condition     = contains(["us-gov-west-1", "us-gov-east-1"], var.region)
    error_message = "region must be us-gov-west-1 or us-gov-east-1 (the image trusts the GovCloud RDS roots only)."
  }
}

variable "name_prefix" {
  description = "Prefix for every resource name and for the Cloud Map domain (<prefix>.local). Lowercase letters, digits and hyphens, 3-24 characters, starting with a letter (S3 bucket and target group names have hard length limits)."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,23}$", var.name_prefix))
    error_message = "name_prefix must be 3-24 characters: lowercase letters, digits, hyphens, starting with a letter."
  }
}

variable "vpc_id" {
  description = "Existing VPC to deploy into. Must have DNS support and DNS hostnames enabled (the private cluster endpoint, the RDS endpoints and the interface VPC endpoints rely on it). The eks-network module builds one."
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnets for the EKS control plane network interfaces, the Auto Mode nodes and the pods. Three, one per Availability Zone, sized for the pods (a /23 each was used). They need a route to the AWS APIs: interface VPC endpoints (the eks-network module creates them) or a NAT."
  type        = list(string)

  validation {
    condition     = length(var.private_subnet_ids) >= 2
    error_message = "Provide at least two private subnets in different Availability Zones."
  }
}

variable "image_uri" {
  description = "Full URI of the SEMOSS IL4 image in the site's ECR, including the tag or (preferably) digest, for example <account>.dkr.ecr.<region>.amazonaws.com/<repo>@sha256:<digest>. It is written into the generated manifests; apply them again to roll to a new image."
  type        = string

  validation {
    condition     = length(trimspace(var.image_uri)) > 0
    error_message = "image_uri must not be empty."
  }
}

variable "zookeeper_image_uri" {
  description = "ZooKeeper image for cluster mode, in the site's ECR (tag or digest). Must be an APPROVED and SCANNED image mirrored into the site's own registry: the stack never pulls from a public registry. The EKS test deployment ran the official Docker library image 3.9.5 (mirrored into the ecr.tf repository); any 3.9.x image that honours the official image's ZOO_* environment variables (ZOO_MY_ID, ZOO_SERVERS, ZOO_STANDALONE_ENABLED, ZOO_4LW_COMMANDS_WHITELIST, ZOO_ADMINSERVER_ENABLED, JVMFLAGS) works."
  type        = string
}

variable "lb_scheme" {
  description = "\"internal\" (default, reachable only from inside the VPC and networks routed to it) or \"internet-facing\" (public addresses; needs eks-network internet_facing_lb = true and a narrow allowed_client_cidrs). The CAC filter gates every request either way."
  type        = string
  default     = "internal"

  validation {
    condition     = contains(["internal", "internet-facing"], var.lb_scheme)
    error_message = "lb_scheme must be \"internal\" or \"internet-facing\"."
  }
}

variable "allowed_client_cidrs" {
  description = "CIDR blocks allowed to reach the NLB listener (loadBalancerSourceRanges; the networks your users connect from). Required, no default: the module never opens the service to the world by accident."
  type        = list(string)

  validation {
    condition     = length(var.allowed_client_cidrs) > 0 && alltrue([for c in var.allowed_client_cidrs : can(cidrhost(c, 0)) && !strcontains(c, ":")])
    error_message = "allowed_client_cidrs must be a non-empty list of valid IPv4 CIDR blocks."
  }
}

# ---------------------------------------------------------------------------
# General
# ---------------------------------------------------------------------------

variable "tags" {
  description = "Extra tags applied to every resource (merged into the provider default_tags)."
  type        = map(string)
  default     = {}
}

variable "kms_key_arn" {
  description = "Existing customer-managed KMS key used for logs, secrets, S3, RDS and the RDS-managed master secret. null = the module creates one (key rotation on, 30-day deletion window). If you supply a key, its policy must delegate to IAM (the default 'Enable IAM User Permissions' statement) and must let the CloudWatch Logs service principal use it for the log groups this module creates (see kms.tf for the statement)."
  type        = string
  default     = null
}

variable "log_retention_days" {
  description = "Retention for every CloudWatch log group this module creates. Set it to your audit policy; these are diagnostic logs, not the application audit trail."
  type        = number
  default     = 365

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "log_retention_days must be a value CloudWatch Logs accepts (for example 30, 90, 365, 731)."
  }
}

variable "secret_recovery_window_days" {
  description = "Recovery window for the Secrets Manager secrets this module creates (7-30, or 0 to delete immediately). A secret scheduled for deletion keeps its NAME reserved until the window ends, so a destroy followed by a re-create with the same name_prefix fails unless this is 0."
  type        = number
  default     = 30

  validation {
    condition     = var.secret_recovery_window_days == 0 || (var.secret_recovery_window_days >= 7 && var.secret_recovery_window_days <= 30)
    error_message = "secret_recovery_window_days must be 0 or between 7 and 30."
  }
}

# ---------------------------------------------------------------------------
# Application behaviour
# ---------------------------------------------------------------------------

variable "fe_route" {
  description = "FE_ROUTE environment value (the web application's context path)."
  type        = string
  default     = "/Monolith"
}

variable "cac_piv_required" {
  description = "CAC_PIV_REQUIRED. true (the image default) refuses requests without a validated CAC/PIV certificate and makes the container refuse to start without the CAC trust store. false is for development only."
  type        = bool
  default     = true
}

variable "cac_access_keys_allowed" {
  description = "SEMOSS_CAC_ACCESS_KEYS_ALLOWED. Lets CAC users create access keys (long-lived credentials that work without the card). Off by default."
  type        = bool
  default     = false
}

variable "enable_native_registration" {
  description = "ENABLE_NATIVE_REGISTRATION (self-registration of native accounts). Turn it off before anyone else can reach the site; the first administrator is registered by deploy/scripts/bootstrap.sh with a card, not through registration."
  type        = bool
  default     = true
}

variable "extra_environment" {
  description = "Additional plain environment variables for the semoss container (name => value). Do not put secrets here: they are written into the ConfigMap manifest. Keys set by the module cannot be overridden."
  type        = map(string)
  default     = {}
}

# ---------------------------------------------------------------------------
# Bedrock
# ---------------------------------------------------------------------------

variable "bedrock_region" {
  description = "Region the Bedrock client uses. null = var.region."
  type        = string
  default     = null
}

variable "bedrock_models" {
  description = "Amazon Bedrock models SEMOSS offers. Rendered into BEDROCK_MODELS (one SEMOSS model definition per entry at every start) AND used to scope the task role's IAM permissions. model_id: an inference-profile id such as us-gov.anthropic.claude-sonnet-5-5, or a foundation model id such as amazon.nova-pro-v1:0. kind: llm or embedding. temperature = false marks a model that rejects a temperature setting; reasoning = false turns SEMOSS 'thinking' off for it. Omit either to leave SEMOSS's default. Every model must be enabled for the account in Bedrock first."
  type = list(object({
    name        = string
    model_id    = string
    kind        = optional(string, "llm")
    temperature = optional(bool)
    reasoning   = optional(bool)
  }))
  default = [
    { name = "Claude Sonnet 5-5", model_id = "us-gov.anthropic.claude-sonnet-5-5", kind = "llm", temperature = false, reasoning = false },
    { name = "Claude Opus 5-5", model_id = "us-gov.anthropic.claude-opus-5-5", kind = "llm", temperature = false, reasoning = false },
    { name = "Nova Pro", model_id = "amazon.nova-pro-v1:0", kind = "llm", temperature = true },
    { name = "Titan Embed Text V2", model_id = "amazon.titan-embed-text-v2:0", kind = "embedding", temperature = true },
  ]

  validation {
    condition     = alltrue([for m in var.bedrock_models : contains(["llm", "embedding"], m.kind)])
    error_message = "Each bedrock_models entry needs kind = llm or embedding."
  }

  validation {
    condition     = length(distinct([for m in var.bedrock_models : m.name])) == length(var.bedrock_models)
    error_message = "bedrock_models names must be unique."
  }
}

variable "engine_tags" {
  description = "SEMOSS_ENGINE_TAGS: metadata tags applied once to engines that have none. The playground only offers models tagged text-generation; vector and database pickers only embeddings. name must match a bedrock_models name exactly. type is MODEL, DATABASE, VECTOR, STORAGE or FUNCTION. An empty list sets nothing."
  type = list(object({
    type = optional(string, "MODEL")
    name = string
    tags = list(string)
  }))
  default = [
    { name = "Claude Sonnet 5-5", tags = ["text-generation"] },
    { name = "Claude Opus 5-5", tags = ["text-generation"] },
    { name = "Nova Pro", tags = ["text-generation"] },
    { name = "Titan Embed Text V2", tags = ["embeddings"] },
  ]
}

# ---------------------------------------------------------------------------
# Object storage (S3)
# ---------------------------------------------------------------------------

variable "s3_bucket_name" {
  description = "Name of the SEMOSS data bucket. null = <name_prefix>-semoss-data-<account id>-<region> (globally unique)."
  type        = string
  default     = null
}

variable "s3_sse_kms" {
  description = "Encrypt the bucket with the module KMS key (SSE-KMS, bucket keys on) instead of SSE-S3 (AES256). The reference deployment used SSE-S3; SSE-KMS adds kms:Decrypt/GenerateDataKey to the task role."
  type        = bool
  default     = true
}

variable "s3_noncurrent_version_expiration_days" {
  description = "Days a replaced or deleted object version is kept before it is removed (the bucket is versioned). Also the window in which an overwritten app file can be recovered."
  type        = number
  default     = 90
}

variable "s3_force_destroy" {
  description = "Allow terraform destroy to delete the bucket even when it holds objects. false = destroy fails while data exists (intended)."
  type        = bool
  default     = false
}

# ---------------------------------------------------------------------------
# PostgreSQL (Aurora)
# ---------------------------------------------------------------------------

variable "db_engine_version" {
  description = "Aurora PostgreSQL engine version. Use a full version that exists in your region (18.6 was used); `aws rds describe-db-engine-versions --engine aurora-postgresql` lists them. The parameter group family is derived from its major."
  type        = string
  default     = "18.6"
}

variable "db_instance_class" {
  description = "Aurora instance class for every cluster instance."
  type        = string
  default     = "db.r6g.large"
}

variable "db_backup_retention_days" {
  description = "Automated backup retention (1-35). Back the database up together with the S3 data bucket: the app records live in PostgreSQL, the app files in S3."
  type        = number
  default     = 14

  validation {
    condition     = var.db_backup_retention_days >= 1 && var.db_backup_retention_days <= 35
    error_message = "db_backup_retention_days must be between 1 and 35."
  }
}

variable "db_deletion_protection" {
  description = "Aurora deletion protection. Leave true; set it to false and apply before a deliberate terraform destroy."
  type        = bool
  default     = true
}

variable "db_skip_final_snapshot" {
  description = "Skip the final snapshot when the cluster is destroyed. false (default) takes one named <name_prefix>-aurora-final."
  type        = bool
  default     = false
}

variable "db_ca_cert_identifier" {
  description = "Aurora server certificate authority. The image trusts the GovCloud RSA2048, RSA4096 and ECC384 G1 roots, so any rds-ca-*-g1 value works."
  type        = string
  default     = "rds-ca-rsa4096-g1"
}

# ---------------------------------------------------------------------------
# EKS cluster, load balancer and operator access
# ---------------------------------------------------------------------------

variable "db_subnet_ids" {
  description = "Subnets for the Aurora subnet group and the db-init Lambda: three, one per Availability Zone, small (a /26 was used)."
  type        = list(string)

  validation {
    condition     = length(var.db_subnet_ids) >= 2
    error_message = "Provide at least two database subnets in different Availability Zones."
  }
}

variable "lb_subnet_ids" {
  description = "Subnets for the internal Network Load Balancer, one per Availability Zone. Tag them kubernetes.io/role/internal-elb=1 (the eks-network module does)."
  type        = list(string)
}

variable "endpoint_sg_id" {
  description = "Security group of the interface VPC endpoints. It must admit 443 from the cluster and the db-init Lambda; the group the eks-network module creates admits the whole VPC CIDR, which covers both. This module no longer adds its own rule to it, because a rule added from here is removed again by the next eks-network apply."
  type        = string
}

variable "bastion_subnet_id" {
  description = "Private subnet for the Session Manager bastion that carries the port-forward to the private cluster endpoint. One of the private_subnet_ids is fine."
  type        = string
}

variable "eks_version" {
  description = "Kubernetes version of the cluster. Must be a version EKS Auto Mode supports in your region (1.36 was used)."
  type        = string
  default     = "1.36"
}

variable "db_instance_count" {
  description = "Aurora instances in the cluster: one writer plus readers, spread over the subnets. Two (a writer and a reader in another Availability Zone) is the minimum for a failover target."
  type        = number
  default     = 2
}

variable "semoss_replicas" {
  description = "Replicas of the SEMOSS StatefulSet in the generated manifest. Sessions are stored in PostgreSQL (SESSION_STORE=jdbc) and the load balancer uses source-IP stickiness, so more than one is supported."
  type        = number
  default     = 2
}
