###############################################################################
# variables.tf
#
# Required inputs have NO default (a plan without them fails loudly instead of
# guessing a site value): region, name_prefix, vpc_id, private_subnet_ids,
# image_uri, zookeeper_image_uri, allowed_client_cidrs.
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
  description = "Existing VPC to deploy into. Must have DNS support and DNS hostnames enabled (Cloud Map private DNS and RDS endpoints rely on it)."
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnets for the SEMOSS tasks, ZooKeeper tasks, RDS and the db-init Lambda. At least two, in two different Availability Zones (the RDS subnet group requires it). They need a route to the AWS APIs: VPC endpoints (see create_vpc_endpoints) or a NAT."
  type        = list(string)

  validation {
    condition     = length(var.private_subnet_ids) >= 2
    error_message = "Provide at least two private subnets in different Availability Zones."
  }
}

variable "image_uri" {
  description = "Full URI of the SEMOSS IL4 image in the site's ECR, including the tag or (preferably) digest, for example <account>.dkr.ecr.<region>.amazonaws.com/<repo>@sha256:<digest>. Changing it rolls the service to the new image."
  type        = string

  validation {
    condition     = length(trimspace(var.image_uri)) > 0
    error_message = "image_uri must not be empty."
  }
}

variable "zookeeper_image_uri" {
  description = "ZooKeeper image for cluster mode, in the site's ECR (tag or digest). Must be an APPROVED and SCANNED image mirrored into the site's own registry: the stack never pulls from a public registry. The reference deployment this module was derived from ran the official Docker library image 3.9.7 (mirrored); any 3.9.x image that honours the official image's ZOO_* environment variables (ZOO_MY_ID, ZOO_SERVERS, ZOO_STANDALONE_ENABLED, ZOO_4LW_COMMANDS_WHITELIST, ZOO_ADMINSERVER_ENABLED, JVMFLAGS) works."
  type        = string
}

variable "allowed_client_cidrs" {
  description = "CIDR blocks allowed to reach the NLB listener (the networks your users connect from). Required, no default: the module never opens the service to the world by accident."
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
# Network exposure and egress
# ---------------------------------------------------------------------------

variable "nlb_internal" {
  description = "true = internal NLB (private IPs, reachable over VPN/Direct Connect/peering); false = internet-facing (then set nlb_subnet_ids to PUBLIC subnets)."
  type        = bool
  default     = true
}

variable "nlb_subnet_ids" {
  description = "Subnets for the NLB. null = private_subnet_ids. For an internet-facing NLB provide public subnets (one per AZ the tasks run in)."
  type        = list(string)
  default     = null
}

variable "nlb_listener_port" {
  description = "TCP port the NLB listens on. It forwards the raw TCP stream (TLS passthrough) to 8443 on the tasks, so the CAC client certificate reaches Tomcat."
  type        = number
  default     = 443
}

variable "nlb_cross_zone_enabled" {
  description = "Cross-zone load balancing. false (the reference deployment's setting) sends each AZ's traffic only to tasks in that AZ. With two or more tasks that also means a client whose DNS lookups return different NLB nodes alternates between tasks, and the tasks do not reliably share a session (measured on the EKS test with the same kind of NLB: 20 requests from one client split 8 and 13, and intermittent 403s followed); source-IP stickiness holds across nodes only with this set to true. Not yet re-measured on ECS. Use true with two or more tasks, at the cost of cross-AZ data transfer."
  type        = bool
  default     = false
}

variable "nlb_deletion_protection" {
  description = "Protect the NLB from deletion. Set to false (and apply) before terraform destroy."
  type        = bool
  default     = false
}

variable "deregistration_delay_seconds" {
  description = "How long the NLB keeps existing connections to a deregistering task (a redeploy waits for this)."
  type        = number
  default     = 30
}

variable "allow_unrestricted_ingress" {
  description = "Safety latch: must be true to allow 0.0.0.0/0 (or ::/0) in allowed_client_cidrs. Leave false."
  type        = bool
  default     = false
}

variable "route53_zone_id" {
  description = "Optional Route 53 hosted zone ID. With route53_record_name set, an alias A record for the NLB is created. Empty = no DNS record (use the NLB DNS name or manage DNS elsewhere). The server certificate's names must match the name clients use."
  type        = string
  default     = ""
}

variable "route53_record_name" {
  description = "Fully qualified name for the alias record (for example semoss.example.test). Ignored unless route53_zone_id is set."
  type        = string
  default     = ""
}

variable "create_vpc_endpoints" {
  description = "Create the VPC endpoints a private VPC needs (S3 gateway; interface endpoints for ECR api/dkr, CloudWatch Logs, Secrets Manager incl. FIPS, KMS FIPS, Bedrock runtime FIPS, and ssmmessages when enable_execute_command is true) and restrict task egress to them. false = you provide the AWS API paths yourself (existing endpoints or a NAT); see task_egress_https_cidrs. Requires private_route_table_ids."
  type        = bool
  default     = false
}

variable "private_route_table_ids" {
  description = "Route tables of the private subnets, to attach the S3 gateway endpoint to. Required when create_vpc_endpoints is true."
  type        = list(string)
  default     = []
}

variable "endpoint_additional_client_security_group_ids" {
  description = "Security groups of OTHER workloads in this VPC that must keep reaching the AWS APIs, such as the CodeBuild project of the pipeline module when it shares the VPC. The interface endpoints use private DNS for the whole VPC, so once create_vpc_endpoints is true every workload in the VPC resolves the AWS API names to them, and the endpoint security group admits only this stack's tasks unless you list the others here. Alternatives: run those workloads in another VPC, or give them their own endpoints."
  type        = list(string)
  default     = []
}

variable "endpoint_subnet_ids" {
  description = "Subnets for the interface endpoints. null = private_subnet_ids."
  type        = list(string)
  default     = null
}

variable "task_egress_https_cidrs" {
  description = "Where the tasks and the db-init Lambda may open TCP 443 when create_vpc_endpoints is false. Default 0.0.0.0/0 assumes a NAT route to the AWS APIs (egress is still limited to port 443). If your VPC already has interface endpoints for ECR, Logs, Secrets Manager, KMS and Bedrock, set this to the VPC CIDR. An S3 GATEWAY endpoint is not reachable through a CIDR (it routes to S3's public addresses), so with no NAT also set task_egress_prefix_list_ids, or image layers cannot be pulled. Ignored when create_vpc_endpoints is true (egress is then limited to the endpoints and the S3 prefix list)."
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "task_egress_prefix_list_ids" {
  description = "Managed prefix lists the tasks and ZooKeeper may open TCP 443 to when create_vpc_endpoints is false. Use it for the S3 gateway endpoint that already exists in your VPC: the prefix list com.amazonaws.<region>.s3 (look it up with aws ec2 describe-prefix-lists). Not needed when task_egress_https_cidrs is 0.0.0.0/0 (a NAT carries S3 traffic) or when create_vpc_endpoints is true."
  type        = list(string)
  default     = []
}

# ---------------------------------------------------------------------------
# SEMOSS service (ECS Fargate)
# ---------------------------------------------------------------------------

variable "desired_count" {
  description = "Number of SEMOSS tasks. Two or more need the cluster-mode settings this module already sets (ZooKeeper, S3, jdbc session store) and rely on NLB source-IP stickiness."
  type        = number
  default     = 2

  validation {
    condition     = var.desired_count >= 1
    error_message = "desired_count must be at least 1."
  }
}

variable "task_cpu" {
  description = "Fargate task CPU units (1024 = 1 vCPU). Must be a valid Fargate cpu/memory pair with task_memory."
  type        = number
  default     = 2048
}

variable "task_memory" {
  description = "Fargate task memory in MiB."
  type        = number
  default     = 4096
}

variable "ephemeral_storage_gib" {
  description = "Fargate ephemeral storage per task (21-200 GiB). SEMOSS keeps its working copy of apps here and syncs to S3."
  type        = number
  default     = 40

  validation {
    condition     = var.ephemeral_storage_gib >= 21 && var.ephemeral_storage_gib <= 200
    error_message = "ephemeral_storage_gib must be between 21 and 200."
  }
}

variable "stop_timeout_seconds" {
  description = "Seconds ECS waits after SIGTERM before SIGKILL (Fargate maximum 120). Tomcat needs it to flush sessions to the session store."
  type        = number
  default     = 60

  validation {
    condition     = var.stop_timeout_seconds >= 2 && var.stop_timeout_seconds <= 120
    error_message = "stop_timeout_seconds must be between 2 and 120 on Fargate."
  }
}

variable "health_check_grace_period_seconds" {
  description = "Time ECS ignores load balancer health checks after a task starts. The first boot of a fresh database takes about a minute; keep this well above that."
  type        = number
  default     = 180
}

variable "deployment_minimum_healthy_percent" {
  description = "Rolling deployment lower bound. 50 with desired_count 2 replaces one task at a time. With desired_count 1 any value below 100 means a short outage per deploy."
  type        = number
  default     = 50
}

variable "deployment_maximum_percent" {
  description = "Rolling deployment upper bound. 100 = stop an old task before starting its replacement (no surge capacity needed)."
  type        = number
  default     = 100
}

variable "wait_for_steady_state" {
  description = "Make terraform apply wait until the SEMOSS service is stable. Leave false for the FIRST apply: the TLS and CAC secrets are still empty then, so tasks cannot start until you fill them (see the first_run output)."
  type        = bool
  default     = false
}

variable "enable_execute_command" {
  description = "ECS Exec into running tasks. Off by default (a shell in a production task is a risk). When true the task role also gets the ssmmessages permissions Exec needs, and with create_vpc_endpoints an ssmmessages endpoint is created. Exec sessions are NOT logged unless you also configure execute-command logging on the cluster. Cannot be combined with readonly_root_filesystem: the Exec agent needs a writable root and stops otherwise (the module refuses the combination)."
  type        = bool
  default     = false
}

variable "container_insights" {
  description = "ECS Container Insights setting: enabled, enhanced or disabled."
  type        = string
  default     = "enhanced"

  validation {
    condition     = contains(["enabled", "enhanced", "disabled"], var.container_insights)
    error_message = "container_insights must be enabled, enhanced or disabled."
  }
}

variable "readonly_root_filesystem" {
  description = "Run the SEMOSS container with a read-only root filesystem (the image supports it; the reference deployment ran with a writable root). When true the module adds Fargate scratch volumes for /tmp, /opt/semosshome (seeded from the image at every start), public_home and Tomcat's temp, work and logs, plus a root init container that prepares them. Exercised on a live task (clean-room run: Tomcat up, no read-only errors); it cannot be combined with enable_execute_command."
  type        = bool
  default     = false
}

variable "tls_init_image_uri" {
  description = "Image for the tls-init container that writes the four TLS/CAC secrets to /run/secrets. null = reuse image_uri and its bundled boto3 (nothing extra to mirror). Set it to an AWS CLI v2 image from the site's ECR to use the AWS CLI instead (what the reference deployment ran)."
  type        = string
  default     = null
}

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
  description = "ENABLE_NATIVE_REGISTRATION (self-registration of native accounts). The reference deployment left it on so the first administrator could be created; set it to false after bootstrap."
  type        = bool
  default     = true
}

variable "session_store" {
  description = "SESSION_STORE: jdbc keeps login sessions in the security database so any task can pick one up after a failover (recommended with more than one task); memory keeps them in the task only."
  type        = string
  default     = "jdbc"

  validation {
    condition     = contains(["jdbc", "memory"], var.session_store)
    error_message = "session_store must be jdbc or memory."
  }
}

variable "extra_environment" {
  description = "Additional plain environment variables for the semoss container (name => value). Do not put secrets here: they would appear in the task definition. Keys set by the module cannot be overridden."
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
# PostgreSQL (RDS)
# ---------------------------------------------------------------------------

variable "db_engine_version" {
  description = "RDS PostgreSQL engine version (a major such as 17 lets RDS pick the current minor)."
  type        = string
  default     = "17"
}

variable "db_instance_class" {
  description = "RDS instance class."
  type        = string
  default     = "db.m6g.large"
}

variable "db_allocated_storage_gb" {
  description = "Initial storage in GiB (gp3)."
  type        = number
  default     = 100
}

variable "db_max_allocated_storage_gb" {
  description = "Storage autoscaling ceiling in GiB. 0 disables autoscaling."
  type        = number
  default     = 500
}

variable "db_multi_az" {
  description = "Multi-AZ standby for RDS. false is fine for a trial; production should use true."
  type        = bool
  default     = false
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
  description = "RDS deletion protection. Leave true; set it to false and apply before a deliberate terraform destroy."
  type        = bool
  default     = true
}

variable "db_skip_final_snapshot" {
  description = "Skip the final snapshot when the instance is destroyed. false (default) takes one named <name_prefix>-postgres-final."
  type        = bool
  default     = false
}

variable "db_ca_cert_identifier" {
  description = "RDS server certificate authority. The image trusts the GovCloud RSA2048, RSA4096 and ECC384 G1 roots, so any rds-ca-*-g1 value works."
  type        = string
  default     = "rds-ca-rsa4096-g1"
}

variable "db_apply_immediately" {
  description = "Apply RDS modifications immediately instead of in the next maintenance window."
  type        = bool
  default     = false
}

# ---------------------------------------------------------------------------
# ZooKeeper (cluster mode)
# ---------------------------------------------------------------------------

variable "zookeeper_node_count" {
  description = "ZooKeeper ensemble size: 1 or 3. 1 is a single point of failure and is for trials only; production should use 3 (one task per node, spread across the private subnets)."
  type        = number
  default     = 1

  validation {
    condition     = contains([1, 3], var.zookeeper_node_count)
    error_message = "zookeeper_node_count must be 1 or 3."
  }
}

variable "zookeeper_cpu" {
  description = "Fargate CPU units per ZooKeeper task."
  type        = number
  default     = 512
}

variable "zookeeper_memory" {
  description = "Fargate memory (MiB) per ZooKeeper task. The JVM heap is fixed at 512 MiB, so keep this at or above 1024."
  type        = number
  default     = 1024
}

variable "service_discovery_domain" {
  description = "Private DNS domain for Cloud Map (ZooKeeper node names). null = <name_prefix>.local. It must not collide with a private hosted zone already associated with the VPC."
  type        = string
  default     = null
}
