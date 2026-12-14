# SEMOSS IL4 runtime stack (ECS Fargate, GovCloud)

Deploys the SEMOSS IL4 container image from your own ECR into an **existing VPC**,
behind a TLS-passthrough Network Load Balancer, using only a `terraform.tfvars`.
It is the S3 + ZooKeeper (cluster mode) successor of the earlier EFS-based ECS
packages. It contains no site values: everything site-specific is a variable.

```
clients (CAC) --TCP 443, TLS passes through--> NLB (source-IP stickiness)
                                                 |
                                   ECS service: SEMOSS tasks (Fargate, 8443)
                  tls-init --> /run/secrets/{server,cac-truststore}.{bcfks,password}
                     |-- PostgreSQL (RDS, verify-full TLS)  system databases, sessions
                     |-- S3 bucket (SSE-KMS, versioned)     apps, engines, portals
                     |-- ZooKeeper (1 or 3 Fargate tasks, Cloud Map DNS)  cluster sync
                     '-- Amazon Bedrock (task role)         models
```

## What it creates

| File | Resources |
| --- | --- |
| `ecs.tf` | cluster (Container Insights), log group, task definition (`tls-init`, optional `prepare-volumes`, `semoss`), service with deployment circuit breaker and rollback |
| `zookeeper.tf` | Cloud Map private DNS namespace, one Cloud Map service + task definition + ECS service **per ZooKeeper node** |
| `s3.tf` | data bucket: private, versioned, SSE-KMS (or SSE-S3), TLS-only policy, public access blocked, noncurrent versions expire |
| `rds.tf`, `db-init.tf`, `lambda/` | PostgreSQL (encrypted, private, `rds.force_ssl=1`, RDS-managed master secret) and the Lambda that creates the eight databases owned by the `semoss_app` role |
| `secrets.tf` | four **empty** TLS/CAC secrets, the generated `semoss_app` database credential |
| `bedrock.tf` | `BEDROCK_MODELS`, `SEMOSS_ENGINE_TAGS` and the task role's Bedrock permissions, all from `bedrock_models` / `engine_tags` |
| `nlb.tf` | NLB (internal by default), TCP listener 443 to 8443, target group (stickiness, HTTPS health check), optional Route 53 alias |
| `iam.tf`, `kms.tf`, `security-groups.tf` | execution, task and ZooKeeper roles; one KMS key (or yours); security groups |
| `vpc-endpoints.tf` | optional (`create_vpc_endpoints`) S3 gateway and FIPS-aware interface endpoints |

The AWS partition is read from `aws_partition`, so every ARN is built for the right
partition (`aws-us-gov` in GovCloud). Nothing is hardcoded to an account, VPC or name.

## Prerequisites

1. An existing VPC with DNS support and DNS hostnames on, and **two or more private
   subnets in two Availability Zones**.
2. A path from the private subnets to the AWS APIs (ECR, S3, CloudWatch Logs, Secrets
   Manager, KMS, Bedrock): your own endpoints or NAT, **or** `create_vpc_endpoints = true`
   (plus `private_route_table_ids`). See "Network assumptions".
3. The SEMOSS image **and the ZooKeeper image** in your ECR, scanned and approved.
   The stack never pulls from a public registry. For ZooKeeper the reference
   deployment ran the official Docker library `zookeeper:3.9.7` image, mirrored into
   ECR; it is **not** built by this repository, so provenance and scanning are yours.
4. Bedrock model access granted for the models in `bedrock_models`.
5. A Terraform backend with encryption and access control. The generated database
   password (`random_password`) is in state, as with any such flow; it is never an output.
6. Terraform >= 1.5, AWS provider 6.x, credentials for the target account (no profile or
   region is configured in the module).

## Required inputs

| Variable | Meaning |
| --- | --- |
| `region` | `us-gov-west-1` or `us-gov-east-1` |
| `name_prefix` | 3-24 chars; prefixes every resource |
| `vpc_id`, `private_subnet_ids` | existing network (>= 2 subnets, 2 AZs) |
| `image_uri` | SEMOSS image in your ECR (digest preferred) |
| `zookeeper_image_uri` | approved ZooKeeper image in your ECR |
| `allowed_client_cidrs` | who may reach the NLB; no default, `/0` refused unless `allow_unrestricted_ingress` |

Everything else has a default; `terraform.tfvars.example` lists the commonly changed ones
and a production profile (3 ZooKeeper nodes, Multi-AZ RDS, 3 tasks).

## Apply order

```bash
cp terraform.tfvars.example terraform.tfvars   # edit
terraform init
terraform plan -out tfplan
terraform apply tfplan                         # 1
terraform output -raw first_run                # exact commands with your ARNs
```

1. **Apply.** Creates everything, including the databases (the db-init Lambda runs inside the
   apply). The service is created but its tasks cannot start yet: the four TLS/CAC secrets are
   empty, so `tls-init` fails and the circuit breaker stops the deployment. This is expected.
2. **Fill the secrets** (never through Terraform):
   `../../scripts/build_cac_truststore.sh` builds the CAC trust store into the two `cac_truststore*`
   secrets; the server keystore goes into the two `tls_keystore*` secrets
   (`../../scripts/populate_dev_tls.sh` for a self-signed development certificate, or your
   organization-issued BCFKS with `aws secretsmanager put-secret-value`). The certificate's names
   must match the DNS name clients use (`nlb_dns_name`, or your Route 53 name).
3. **Start the tasks:** `aws ecs update-service --cluster <cluster_name> --service <service_name> --force-new-deployment`
   (printed by `first_run`).
4. **Bootstrap:** `../../scripts/bootstrap.sh` (first administrator, before any card login; Bedrock models public).
5. **Verify:** `../../scripts/verify_deployment.sh` (command with your values is in `first_run`).

## Design notes

- **TLS passthrough.** A CAC login needs the card's certificate to reach Tomcat, so the listener is TCP.
  A TLS listener or ALB would terminate TLS and the card would never be seen. The NLB health check is HTTPS
  `/Monolith/health/ready` (the NLB does not validate the backend certificate). Source-IP stickiness keeps
  a client on one task; `SESSION_STORE=jdbc` is the failover so a replaced task does not log everyone out.
- **Storage.** Records live in PostgreSQL, app files in S3, TLS/CAC in Secrets Manager. Tasks keep a working
  copy on their ephemeral disk (`ephemeral_storage_gib`) and sync from the bucket; losing a task loses nothing.
  Back up PostgreSQL **and** the bucket together (RDS backups, S3 versioning).
- **S3 permissions.** `ListBucket`, `GetBucketLocation`, `ListBucketVersions` and object
  `Get/GetVersion/Put/Delete/AbortMultipart/ListParts`. `DeleteObjectVersion` is deliberately absent: the
  application only creates delete markers (versions stay recoverable until the lifecycle rule expires them).
- **TLS/CAC files.** ECS `secrets` inject variables, not files, so a `tls-init` container reads the four
  secrets with the task role and writes `/run/secrets/server.bcfks`, `server.password`,
  `cac-truststore.bcfks`, `cac-truststore.password` (mode 600, owner 10001) to a task-scoped volume that
  the `semoss` container mounts read-only. By default it uses the SEMOSS image's own Python/boto3 (nothing
  extra to mirror); set `tls_init_image_uri` to an AWS CLI v2 image from your ECR to use the CLI instead.
- **Database credential.** `semoss_app` password: `random_password` into Secrets Manager; ECS injects it
  per variable (`<secret>:username::`). The RDS master secret is RDS-managed and only the Lambda reads it.
  The Lambda verifies the RDS certificate chain and host name against the AWS GovCloud RDS roots
  committed in `lambda/certs/` (SHA-256 of the regional bundles: us-gov-west-1
  `cffb079b116f6bb731b10b1dc3e026287758b0c2fdc81144e218da0a58650454`, us-gov-east-1
  `701cd34b338d4199cd09a669bbc3d11000febe52393d08a689d0b21c50ea3974`, the values the image build pins;
  source: the AWS RDS GovCloud truststore). The application uses `sslmode=verify-full`.
- **Lambda package.** `lambda/` holds `db_init.py` plus vendored pure-Python libraries (pg8000 1.31.5, scramp
  1.4.5, asn1crypto 1.5.1, python-dateutil 2.9.0.post0, six 1.17.0; BSD/MIT/Apache licensed). The archive
  provider zips it into `.build/` (git-ignored) at plan time; no zip is committed.
- **ZooKeeper.** One ECS service per node, each with a stable Cloud Map name (`zookeeper-N.<domain>`); SEMOSS
  gets all of them in `ZK_SERVER` and `ZK`. `zookeeper_node_count` is 1 (default, trial) or 3 (**production**: one
  node can fail). Each node lists itself as `0.0.0.0` in `ZOO_SERVERS` so it can bind before Cloud Map publishes
  its record. Data is ephemeral: a replaced node re-syncs from the others, so never replace two at once.
  The ensemble has no authentication; the security group (2181 only from the SEMOSS tasks, 2888/3888 only
  between nodes) is the control.
- **Hardening applied to the SEMOSS container.** Runs as `10001:10001`, all Linux capabilities dropped, `nofile`
  ulimit 65535, `stopTimeout` 60 s, init containers must exit 0 before Tomcat starts, no public IP,
  ECS Exec off. `readonly_root_filesystem = true` (opt-in) adds scratch volumes for `/tmp`, `/opt/semosshome`
  (seeded from the image on every start), `public_home` and Tomcat `temp`/`work`/`logs`, prepared by a root
  init container; it ran on a live task in a clean-room test (see below). It cannot be combined with
  `enable_execute_command`: the Exec agent needs a writable root and stops, so the module refuses both.
- **KMS.** One key for logs, secrets (incl. the RDS master secret), S3 and RDS (`kms_key_arn` to bring your own;
  see `kms.tf` for what its policy needs).
- **Egress.** Task, ZooKeeper and Lambda security groups allow only: 5432 to RDS, 2181 to ZooKeeper,
  2888/3888 between ZooKeeper nodes, and 443 to the AWS APIs.

## Network assumptions

- `create_vpc_endpoints = true`: creates an S3 gateway endpoint and interface endpoints for `ecr.api`,
  `ecr.dkr`, `logs`, `secretsmanager`, `secretsmanager-fips`, `kms-fips`, `bedrock-runtime-fips` (and
  `ssmmessages` with Exec). Egress is then limited to those endpoints and the S3 prefix list. The `-fips`
  names matter: the container sets `AWS_USE_FIPS_ENDPOINT=true`, so its SDK calls the `*-fips` host names.
  These services were confirmed to exist in `us-gov-west-1`; confirm them in `us-gov-east-1`.
- `create_vpc_endpoints = false` (default): you provide the path. `task_egress_https_cidrs` defaults to
  `0.0.0.0/0` on **port 443 only** (a NAT is assumed). With your own endpoints set it to the VPC CIDR, and
  make sure the FIPS endpoints above exist. **With no NAT, also set `task_egress_prefix_list_ids` to the S3 prefix
  list** (`com.amazonaws.<region>.s3`): the S3 gateway endpoint carries the image-layer downloads and is not reachable
  through a CIDR rule, so without it every task fails with `CannotPullContainerError ... i/o timeout`. Leave
  `create_vpc_endpoints` off if the VPC already has endpoints with private DNS for the same services (a duplicate
  cannot be created).
- Inbound: only `allowed_client_cidrs` on the NLB listener. Internal NLB by default; internet-facing needs
  `nlb_internal = false` and public `nlb_subnet_ids`.

## Day-2 operations

| Task | How |
| --- | --- |
| **New image** | Push to ECR, set `image_uri` to the new digest, `terraform apply`. A new task definition revision rolls out one task at a time (`deployment_minimum_healthy_percent` 50 / maximum 100). The circuit breaker rolls back a deployment whose tasks do not become healthy. Check with `verify_deployment.sh`. |
| **Roll back** | Set `image_uri` back to the previous digest and apply (keeps state and AWS in agreement). In an emergency `aws ecs update-service --task-definition <previous revision>`, then fix the variable before the next apply. |
| **Scale** | Change `desired_count` and apply. More than one task relies on source-IP stickiness and the jdbc session store. |
| **Rotate TLS / CAC material** | `put-secret-value` into the secrets, then `--force-new-deployment`. Tasks read the secrets at start only. |
| **Add or change a Bedrock model** | Edit `bedrock_models` (and `engine_tags`), apply. No image rebuild; tasks restart. |
| **Rotate the database password** | `terraform apply -replace=random_password.semoss_app_db`: updates the secret and re-runs the Lambda (ALTER ROLE); then `--force-new-deployment` so tasks pick it up. |
| **ZooKeeper 1 to 3 nodes** | Change `zookeeper_node_count` and apply. Node 1 restarts as part of an ensemble and SEMOSS tasks restart with the new `ZK_SERVER`; expect a short interruption. Cluster-sync state in ZooKeeper is rebuilt by SEMOSS. Production should run 3. |
| **Replace one ZooKeeper node** | `terraform apply -replace='aws_ecs_service.zookeeper["2"]'` (one at a time, wait until the node is running). |
| **An app is missing on one task** | Cluster sync is meant to propagate imports through ZooKeeper; if a task does not see an app, `--force-new-deployment` restarts the tasks. |
| **Debug a task** | Logs: `aws logs tail <log group> --follow`. ECS Exec is off; enabling it (`enable_execute_command = true`) grants the task role `ssmmessages` and gives a shell in a production task, and sessions are not logged unless you configure that on the cluster. |

## Destroy protection

`terraform destroy` is blocked on purpose. To remove the stack deliberately:

1. `db_deletion_protection = false` and `nlb_deletion_protection = false`, apply.
2. The bucket refuses to be destroyed while it holds objects; set `s3_force_destroy = true` and apply **only**
   if the data is to be lost. Keep a copy of the bucket and a final RDS snapshot
   (`db_skip_final_snapshot = false` takes one named `<name_prefix>-postgres-final`).
3. Secrets stay recoverable for `secret_recovery_window_days` (default 30) and keep their **name** reserved:
   re-creating the same `name_prefix` inside that window fails. Use 0 for disposable test stacks.
4. `terraform destroy`.

## Sharing a VPC with other workloads (the pipeline module)

With `create_vpc_endpoints = true` the interface endpoints use private DNS for the **whole VPC**: every workload in
it resolves `secretsmanager`, `ecr`, `logs` and the other AWS API names to the endpoints, and the endpoint security
group admits only this stack's tasks. In the clean-room run the pipeline's CodeBuild project shared the VPC and its
Secrets Manager call timed out (`DOWNLOAD_SOURCE` failed) once the runtime stack was applied. Either run the pipeline in
another VPC, or list its security group in `endpoint_additional_client_security_group_ids`. Existing endpoints for the
same services in the VPC must not be duplicated (a second private-DNS endpoint for the same name fails to create).

## What a clean-room run verified, and what it did not

The module was applied in an empty GovCloud VPC (two runs: a NAT VPC with one ZooKeeper node, then a VPC with no
default route, three ZooKeeper nodes, `create_vpc_endpoints = true` and `readonly_root_filesystem = true`).
Verified: the default `tls-init` path (SEMOSS image's Python/boto3); SSE-KMS on the data bucket (the platform
apps were seeded into it); the db-init Lambda's verified-TLS connection and ownership statements on PostgreSQL
(all eight databases created); the three-node ensemble forming (one leader, two followers, identical node
counts) and re-electing within seconds when the leader's task was stopped, with the application answering
throughout; SEMOSS creating its cluster nodes in ZooKeeper; `create_vpc_endpoints` in a VPC with no NAT, including
the FIPS endpoint names in us-gov-west-1 (image pull, secrets, logs, S3 and PostgreSQL all worked); and
`readonly_root_filesystem = true` (Tomcat started and the load balancer's targets went healthy, with no read-only
or permission errors). A second `plan` with unchanged inputs is empty.

Not verified: a card login and `scripts/bootstrap.sh` against a card-required deployment (they need a real card),
Multi-AZ RDS, and a replacement of two ZooKeeper nodes at once (the data is ephemeral; never do that).
`readonly_root_filesystem` was checked from the logs and target health only, because Exec cannot attach to such a
task.

The reference deployment also set `ALB_MTLS_ENABLED` / `ALB_MTLS_TRUSTED_CIDRS` because it sat behind an
Application Load Balancer doing mutual TLS; this module uses TLS passthrough, so they are not set. Add
them through `extra_environment` only if you put such a load balancer in front.
