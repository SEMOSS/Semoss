# SEMOSS IL4 on EKS Auto Mode (GovCloud)

Creates everything the IL4 image needs on Amazon EKS **except the Kubernetes objects themselves**, and writes
those as ready-to-apply manifests. Terraform never talks to the cluster: its API endpoint is private, so you
apply the manifests with `kubectl` through the bastion's Session Manager port-forward.

The step-by-step procedure, with the checks and what to do when one fails, is
[../../DEPLOY-EKS.md](../../DEPLOY-EKS.md). This file describes the module.

```
clients (CAC) --TCP 443, TLS passes through--> internal NLB (Service, loadBalancerClass eks.amazonaws.com/nlb)
                                                 |
                              EKS Auto Mode cluster, private API endpoint only
                              StatefulSet semoss (2 pods, read-only root, IRSA)
                                |-- Aurora PostgreSQL (verify-full TLS): 8 system databases, sessions
                                |-- S3 bucket (SSE-KMS, versioned): apps, project files, portals
                                |-- StatefulSet zookeeper (3 pods, image from your ECR)
                                '-- Amazon Bedrock (pod role)
operator --SSM port-forward--> bastion (no inbound, no tools) --> cluster API
```

## What it creates

| File | Resources |
| --- | --- |
| `eks.tf`, `iam.tf` | the cluster (private endpoint, Auto Mode `general-purpose` pool, KMS secret encryption, audit logs), its role and the node role, the OIDC provider, the **pod role** (IRSA for `semoss:semoss`: the S3 bucket, exactly the four TLS/CAC secrets, the chosen Bedrock models) |
| `k8s.tf` | the manifests in `./manifests/` (git-ignored): namespace and service account, `semoss-config`, `semoss-db` (a credential; mode 0600), ZooKeeper, the SEMOSS StatefulSet, the NLB Service |
| `rds.tf`, `db-init.tf` | Aurora PostgreSQL cluster (encrypted, private, `rds.force_ssl=1`, RDS-managed master secret) and the db-init Lambda that creates the eight databases owned by `semoss_app` (its source is `../runtime/lambda`, shared with the ECS module) |
| `s3.tf`, `secrets.tf`, `kms.tf`, `bedrock.tf` | the data bucket, four **empty** TLS/CAC secrets plus the generated database credential, one KMS key (or yours), `BEDROCK_MODELS` and the Bedrock policy |
| `security-groups.tf` | Aurora and Lambda groups; the cluster and Lambda are admitted to the endpoint group |
| `bastion.tf` | a small instance reachable only through Session Manager |
| `ecr.tf` | the repository you mirror the approved ZooKeeper image into |

The application image repository comes from `../pipeline`. The partition is read from `aws_partition`, so ARNs are
right in `aws-us-gov`; nothing is hardcoded to an account, VPC or name.

## Prerequisites

1. A VPC with DNS support and hostnames, three private subnets for nodes and pods, three for the database, three
   for the load balancer, and interface endpoints for the AWS APIs the cluster uses. The `../eks-network` module
   builds exactly this, with no internet path.
2. The SEMOSS image in ECR from `../pipeline` (its Monolith pin must include `623a1320`) and an approved ZooKeeper
   image to mirror.
3. Bedrock model access for the models in `bedrock_models`.
4. A Terraform backend with encryption and access control. The generated database password is in state and in
   `manifests/10-db-secret.yaml`; neither is an output.
5. Terraform >= 1.5, AWS provider 6.x, credentials for the target account.

## Apply

```bash
cp terraform.tfvars.example terraform.tfvars    # replace every value
terraform init && terraform apply
```

Then follow [DEPLOY-EKS.md](../../DEPLOY-EKS.md) from step 4: start the port-forward, push the ZooKeeper image to
`terraform output -raw zookeeper_repo_url`, fill the four TLS/CAC secrets, `kubectl apply -f manifests/` in
file-name order, wait for the pods, then run `../scripts/bootstrap.sh` **before anyone signs in with a card**.

Changing `image_uri` rewrites the manifests; apply them again to roll the pods.

## Destroy

The load balancer and its network interfaces are created by Kubernetes, not Terraform, so delete the Service first:
`kubectl delete svc semoss -n semoss`. Then, for a deliberate teardown, set `db_deletion_protection = false`,
`db_skip_final_snapshot` as you intend and `s3_force_destroy = true`, apply, and `terraform destroy`. The db-init
Lambda's network interfaces can take about 20 minutes to release, which delays deleting its subnet; secrets stay in
their recovery window and the KMS key in its deletion window. Empty the ECR repositories first.

## Proven and not proven

Applied from a clean clone of this repository (2026-12-12, commit `bc25a595b`), with `eks-network`, `../pipeline` and this
module and nothing else: the pipeline-built image started on two pods with a read-only root, Aurora over verified TLS,
S3 storage, a three-pod ZooKeeper, IRSA, and the NLB with TLS passthrough. The CAC gate, the first administrator
(registered by hand), the four Bedrock models (made public, then a chat call and an embeddings call through the app), an
administrator-created app and a rolling restart all passed. DEPLOY-EKS.md lists each result.

Two defects found by that run are fixed in this module: the SEMOSS StatefulSet now starts its pods in order (two pods
started together on an empty database raced creating the schema, and one stayed 503 for ten minutes), and the Service
sets cross-zone load balancing on (without it one client alternated between pods). On 2026-12-14 the ordered start was
re-proven on a fresh environment built from IL4-dev plus the open pull requests: the first pod was Ready in 69 s and the
second started only after it, and `bootstrap.sh`'s own administrator and models steps both succeeded. The cross-zone
setting was not re-measured on that environment.

Sessions between pods: not shared on the first run, shared on two later ones, cause not found (see DEPLOY-EKS.md
step 13). Not proven: a second Availability Zone failing on this fresh environment, the `kms_key_arn` (bring your own
key) path, `s3_sse_kms = false`, and Pod Security `restricted` (the two init containers run as root). `terraform plan` right
after a fresh apply proposes one cosmetic in-place update of the Aurora parameter group (tags); the first deployment
showed the same.
