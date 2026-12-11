# Deploying SEMOSS on AWS GovCloud (IL4 profile): start here

This is the shortest path from a clone of this repository to a running SEMOSS service in a GovCloud account,
using only code in this repository and a small set of site-specific values. It is a reference deployment, not an
IL4 authorization: see [DEPLOYMENT-CHECKLIST.md](../DEPLOYMENT-CHECKLIST.md) for what remains the site's
responsibility, and keep real values (account ids, network ids, state, certificates) out of this public repository.

```
 GitHub (this repo)                          your GovCloud account
 ------------------                          ---------------------
 docker/il4  --CodeBuild (pipeline/)-->  ECR image  --(runtime/)-->  ECS Fargate SEMOSS tasks
                                                                       |-- PostgreSQL (RDS)   system data
                                                                       |-- S3 bucket          apps and files
                                                                       |-- ZooKeeper          cluster sync
                                                                       '-- Bedrock            models (task role)
```

## What you need before starting

| Need | Notes |
| --- | --- |
| A GovCloud account and an existing VPC | Two or more private subnets in two Availability Zones. The build also needs a subnet with internet egress (NAT); see `terraform/pipeline/README.md`. |
| Iron Bank credentials | Pulls the hardened base images. Stored in a Secrets Manager secret the pipeline module creates empty. |
| Amazon Bedrock model access | Enabled for the models you list in `bedrock_models`. |
| Your DoD PKI trust store and a server certificate | The CAC trust store is built by `scripts/build_cac_truststore.sh`; the server certificate is issued by your organization (a self-signed one for a development environment: `scripts/populate_dev_tls.sh`). |
| An approved ZooKeeper image in your ECR | Not built here. Mirror and scan one (the reference deployment used the Docker library `zookeeper:3.9.7`). |
| A Terraform backend you control | State holds the generated database password. |

## The steps

1. **Build the image** with `terraform/pipeline/`: set `source_version` to a reviewed commit SHA, apply, fill the Iron Bank
   secret, start a build. The build runs the unit tests, the isolated checks and an in-image smoke test, and pushes an
   immutable tag. It outputs the image digest. (GitHub Actions in this repository runs the same steps.)
2. **Deploy** with `terraform/runtime/`: copy `terraform.tfvars.example`, set the values in the table below, apply.
3. **Fill the four TLS and CAC secrets** and start the tasks, as `terraform output -raw first_run` prints with your values.
4. **Bootstrap** with `scripts/bootstrap.sh`: registers the first administrator (before any card login) and makes the Bedrock models public.
5. **Verify** with `scripts/verify_deployment.sh`: checks the rollout, that the card is requested, that all eight system
   databases are on PostgreSQL, that the platform apps were seeded into S3, and that the engine tags applied.
6. **Deploy your app on SEMOSS** the normal way (the app import in the admin UI). Because storage is S3 and the apps and
   records are shared through the bucket and PostgreSQL, a task replacement or a second task sees the same apps.

## Site-specific values: the "minor tweaks"

Everything below is a variable or a secret; nothing in the repository is edited.

| Value | Where | Notes |
| --- | --- | --- |
| Region, name prefix | `region`, `name_prefix` (both modules) | `us-gov-west-1` or `us-gov-east-1`; the prefix names every resource. |
| VPC and subnets | `vpc_id`, `private_subnet_ids` (and the build subnets/security group in `pipeline/`) | Existing network; nothing creates a VPC. |
| Who may connect | `allowed_client_cidrs` | No default. `0.0.0.0/0` is refused unless you set `allow_unrestricted_ingress`. |
| Image | `image_uri` | The digest the pipeline printed. |
| ZooKeeper | `zookeeper_image_uri`, `zookeeper_node_count` | 1 for a trial, 3 for production. |
| Load balancer exposure and DNS name | `nlb_internal`, `nlb_subnet_ids`, the Route 53 variables | The server certificate's names must match the name clients use. |
| Server certificate | Secrets Manager (`tls_keystore*`) | BCFKS keystore and password issued by your organization. |
| DoD PKI trust store | Secrets Manager (`cac_truststore*`) | `scripts/build_cac_truststore.sh`. Rebuild when DISA publishes new CAs. Verify the set against DISA's bundle. |
| Models | `bedrock_models`, `engine_tags` | Which Bedrock models SEMOSS offers, and which are tagged `text-generation` so the playground lists them. |
| Database sizing and resilience | `db_multi_az`, `db_*` variables | Production profile is in `terraform.tfvars.example`. |
| Capacity | `desired_count`, CPU and memory variables | Two tasks by default. |
| Encryption key | `kms_key_arn` | Supply your own, or the module creates one. |
| Network path to AWS APIs | `create_vpc_endpoints`, `task_egress_https_cidrs` | NAT assumed by default; endpoints (FIPS names) optional. |
| First administrator | `scripts/bootstrap.sh --admin-id` | The 10-digit DoD ID on the administrator's card. One time, before the first card login. |

## What is proven and what is not

Proven by tests in this repository: the image's renderers, seed steps, entrypoint order, server configuration
(a card is requested), the vendored-jar patcher, the build recipe staying in step with the GitHub workflow, and that
the deployment code carries no account, network or customer details. Both Terraform modules pass `fmt`, `validate` and
a plan against placeholder values.

**Not yet proven end to end:** a build from this repository in CodeBuild, a first apply in a clean account, the three-node
ZooKeeper ensemble, `bootstrap.sh` against a card-required deployment, and the read-only root filesystem option. The
READMEs of both modules list their own unverified items. Treat the first run in a fresh account as the acceptance test and
record what you change.

## Related documents

- [terraform/pipeline/README.md](./terraform/pipeline/README.md) and [terraform/runtime/README.md](./terraform/runtime/README.md): module details, day-2 operations, destroy protection.
- [../README.md](../README.md): image contents, CAC/PIV behavior, storage, sessions, logging.
- [../DEPLOY-ECS.md](../DEPLOY-ECS.md): the earlier EFS-based, manual ECS walk-through, kept for reference.
- [../RDS.md](../RDS.md) and [../TLS.md](../TLS.md): database trust and server certificate details.
