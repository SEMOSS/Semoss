# SEMOSS IL4 image pipeline (CodeBuild to ECR)

Builds the `docker/il4` container image in AWS GovCloud and pushes it to ECR, straight from the public GitHub
repository. There is no bundle or overlay: the build checks out one commit and does exactly what
[`.github/workflows/il4-container.yml`](../../../../../.github/workflows/il4-container.yml) does, with ECR in place of GHCR.
Use it when the image must be built and stored inside your own account. Its output is an image digest for the sibling
`../runtime` module's `image_uri`.

## What it creates

| Resource | Purpose |
| --- | --- |
| CodeBuild project `<name_prefix>-semoss-il4-image-build` | GitHub source, privileged (nested Docker), runs in your VPC, no cache, one build at a time |
| ECR repository `<name_prefix>-semoss-il4` | Tag-immutable, scan on push, KMS-encrypted, keep-last-N lifecycle, optional cross-account pull |
| KMS key + alias (or your own key via `kms_key_arn`) | Build logs, ECR repository, Iron Bank secret |
| CloudWatch log group | KMS-encrypted, retention from `log_retention_days` |
| Secrets Manager secret `<name_prefix>/semoss-il4/ironbank` | Created **empty**; you fill it (below) |
| IAM service role | Push to that repository, write that log group, read that secret, use that key, network interfaces in the build subnets; nothing else |
| Security group (optional) | No inbound; outbound 443 and 80 |

No S3 bucket is created: the image is the build output, and the buildspec comes from the checked-out source.

## The buildspec

[`buildspec.yml`](./buildspec.yml) is a plain file in this directory. The project points at it by repository path
(`buildspec_path`), so a build of commit X runs the buildspec reviewed with commit X; nothing is rendered by Terraform and
the 25,600-character inline limit does not apply. Steps, in the workflow's order:

1. Check Python (3.10+), Docker (Linux), and that the `default` buildx builder uses the docker driver.
2. Log in to ECR and Iron Bank (credentials come from Secrets Manager through the project's environment, never plain text).
3. Compute the image tag and fail at once if it already exists.
4. `refresh_bases.py` resolves the three Iron Bank base digests.
5. Clone Monolith at the commit pinned in the workflow file of the checkout (one source of truth).
6. Run the `docker/il4` unit tests and the `sh -n` checks.
7. Stage 1: build the Monolith/semosshome artifacts.
8. `patch_vendor_jars.py patch ...` on the libraries archive.
9. Stage 2: build the image (`--pull --no-cache`) with source, revision, Monolith commit and base-image labels.
10. Offline checks with a read-only root, no capabilities, no network; the Bedrock checks; the in-image smoke test.
11. Push, then record the digest.

The offline `docker run` checks omit `--pids-limit`, `--memory` and `--cpus`. CodeBuild's nested Docker uses cgroup v2 in
threaded mode and rejects them. Everything else about the restrictions is the same as in the workflow.

Checks and push are in the build phase on purpose: CodeBuild runs `post_build` even after a failed build.

### Keeping it in step with the workflow

`tests/test_buildspec_sync.py` fails when the two drift: shared commands, the restriction flags (they may differ only by
the three cgroup flags), the Monolith pin (read at build time, never copied), the Trivy pin, and every file the buildspec
names. Run it from the repository root, and consider adding it to the workflow's test step:

```sh
python3 -I -m unittest discover -s docker/il4/deploy/terraform/pipeline/tests -v
```

## Prerequisites

- **Outbound internet through a NAT gateway.** The build, inside its VPC, must reach: `github.com` (source, Monolith,
  the optional Trivy release), `repo1.maven.org` (Maven and the pinned jars for `patch_vendor_jars.py`), `registry1.dso.mil`
  (Iron Bank), the UBI, PyPI, PyTorch CPU and NLTK sources named in `docker/il4/README.md`, and AWS APIs (ECR, Secrets
  Manager, CloudWatch Logs). Interface endpoints can replace the AWS ones, but nothing replaces the third-party hosts. If
  github.com or the package sources are not reachable, mirror them and change `source_repo_url` / `monolith_repo_url`
  (the dependency sources are configured inside the image build, not here).
- **Private subnets with room.** Each concurrent build holds one address. Use at least two subnets in different
  availability zones with free addresses; a build that cannot get one ends within seconds in the `QUEUED` phase with
  `INSUFFICIENT_SUBNET` and no log.
- **x86-64 only.** The image is amd64 and needs x86-64-v3; the default image and `BUILD_GENERAL1_LARGE` are known to work.
- **Iron Bank credentials** that may pull the three base images (see the secret section).
- **GitHub access.** The repository is public. No CodeBuild source credential is created or needed in principle; if
  `DOWNLOAD_SOURCE` fails with an authorization error, add a GitHub source credential to the account (it is an
  account-wide singleton, so this module does not manage it).

## Inputs

Required, with no default: `region`, `name_prefix`, `vpc_id`, `subnet_ids`, and one of `security_group_ids` /
`create_security_group = true`. Everything else has a default; see `variables.tf` and `terraform.tfvars.example`.
The ones you may care about: `source_version`, `git_clone_depth`, `compute_type`, `build_timeout_minutes` (180),
`log_retention_days` (365), `ecr_keep_last_images` (25), `ecr_pull_account_ids`, `kms_key_arn`, `permissions_boundary_arn`,
`enable_image_reports`, `image_reports_bucket`.

## Apply

```sh
cp terraform.tfvars.example terraform.tfvars   # edit; never commit it
terraform init
terraform plan
terraform apply
```

Keep state somewhere appropriate for the program; this module configures no backend. There is nothing secret in state.

## Fill the Iron Bank secret

If the account already has a secret with the JSON keys `Username` and `Password` (a shared robot account), set
`existing_ironbank_secret_arn` and skip this section: the module then creates no secret and grants the build role read
access to yours (a customer-managed key on it must also allow the role to decrypt).

The secret is created empty. Store a JSON object with the keys `Username` and `Password`. This keeps the value off the
command line and out of shell history (any method that does so is fine, including the console):

```sh
read -r -p 'Iron Bank username: ' IB_USER
read -r -s -p 'Iron Bank CLI secret: ' IB_PASS; echo
jq -n --arg u "$IB_USER" --arg p "$IB_PASS" '{Username: $u, Password: $p}' \
  | aws secretsmanager put-secret-value --region <region> \
      --secret-id "$(terraform output -raw ironbank_secret_arn)" --secret-string file:///dev/stdin
unset IB_USER IB_PASS
```

Until it is filled, a build fails before it starts.

## Build

```sh
aws codebuild start-build --region <region> \
  --project-name "$(terraform output -raw codebuild_project_name)" \
  --source-version <full-commit-sha>
```

**Pin `source_version` to a reviewed SHA for any release.** The default is the `IL4-dev` branch, which moves. A build
uses the buildspec, the workflow's Monolith pin and the Dockerfiles of the commit it was given, so one reviewed SHA fixes
all of them. (Iron Bank base digests are resolved at build time and recorded as image labels; the image is not
bit-for-bit reproducible, see `docker/il4/README.md`.)

Follow progress in the log group (`terraform output log_group_name`) or `aws codebuild batch-get-builds`.

### The image tag

The tag is the first 12 characters of the commit, e.g. `1a2b3c4d5e6f`. The repository is tag-immutable, so there is no
`latest` and no timestamp: a tag can never be re-pointed, and it is identifiable from the source alone. A second build of
the same commit is therefore refused, and the build says so in its first minute instead of after the push. To rebuild a
commit on purpose (for instance to pick up newer Iron Bank bases), add a suffix:

```sh
aws codebuild start-build ... --source-version <sha> \
  --environment-variables-override name=IMAGE_TAG_SUFFIX,value=r2,type=PLAINTEXT
```

giving the tag `1a2b3c4d5e6f-r2`.

## Use the result

The build exports the values it produced:

```sh
aws codebuild batch-get-builds --region <region> --ids <build-id> \
  --query 'builds[0].exportedEnvironmentVariables'     # IMAGE_URI, IMAGE_DIGEST_URI, IMAGE_TAG, ...
```

or look up the digest of a commit's image:

```sh
aws ecr describe-images --region <region> --repository-name <name_prefix>-semoss-il4 \
  --image-ids imageTag=<first-12-characters-of-commit> --query 'imageDetails[0].imageDigest' --output text
```

Give the runtime module the digest form, not the tag:

```hcl
image_uri = "<ecr_repository_url>@sha256:<digest>"     # = IMAGE_DIGEST_URI
```

The build's checks are offline FIPS/JDBC/Python checks and an in-image smoke test. HTTPS readiness, deployment
acceptance, scanning, signing and IL4 authorization remain separate gates.

## Optional SBOM and vulnerability reports

Off by default. With `enable_image_reports = true`, a successful build also runs the Trivy release pinned in the workflow
(downloaded, SHA-256 checked, run locally; it needs egress to github.com and the vulnerability databases). The step is
report-only: failures print a warning and never fail the build, and findings never gate publishing. Without
`image_reports_bucket` the reports exist only in the build container; with an existing bucket they are copied to
`s3://<bucket>/il4-image-reports/<commit>/`. A missing report is not a clean scan.

## GovCloud notes

- ARNs use the account's partition (`aws-us-gov` in GovCloud) taken from the provider, never hardcoded.
- The CodeBuild curated image `aws/codebuild/amazonlinux2-x86_64-standard:5.0` is available in GovCloud.
- ECR with a customer-managed key is supported; the build role needs only `Decrypt`/`DescribeKey` on it. Whether a
  different account can pull from a CMK-encrypted repository through `ecr_pull_account_ids` has not been exercised here.
- If your program requires FIPS endpoints for the build's AWS calls, set `AWS_USE_FIPS_ENDPOINT=true` in the buildspec's
  `env.variables`.
- The lifecycle rule deletes images beyond `ecr_keep_last_images`. Do not set it below what you keep deployed or may roll
  back to.

## Destroy

`terraform destroy` fails while the repository holds images (`force_delete` is not set) and schedules the key and the
secret for deletion (30 days by default). Both are deliberate.
