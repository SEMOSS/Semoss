#!/usr/bin/env bash
# TEST STACKS ONLY: generate a seven-day self-signed server certificate (BCFKS) for a load balancer's DNS name
# and store it in the two Secrets Manager secrets the task reads at start (the runtime Terraform module creates the empty secrets).
# A real environment stores its own organisation-issued BCFKS keystore and its password the same way:
#   aws secretsmanager put-secret-value --secret-id <keystore arn> --secret-binary fileb://server.bcfks
#   aws secretsmanager put-secret-value --secret-id <password arn> --secret-string file://server.password
#
#   deploy/scripts/populate_dev_tls.sh <image> <hostname> <keystore-secret-arn> <password-secret-arn> [region]
#
# Needs Docker, the AWS CLI with permission to put-secret-value, and docker/il4/prepare_dev_tls.py from this repository
# (found relative to this script; set PREPARE_DEV_TLS to use another copy).
# Nothing is printed that could reveal the keystore or its password, and the temporary copies are always removed.
set -euo pipefail

IMAGE="${1:?image reference}"; HOSTNAME_="${2:?load balancer DNS name}"
KEYSTORE_ARN="${3:?keystore secret ARN}"; PASSWORD_ARN="${4:?password secret ARN}"; REGION="${5:-us-gov-west-1}"
PREPARE="${PREPARE_DEV_TLS:-$(cd "$(dirname "$0")/../.." && pwd)/prepare_dev_tls.py}"
[ -f "$PREPARE" ] || { echo "Cannot find prepare_dev_tls.py at $PREPARE (set PREPARE_DEV_TLS)." >&2; exit 1; }

VOLUME="devtls-$(date +%s)-$$"
WORK="$(mktemp -d)"; chmod 700 "$WORK"
cleanup() { rm -rf "$WORK"; docker volume rm "$VOLUME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

python3 "$PREPARE" --image "$IMAGE" --volume "$VOLUME" --format BCFKS --hostname "$HOSTNAME_" --allow-self-signed >/dev/null
docker run --rm --platform linux/amd64 --network none --user 0 -v "$VOLUME:/tls:ro" -v "$WORK:/out" \
  --entrypoint /bin/sh "$IMAGE" -c 'cp /tls/server.bcfks /tls/server.password /out/ && chmod 600 /out/server.bcfks /out/server.password'
[ -s "$WORK/server.bcfks" ] && [ -s "$WORK/server.password" ] || { echo "The keystore or password was not produced." >&2; exit 1; }

aws secretsmanager put-secret-value --region "$REGION" --secret-id "$KEYSTORE_ARN" --secret-binary "fileb://$WORK/server.bcfks" --query VersionId --output text >/dev/null
aws secretsmanager put-secret-value --region "$REGION" --secret-id "$PASSWORD_ARN" --secret-string "file://$WORK/server.password" --query VersionId --output text >/dev/null
echo "Stored a seven-day self-signed certificate for $HOSTNAME_ in both secrets. Restart the task to pick it up."
