#!/usr/bin/env bash
# Build the DoD PKI trust store the CAC/PIV connector validates a card against (cac-truststore.bcfks, BCFKS) and
# the password that guards its integrity, from the DoD root and ID CA certificates the image itself carries
# (/etc/pki/ca-trust/extracted/pem/directory-hash/DoD_Root_CA_* and DOD_ID_CA-*), the image
# carries. The image refuses to start without both files at /run/secrets (CAC_PIV_REQUIRED defaults to true), so
# every deployment needs this once, and again whenever DISA publishes new CAs.
#
#   deploy/scripts/build_cac_truststore.sh <image> --secrets <store-secret-arn> <password-secret-arn> [region]   (ECS)
#   deploy/scripts/build_cac_truststore.sh <image> --out <directory>                                              (EKS, files)
#
# --secrets puts the keystore (binary) and password into two existing Secrets Manager secrets
# (the CAC trust store and password secrets the runtime Terraform module creates empty; see its outputs).
# --out writes cac-truststore.bcfks and cac-truststore.password for kubectl; see deploy/DEPLOY-GOVCLOUD.md.
#
# The password is random (letters and digits only: the entrypoint rejects anything else) and is never printed.
# The certificates are public, so the password guards integrity, not secrecy. Verify the set against DISA's own
# bundle before an IL4 deployment; the image's copy is a convenience.
# Needs Docker and, for --secrets, the AWS CLI with permission to put-secret-value.
set -euo pipefail

IMAGE="${1:?image reference}"; MODE="${2:?--secrets or --out}"
WORK="$(mktemp -d)"; chmod 700 "$WORK"
trap 'rm -rf "$WORK"' EXIT

case "$MODE" in
  --secrets) STORE_ARN="${3:?store secret ARN}"; PASSWORD_ARN="${4:?password secret ARN}"; REGION="${5:-us-gov-west-1}"; OUT="$WORK" ;;
  --out) OUT="${3:?output directory}"; mkdir -p "$OUT"; chmod 700 "$OUT" ;;
  *) echo "second argument must be --secrets or --out" >&2; exit 2 ;;
esac

[ -e "$OUT/cac-truststore.bcfks" ] && [ "$MODE" = "--out" ] && { echo "$OUT/cac-truststore.bcfks already exists; remove it first." >&2; exit 1; }
openssl rand -hex 24 | tr -d '\n' > "$WORK/cac-truststore.password"

# runs as root inside a throwaway container with no network; only the work directory is writable
docker run --rm --platform linux/amd64 --network none --user 0 -v "$WORK:/work" --entrypoint /bin/sh "$IMAGE" -c '
set -e
BC=$(ls /opt/fips/bc-fips-*.jar | head -1); n=0; P=$(cat /work/cac-truststore.password)
for f in /etc/pki/ca-trust/extracted/pem/directory-hash/DoD_Root_CA_*.pem /etc/pki/ca-trust/extracted/pem/directory-hash/DOD_ID_CA-*.pem; do
  keytool -importcert -noprompt -alias "$(basename "$f" .pem)" -file "$f" -keystore /work/cac-truststore.bcfks \
    -storetype BCFKS -storepass "$P" -providername BCFIPS \
    -providerclass org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider -providerpath "$BC" >/dev/null 2>&1 && n=$((n+1))
done
echo "DoD certificates imported: $n"; [ "$n" -ge 20 ]
chmod 644 /work/cac-truststore.bcfks /work/cac-truststore.password' | grep -v '^$'

[ -s "$WORK/cac-truststore.bcfks" ] && [ -s "$WORK/cac-truststore.password" ] || { echo "The trust store was not produced." >&2; exit 1; }

if [ "$MODE" = "--secrets" ]; then
  aws secretsmanager put-secret-value --region "$REGION" --secret-id "$STORE_ARN" --secret-binary "fileb://$WORK/cac-truststore.bcfks" --query VersionId --output text >/dev/null
  aws secretsmanager put-secret-value --region "$REGION" --secret-id "$PASSWORD_ARN" --secret-string "file://$WORK/cac-truststore.password" --query VersionId --output text >/dev/null
  echo "Stored the trust store and its password in both secrets. Restart the tasks to pick them up."
else
  cp "$WORK/cac-truststore.bcfks" "$WORK/cac-truststore.password" "$OUT/"
  chmod 600 "$OUT/cac-truststore.bcfks" "$OUT/cac-truststore.password"
  echo "Wrote $OUT/cac-truststore.bcfks and $OUT/cac-truststore.password (keep them out of version control)."
fi
