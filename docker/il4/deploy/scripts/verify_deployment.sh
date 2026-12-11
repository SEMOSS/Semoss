#!/usr/bin/env bash
# Post-deploy verification for a SEMOSS ECS service running the docker/il4 image.
# Encodes the checks that mattered during bring-up, including the one that bit us twice:
# "healthy" can be the OLD task still registered while the new one has not started yet.
#
#   REGION=us-gov-west-1 CLUSTER=<cluster> SERVICE=<service> HOST=<nlb-dns>[:port] \
#   LOG_GROUP=/ecs/<name> [DB_INSTANCE=<rds id>] [EXPECT_MODELS=4] [EXPECT_S3=1] deploy/scripts/verify_deployment.sh
#
# Exit code 0 = every check passed. Needs only the AWS CLI, curl and awk (openssl optional; the Session Manager
# plugin only for VIA_EXEC=1, which runs the application probes inside a task instead of from this machine).
set -uo pipefail

: "${REGION:?set REGION}" "${CLUSTER:?set CLUSTER}" "${SERVICE:?set SERVICE}"
: "${HOST:?set HOST (load balancer DNS name, optionally :port)}" "${LOG_GROUP:?set LOG_GROUP}"
case "$HOST" in *:*) ;; *) HOST="$HOST:443" ;; esac   # the load balancer listens on 443 unless a port is given
EXPECT_MODELS="${EXPECT_MODELS:-0}"
DB_INSTANCE="${DB_INSTANCE:-}"

fails=0
pass() { echo "PASS  $1"; }
fail() { echo "FAIL  $1"; fails=$((fails + 1)); }
info() { echo "INFO  $1"; }

aws_() { aws --region "$REGION" "$@"; }

# 1. rollout finished with the desired number of tasks
read -r ROLLOUT RUNNING DESIRED PRIMARY_TD < <(aws_ ecs describe-services --cluster "$CLUSTER" --services "$SERVICE" \
  --query 'services[0].deployments[?status==`PRIMARY`]|[0].[rolloutState,runningCount,desiredCount,taskDefinition]' --output text)
if [ "$ROLLOUT" = "COMPLETED" ] && [ "$RUNNING" = "$DESIRED" ] && [ "${DESIRED:-0}" -ge 1 ]; then
  pass "rollout COMPLETED with $RUNNING/$DESIRED tasks running"
else
  fail "rollout is '$ROLLOUT' with $RUNNING/$DESIRED tasks - still replacing, or failed"
fi

# 2. every running task is on the PRIMARY task definition (never trust "healthy" from the target group alone)
TASKS=$(aws_ ecs list-tasks --cluster "$CLUSTER" --service-name "$SERVICE" --desired-status RUNNING --query 'taskArns[]' --output text)
TASK_ID=""
for task in $TASKS; do
  td=$(aws_ ecs describe-tasks --cluster "$CLUSTER" --tasks "$task" --query 'tasks[0].taskDefinitionArn' --output text)
  if [ "$td" = "$PRIMARY_TD" ]; then
    pass "task ${task##*/} runs the current task definition ${PRIMARY_TD##*:}"
    TASK_ID="${task##*/}"
  else
    fail "task ${task##*/} runs ${td##*:}, not the current ${PRIMARY_TD##*:} - an old task is still serving"
  fi
done
[ -n "$TASK_ID" ] || fail "no running task on the current task definition"

# 3. the new task's own log stream: renderers ran, no system database is embedded H2
if [ -n "$TASK_ID" ]; then
  STREAM=$(aws_ logs describe-log-streams --log-group-name "$LOG_GROUP" --order-by LastEventTime --descending --max-items 50 \
    --query "logStreams[?ends_with(logStreamName, '$TASK_ID')].logStreamName|[0]" --output text)
  LOGS=$(aws_ logs get-log-events --log-group-name "$LOG_GROUP" --log-stream-name "$STREAM" --start-from-head --limit 10000 \
    --query 'events[].message' --output text 2>/dev/null | tr '\t' '\n')
  PG=$(printf '%s\n' "$LOGS" | grep -c 'render_system_smss: .* -> PostgreSQL database')
  H2=$(printf '%s\n' "$LOGS" | grep -c 'DATABASE RUNNING ON jdbc:h2')
  [ "$PG" -eq 8 ] && pass "all 8 system databases rendered for PostgreSQL" || fail "$PG of 8 system databases rendered for PostgreSQL"
  [ "$H2" -eq 0 ] && pass "no system database started as embedded H2" || fail "$H2 system database(s) started as embedded H2 - data will not persist"
  # object storage and engine tags, when the deployment uses them (silent when it does not)
  if [ -n "${EXPECT_S3:-}" ]; then
    grep -q 'PASS: platform projects in s3://' <<<"$LOGS" && pass "platform projects are seeded in object storage" \
      || fail "no 'PASS: platform projects in s3://' line: the bucket may be empty and every platform app would 404"
  fi
  if grep -q 'engine tags: .* will be applied' <<<"$LOGS"; then
    if grep -q 'PASS: engine tags applied' <<<"$LOGS"; then pass "engine tags applied"
    elif grep -q 'engine tags: gave up' <<<"$LOGS"; then fail "the engine tag seed gave up waiting for an engine (name mismatch with BEDROCK_MODELS?)"
    else info "engine tags requested; not reported as applied yet (they apply once SEMOSS has registered the engines)"; fi
  fi
  MODELS=$(printf '%s\n' "$LOGS" | grep -c 'render_bedrock_models: .* -> ')
  if [ "$EXPECT_MODELS" -gt 0 ]; then
    [ "$MODELS" -eq "$EXPECT_MODELS" ] && pass "$MODELS Bedrock model definitions written" || fail "$MODELS Bedrock model definitions written, expected $EXPECT_MODELS"
    ADDED=$(printf '%s\n' "$LOGS" | grep -c 'Finished adding engine')
    info "$ADDED engines cataloged in total (system + models)"
  fi
  ERR=$(printf '%s\n' "$LOGS" | grep -E 'PSQLException|SSLHandshakeException|ClassCastException|NoCredentialsError|FATAL:' | head -3)
  [ -z "$ERR" ] && pass "no database, TLS, certificate or credential errors in the startup log" || { fail "errors in the startup log:"; printf '   %s\n' "$ERR"; }
fi

# 4. the application answers
# Normally the probes go to the load balancer from this machine. Two things make that misleading, and neither
# is a fault in the deployment: the load balancer only admits allowed_client_cidrs, and a corporate TLS-inspection
# proxy answers with its own certificate and cannot pass a client-certificate (CAC) handshake through. Where that
# applies set VIA_EXEC=1: the same probes then run inside a current task over ECS Exec (deploy the stack with
# enable_execute_command = true), straight to the application on 8443. It needs the Session Manager plugin.
APP_PORT="${APP_PORT:-8443}"
if [ "${VIA_EXEC:-0}" = "1" ]; then
  [ -n "$TASK_ID" ] || { fail "VIA_EXEC=1 needs a running task on the current task definition"; echo "$fails CHECK(S) FAILED"; exit "$fails"; }
  in_task() {  # run a shell command in the semoss container and print its output
    aws_ ecs execute-command --cluster "$CLUSTER" --task "$TASK_ID" --container semoss --interactive \
      --command "/bin/sh -c '$1'" 2>&1
  }
  BASE="https://localhost:$APP_PORT"
  VIA="in task ${TASK_ID:0:8}"
  CONFIG_BODY="$(in_task "curl -sk --max-time 20 -w \"\nHTTPCODE=%{http_code}\n\" $BASE/Monolith/api/config")"
  CONFIG_CODE="$(grep -oE 'HTTPCODE=[0-9]+' <<<"$CONFIG_BODY" | tail -1 | cut -d= -f2)"
  WEB_CODE="$(in_task "curl -sk -o /dev/null --max-time 20 -w \"WEB=%{http_code}\n\" $BASE/SemossWeb/packages/client/dist/" | grep -oE 'WEB=[0-9]+' | tail -1 | cut -d= -f2)"
  # curl on TLS 1.2 shows the server's certificate request; it cannot show which CAs it lists (use openssl for that)
  CERT_REQ="$(in_task "curl -skv --tlsv1.2 --tls-max 1.2 --max-time 20 -o /dev/null $BASE/ 2>&1 | grep -c \"Request CERT\"" | tr -d '\r' | grep -E '^[0-9]+$' | tail -1)"
  SETUP_HEADERS="$(in_task "curl -sk -D - -o /dev/null --max-time 20 $BASE/Monolith/api/engine/runPixel")"
else
  VIA="from here"
  CONFIG_BODY="$(curl -sk --max-time 20 -w '\nHTTPCODE=%{http_code}' "https://$HOST/Monolith/api/config")"
  CONFIG_CODE="${CONFIG_BODY##*HTTPCODE=}"
  WEB_CODE="$(curl -sk -o /dev/null -w '%{http_code}' --max-time 20 "https://$HOST/SemossWeb/packages/client/dist/")"
  SETUP_HEADERS="$(curl -sk -D - -o /dev/null --max-time 20 "https://$HOST/Monolith/api/engine/runPixel")"
fi
UNREACHABLE_HINT="no HTTP answer at all ($VIA). From this machine check that your address is in allowed_client_cidrs and that a TLS-inspection proxy is not in the way (openssl s_client -connect $HOST shows who issued the certificate); or rerun with VIA_EXEC=1."

# An image whose CAC is required (the default) answers some requests with no card with a 403 CAC_REQUIRED,
# which is the filter doing its job; an older or CAC-optional image answers 200.
if [ "$CONFIG_CODE" = "200" ]; then
  pass "/Monolith/api/config answers 200 ($VIA)"
elif [ "$CONFIG_CODE" = "403" ] && grep -q 'CAC_REQUIRED' <<<"$CONFIG_BODY"; then
  pass "/Monolith/api/config answers 403 CAC_REQUIRED with no card ($VIA; card required, as designed; log in with a CAC to test further)"
elif [ -z "$CONFIG_CODE" ] || [ "$CONFIG_CODE" = "000" ]; then
  fail "/Monolith/api/config: $UNREACHABLE_HINT"
else
  fail "/Monolith/api/config answers $CONFIG_CODE (expected 200, or 403 CAC_REQUIRED) ($VIA)"
fi
if [ "$WEB_CODE" = "200" ]; then pass "web UI answers 200 ($VIA)"; elif [ -z "$WEB_CODE" ] || [ "$WEB_CODE" = "000" ]; then fail "web UI: $UNREACHABLE_HINT"; else fail "web UI answers $WEB_CODE ($VIA)"; fi

# The server must actually ASK the browser for a card. A connector that never sends a certificate request lists no
# CA names ("No client certificate CA names sent"), and CAC login can never work behind it.
# The openssl form also shows the DoD CA list; it needs a direct path to the server (an NLB passes TLS through,
# an ALB would not, and an inspection proxy would not).
if [ "${VIA_EXEC:-0}" = "1" ]; then
  if [ "${CERT_REQ:-0}" -ge 1 ] 2>/dev/null; then
    pass "the server sends a certificate request in the TLS handshake ($VIA)"
  else
    fail "the server does NOT request a client certificate ($VIA) - CAC login cannot work"
  fi
elif command -v openssl >/dev/null 2>&1; then
  if command -v timeout >/dev/null 2>&1; then T=(timeout 20); else T=(); fi   # macOS has no timeout(1)
  HELLO="$(echo | "${T[@]}" openssl s_client -tls1_2 -connect "$HOST" -servername "${HOST%%:*}" 2>&1)"
  if grep -q 'Acceptable client certificate CA names' <<<"$HELLO" && grep -q 'DoD' <<<"$HELLO"; then
    pass "the server requests a client certificate and lists the DoD CAs"
  else
    ISSUER="$(grep -m1 '^issuer=' <<<"$HELLO" | cut -c1-120)"
    fail "the server does NOT request a client certificate (no DoD CA list in the TLS handshake); certificate ${ISSUER:-not seen} - a TLS-inspection proxy would explain this; rerun with VIA_EXEC=1"
  fi
fi

# 5. first-admin window: OPEN means nobody has registered yet - do it BEFORE any card login (see deploy/DEPLOY-GOVCLOUD.md, first run)
if grep -qi '^redirect:.*setAdmin' <<<"$SETUP_HEADERS"; then
  info "first-admin setup window is OPEN: register the initial admin now, before anyone logs in with a CAC"
else
  info "first-admin setup window is closed (a user already exists)"
fi

# 6. optional: RDS really has connections from the app
if [ -n "$DB_INSTANCE" ]; then
  START=$(date -u -v-20M +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '20 minutes ago' +%Y-%m-%dT%H:%M:%SZ)
  END=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  PEAK=$(aws_ cloudwatch get-metric-statistics --namespace AWS/RDS --metric-name DatabaseConnections \
    --dimensions Name=DBInstanceIdentifier,Value="$DB_INSTANCE" --start-time "$START" --end-time "$END" --period 300 --statistics Maximum \
    --query 'max(Datapoints[].Maximum)' --output text)
  awk -v p="$PEAK" 'BEGIN{exit !(p+0>0)}' && pass "RDS shows up to $PEAK connections in the last 20 minutes" || fail "RDS shows no connections - the app is not using it"
fi

echo
[ "$fails" -eq 0 ] && echo "ALL CHECKS PASSED" || echo "$fails CHECK(S) FAILED"
exit "$fails"
