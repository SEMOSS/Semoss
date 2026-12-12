#!/usr/bin/env bash
# One-time first-run steps for a new SEMOSS deployment, in the order they must happen:
#
#   1. register the initial administrator (BEFORE anyone logs in with a card: the first card request to any
#      /Monolith/api/* path creates an ordinary user and closes this step for good, see "Why the order matters");
#   2. make the Bedrock models public (models defined from files start private, so even an administrator
#      cannot call them until this is done once; the flag is kept in PostgreSQL).
#
# Usage:
#   deploy/scripts/bootstrap.sh --host <nlb-dns>[:port] --admin-id <DoD ID> [--cert FILE --key FILE]
#                               [--models-json FILE] [--skip-admin] [--dry-run]
#
#   --host         the load balancer name the deployment's certificate is issued for (default port 443)
#   --admin-id     the 10-digit DoD ID at the end of the administrator's certificate CN. The card you present
#                  with --cert/--key MUST be that administrator's card: the registered ID is what makes the
#                  next login from that card an administrator.
#   --cert/--key   a PEM client certificate and key curl presents. Required when the deployment requires a card
#                  (the default): without one every request is turned away with 403 CAC_REQUIRED. A card on a
#                  hardware token cannot be exported; present it through curl's PKCS#11 support by passing
#                  CURL_EXTRA_ARGS="--cert 'pkcs11:...' --engine pkcs11" instead, or do these two steps in a
#                  browser (admin UI -> Model catalog -> make public) after step 1.
#   --models-json  a file holding the same JSON list as the BEDROCK_MODELS setting; each model is made public.
#                  The engine ids are derived from the names exactly as render_bedrock_models.py derives them.
#   --skip-admin   only make the models public (the administrator was registered earlier)
#   --dry-run      print what would be called; send nothing
#   CA_BUNDLE      PEM file that signs the server certificate; without it curl uses the system store, and a
#                  self-signed development certificate needs INSECURE=1 (development only).
#
# Why the order matters. Monolith's CACFilter is mapped to /api/* and, with autoAdd on (the default), registers
# every card holder it sees as a user on the first request. /adminconfig/* is not behind that filter, and
# setInitialAdmins only works while the user table is empty (afterwards the AdminStartupFilter answers 404 for
# the whole /adminconfig path). So this script gets its CSRF token and session from an /adminconfig path, never
# from /api/config/fetchCsrf, and makes no /api request until the administrator is registered. Do not run
# anything else that presents a card (a browser, a health probe with a card, check scripts) before this.
# If the window has already closed, the step is reported and skipped; promote the existing user in the admin UI.
#
# Status. Two EKS test deployments (2026-12-11, 2026-12-12). Proven: the token fetched from /adminconfig is returned
# with a card and accepted for the POST (a wrong token is refused 403); the closed-window case answers 404 and is
# handled; on a database with no user the same two requests, made by hand on one pod, returned 200 with
# "success": true, and the second run's models step made all four Bedrock models public (3 of 3 runs directly on a
# pod, 5 of 5 through the NLB with cross-zone load balancing on) and the models then answered through the app.
# NOT proven: this script's own admin step succeeding on an empty database. Its one run on one was refused 403
# because the NLB (cross-zone off) sent the token request and the POST to different pods, which do not share
# sessions; the administrator was then registered by hand. Run it once on a new environment that has cross-zone
# load balancing on, read the first response, then update this paragraph.
set -euo pipefail

HOST=""; ADMIN_ID=""; CERT=""; KEY=""; MODELS_JSON=""; SKIP_ADMIN=0; DRY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --host) HOST="${2:?}"; shift 2 ;;
    --admin-id) ADMIN_ID="${2:?}"; shift 2 ;;
    --cert) CERT="${2:?}"; shift 2 ;;
    --key) KEY="${2:?}"; shift 2 ;;
    --models-json) MODELS_JSON="${2:?}"; shift 2 ;;
    --skip-admin) SKIP_ADMIN=1; shift ;;
    --dry-run) DRY=1; shift ;;
    -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[ -n "$HOST" ] || { echo "--host is required" >&2; exit 2; }
if [ "$SKIP_ADMIN" -eq 0 ]; then
  [[ "$ADMIN_ID" =~ ^[0-9]{10}$ ]] || { echo "--admin-id must be the 10-digit DoD ID" >&2; exit 2; }
fi
[ -z "$CERT" ] || [ -n "$KEY" ] || { echo "--cert needs --key" >&2; exit 2; }
[ -z "$MODELS_JSON" ] || [ -r "$MODELS_JSON" ] || { echo "cannot read $MODELS_JSON" >&2; exit 2; }
[ "$SKIP_ADMIN" -eq 1 ] && [ -z "$MODELS_JSON" ] && { echo "nothing to do: --skip-admin without --models-json" >&2; exit 2; }

case "$HOST" in *:*) BASE="https://$HOST" ;; *) BASE="https://$HOST:443" ;; esac
JAR="$(mktemp)"; trap 'rm -f "$JAR"' EXIT

CURL=(curl -sS --max-time 60 -b "$JAR" -c "$JAR")
[ -z "$CERT" ] || CURL+=(--cert "$CERT" --key "$KEY")
[ -z "${CA_BUNDLE:-}" ] || CURL+=(--cacert "$CA_BUNDLE")
[ -z "${INSECURE:-}" ] || { echo "WARNING: INSECURE=1 skips server certificate verification (development only)" >&2; CURL+=(-k); }
# shellcheck disable=SC2206
[ -z "${CURL_EXTRA_ARGS:-}" ] || CURL+=(${CURL_EXTRA_ARGS})

say() { echo "bootstrap: $*"; }
if [ "$DRY" -eq 1 ]; then
  say "dry run against $BASE"
  [ "$SKIP_ADMIN" -eq 1 ] || say "would register DoD ID ${ADMIN_ID:0:2}******** as initial administrator"
  [ -z "$MODELS_JSON" ] || say "would make the models in $MODELS_JSON public"
fi

# Fetch a CSRF token (and start the session held in the cookie jar) from the given path under /Monolith. Tomcat's
# CSRF filter answers "X-CSRF-Token: Fetch" on any path, even one that then returns 404. The path matters: only
# /api/* is behind the filter that registers a card holder as a user (see the header).
csrf() {
  "${CURL[@]}" -H "X-CSRF-Token: Fetch" -D - -o /dev/null "$BASE/Monolith/$1" \
    | awk 'tolower($1)=="x-csrf-token:"{print $2}' | tr -d '\r'
}

# 1. initial administrator
if [ "$SKIP_ADMIN" -eq 0 ]; then
  if [ "$DRY" -eq 1 ]; then :; else
    TOKEN="$(csrf adminconfig/setInitialAdmins)"
    [ -n "$TOKEN" ] || { echo "no CSRF token returned: is the service up, and does it require a card (use --cert/--key)?" >&2; exit 1; }
    BODY="$("${CURL[@]}" -w '\n%{http_code}' -X POST -H "X-CSRF-Token: $TOKEN" \
      --data-urlencode "ids=[\"$ADMIN_ID\"]" "$BASE/Monolith/adminconfig/setInitialAdmins")"
    CODE="${BODY##*$'\n'}"; BODY="${BODY%$'\n'*}"
    case "$CODE" in
      200) printf '%s' "$BODY" | grep -q '"success"[[:space:]]*:[[:space:]]*true' \
             && say "initial administrator registered" \
             || { echo "setInitialAdmins answered 200 but not success: $BODY" >&2; exit 1; } ;;
      404) say "the first-administrator window is already closed (a user already exists, so DoD ID ${ADMIN_ID:0:2}******** was NOT registered); promote that user in the admin UI if needed. Continuing" ;;
      403) echo "403: either the deployment requires a card (use --cert/--key), or the token request and this POST reached different pods: with more than one pod the load balancer needs cross-zone load balancing on and source-IP stickiness (DEPLOY-EKS.md step 10). Nothing was registered; run it again." >&2; exit 1 ;;
      *) echo "setInitialAdmins answered HTTP $CODE: $BODY" >&2; exit 1 ;;
    esac
  fi
fi

# 2. models public
if [ -n "$MODELS_JSON" ]; then
  IDS="$(python3 -I - "$MODELS_JSON" <<'PY'
import json, sys, uuid
NAMESPACE = uuid.UUID("6f1c2d0e-5b7a-4c3e-9a11-0b5e4d7f2a90")  # render_bedrock_models.py
for m in json.load(open(sys.argv[1])):
    print(str(uuid.uuid5(NAMESPACE, m["name"])) + "\t" + m["name"])
PY
)"
  [ -n "$IDS" ] || { echo "no models in $MODELS_JSON" >&2; exit 1; }
  while IFS=$'\t' read -r ID NAME; do
    if [ "$DRY" -eq 1 ]; then say "would make '$NAME' ($ID) public"; continue; fi
    TOKEN="$(csrf api/config/fetchCsrf)"
    [ -n "$TOKEN" ] || { echo "no CSRF token returned for '$NAME'" >&2; exit 1; }
    BODY="$("${CURL[@]}" -w '\n%{http_code}' -X POST -H "X-CSRF-Token: $TOKEN" \
      --data-urlencode "engineId=$ID" --data-urlencode "public=true" "$BASE/Monolith/api/auth/admin/engine/setEngineGlobal")"
    CODE="${BODY##*$'\n'}"
    [ "$CODE" = "200" ] && say "'$NAME' is public" || { echo "setEngineGlobal for '$NAME' answered HTTP $CODE (is the caller an administrator?)" >&2; exit 1; }
  done <<< "$IDS"
fi
say "done"
