# SEMOSS Cost plugin: enablement and operation

This guide covers the **connected SEMOSS Cost plugin**, its optional SEMOSS
navigation entry, and the administrator and personal reporting interfaces.

The plugin is currently a development prototype. It reads real SEMOSS usage
metadata, applies documented pricing assumptions, and allocates declared shared
costs. It does **not** collect or reconcile cloud invoices.

## Contents

- [What gets enabled](#what-gets-enabled)
- [Enable the connected service](#enable-the-connected-service)
- [First run on a new SEMOSS](#first-run-on-a-new-semoss)
- [Required permissions](#required-permissions)
- [Add the native SEMOSS menu](#add-the-native-semoss-menu)
- [Show usage by application inside SEMOSS](#show-usage-by-application-inside-semoss)
- [How it works](#how-it-works)
- [Navigate the cost workspace](#navigate-the-cost-workspace)
- [Administrator and user workflows](#administrator-and-user-workflows)
- [Disable the plugin](#disable-the-plugin)
- [Troubleshooting](#troubleshooting)
- [Current limits and further references](#current-limits-and-further-references)

## What gets enabled

| Component | Purpose | Default |
| --- | --- | --- |
| Connected cost service | Native SEMOSS authentication, itemized reporting, pricing, allocations, budgets, and forecasts | Off |
| Optional native menu | Opens the connected plugin from SEMOSS in a new tab | Hidden |
| Synthetic demo | Independent demonstration with fabricated billing data, normally on port 8766 | Separate application |
| Connected workspace demo | The connected workspace with generated SEMOSS usage and synthetic AWS, Azure and GCP estimates, no accounts needed (`python -m semoss_cost.platform_demo`, port 8768) | Separate application |

The connected service normally uses `http://127.0.0.1:8767` during local
development. Its entry point is `semoss_cost.platform:create_platform_app`.
The demo and older operator API are separate factories: **the plugin flag does
not disable those applications**.

There are two configuration steps if you want the native menu:

1. Set `SEMOSS_COST_ENABLED=true` in the **cost service's process environment**.
2. Deploy the modified SEMOSS frontend and generate its public menu configuration
   from the same setting.

Setting a variable only on an unmodified SEMOSS container does not install a
plugin or add a menu item. Direct access to the cost service works without the
optional native menu.

## Enable the connected service

### Prerequisites

- An existing, reachable SEMOSS instance. Users sign in to SEMOSS as they already do; the
  add-on has no accounts of its own. A SEMOSS administrator is needed for imports and
  management.
- Python 3.11 or newer and `uv`; this implementation has been validated on 3.11.
- A writable, private directory for the SQLite ledger.
- A trusted TLS certificate chain for SEMOSS. Supply a CA file if your
  deployment uses a private CA; do not disable certificate verification.
- SEMOSS usage tracking must be available to collect model/query metadata.
  A SEMOSS login alone does not establish that usage collection is available.

The supplied Docker Compose setup is for an **already prepared local instance**.
It assumes cached images, an external TLS volume, and provisioned accounts.
It is not a general-purpose SEMOSS installer. See the
[prepared-instance instructions](../README.md#run-against-the-prepared-local-instance).

### Start the service

Run these commands from the `semoss-cost` directory. Replace the example SEMOSS
URL with your Monolith base URL, not its browser-facing `SemossWeb` URL.

```bash
uv sync --python 3.11 --frozen
umask 077

export SEMOSS_COST_ENABLED=true
export SEMOSS_COST_PLATFORM_URL=https://semoss.example.org/Monolith
export SEMOSS_COST_PUBLIC_URL=http://127.0.0.1:8767
export SEMOSS_COST_PLATFORM_TIMEZONE=UTC
export SEMOSS_COST_DB="$PWD/data/platform.db"
```

For the prepared local instance, replace the upstream and ledger settings with:

```bash
export SEMOSS_COST_PLATFORM_URL=https://localhost:8443/Monolith
export SEMOSS_COST_PLATFORM_CA="$PWD/data/instance/readiness-ca.pem"
export SEMOSS_COST_DB="$PWD/data/instance/platform.db"
```

Check the settings before starting. The check reads the same environment the
service reads and lists every problem at once, naming each setting. It shows the
SEMOSS address and the database path (a wrong one is the usual mistake) and
describes failures in words; it never prints a key, token or password, and never
the AWS account:

```bash
uv run --frozen python -m semoss_cost check
uv run --frozen python -m semoss_cost check --online
```

The first form makes no network calls. It reports a missing or malformed
setting, a certificate file that cannot be loaded, a database path that cannot
be written, a provider switched on without the Python package it needs (with the
`uv sync --extra ...` that installs it), and AWS regions from more than one
partition. For AWS it also warns when the first sync would be refused for lack
of prices: no price file, in a partition where the Price List API is not served,
or neither a price file nor the API turned on. `--online` adds two read-only calls: one request to SEMOSS to prove
it can be reached and its certificate trusted, and, when AWS is on, an STS
identity call to confirm the credentials belong to the same partition as the
configured regions; credentials that belong to the other partition are named as
that. The account and ARN that STS returns are never printed.
The command exits 0 when the add-on can start and 1 when it cannot. While
`SEMOSS_COST_ENABLED` is not `true` the add-on starts regardless, so problems
are shown as warnings.

Then start the service. `serve` runs the same check first and, if anything is
wrong, prints the list and exits without a traceback:

```bash
uv run --frozen python -m semoss_cost serve --host 127.0.0.1 --port 8767
```

It runs one worker. Starting `uvicorn semoss_cost.platform:create_platform_app
--factory --workers 1` directly still works; a bad setting then stops it with the
same list as the exception message.

Do not launch a second process if the plugin is already running. The command runs
in the foreground; use your approved process manager with the same environment
and one worker for persistent operation. Merely creating an environment file does
not load it unless your launcher explicitly does so.

Open `http://127.0.0.1:8767/`. The add-on has **no sign-in of its own**: credentials are
entered only when logging in to SEMOSS. A browser that already holds a SEMOSS login goes
straight in (see "Using the SEMOSS login" below); a browser that does not is told to sign in
to SEMOSS first, and the page links to SEMOSS when `SEMOSS_COST_PLATFORM_LOGIN_URL` is set.

- Administrators are directed to `/admin`.
- Other users are directed to `/my-costs`.
- `/native-reports` provides saved AI report views.

Opening a protected page without a SEMOSS login returns to the start page. API calls without
one return HTTP 401.

### Using the SEMOSS login

Users sign in to SEMOSS and nowhere else. On every request the add-on takes the SEMOSS
session cookie (`SEMOSS_COST_PLATFORM_COOKIE_NAME`) the browser sent, asks SEMOSS who that is
and what they may see, and acts as that user. Administrators are those SEMOSS reports as
administrators. There is no password form, no second session, no add-on cookie and no sign-out
button: signing out of SEMOSS ends access at the next request.

- The add-on holds a connection per SEMOSS login in memory for at most 15 minutes, found by a
  digest of the cookie, and checks with SEMOSS on every request. A user whose SEMOSS login
  ended is refused at once, and the connection is dropped.
- A change (a `PUT`, `POST` or `DELETE`) also needs the token a page reads from
  `GET /platform/session`. It is derived from the SEMOSS cookie with a secret held only in the
  process, so a page on another site that makes the browser send the cookie still cannot
  change anything. A change that carries an `Origin` header from another site is refused; one with no `Origin` header (a script, not a browser) is allowed, because it still needs the token and the SEMOSS cookie.
- A cookie SEMOSS refuses is remembered for 30 seconds so stray cookies cannot make the
  add-on call SEMOSS repeatedly.
- The add-on never sees a password and never signs the user out of SEMOSS.
- `SEMOSS_COST_PLATFORM_LOGIN_URL` (optional) is the address of SEMOSS's own sign-in page, shown
  as a link to a visitor who is not signed in. It must be HTTPS (or loopback HTTP).

**The operating requirement.** The browser has to send the SEMOSS cookie to the add-on.
Cookies are scoped by host and path, not by port, so this works when the add-on is served
under the same address as SEMOSS (for example behind the same ingress, see
`SEMOSS_COST_BASE_PATH`) and the cookie's `Path` covers the add-on's path. A SEMOSS cookie set
with a path such as `/Monolith` is **not** sent to the add-on at `/`; serve the add-on under a
path the cookie covers, or have SEMOSS set the cookie with `Path=/`. A page that gets no cookie
shows "Sign in to SEMOSS", and the 401 names `SEMOSS_COST_PLATFORM_COOKIE_NAME` and the
same-address requirement, so a misplaced deployment is not mistaken for a signed-out user. When
the add-on is framed by SEMOSS, the framed page works when SEMOSS's cookie is sent to it as
above. The add-on sends the cookie only to the configured `SEMOSS_COST_PLATFORM_URL`, and it
does see the user's real SEMOSS session cookie (never a password): run it only on
infrastructure you trust with that.

`SEMOSS_COST_USE_SEMOSS_SESSION` and `SEMOSS_COST_COOKIE_SAMESITE` no longer exist; if either
is set, `python -m semoss_cost check` says it is ignored.

Check the process from another terminal:

```bash
curl --fail --silent --show-error http://127.0.0.1:8767/health
```

An enabled service returns `{"status":"ok"}`. This is a process-health check,
**not** proof of SEMOSS access, complete usage data, or billing accuracy. Confirm
that a SEMOSS user is recognised and perform an authorized metadata sync to validate those access paths.

### Environment settings

| Variable | Required/default | Meaning |
| --- | --- | --- |
| `SEMOSS_COST_ENABLED` | Default `false` | Registers the connected plugin when `true`. Accepts case-insensitive `true`/`false`, not `1`/`0` or `yes`/`no`. |
| `SEMOSS_COST_PLATFORM_URL` | Required when enabled | SEMOSS Monolith base URL, including its context path. |
| `SEMOSS_COST_PUBLIC_URL` | `http://127.0.0.1:8767` | Exact browser origin used for host, origin, and cookie checks. No path, query, credentials, or fragment. |
| `SEMOSS_COST_PLATFORM_CA` | Optional | Trusted CA file for the upstream SEMOSS TLS connection; otherwise normal certificate trust is used. |
| `SEMOSS_COST_PLATFORM_TIMEZONE` | `UTC` | IANA timezone of source timestamps. Match the SEMOSS source, not a viewer's preferred display timezone. Every report counts calendar days in this timezone (sync windows, report dates, day groups, budget windows, run-out dates). The ledger is bound to it: changing it later needs a new ledger. |
| `SEMOSS_COST_PLATFORM_COOKIE_NAME` | `monolith` | SEMOSS's session-cookie name; change only when the instance uses another name. The add-on looks for this cookie on every request, so a wrong name shows every visitor as signed out, and the 401 names this setting. |
| `SEMOSS_COST_PLATFORM_LOGIN_URL` | unset | Optional address of SEMOSS's own sign-in page (HTTPS, or loopback HTTP). A visitor who is not signed in to SEMOSS sees a link to it. The add-on never asks for credentials itself. |
| `SEMOSS_COST_DB` | `data/platform.db` | Persistent SQLite ledger path, relative to the process working directory unless absolute. The file is created readable by its owner only (mode 0600); an older, more open file is tightened at startup. |
| `SEMOSS_COST_AWS_ENABLED` | Default `false` | Turns on AWS usage estimates (see the AWS section). Needs the `aws` extra. |
| `SEMOSS_COST_AWS_REGIONS` | Required when enabled (or `AWS_REGION`) | Comma-separated regions to read. |
| `SEMOSS_COST_AWS_PRICE_FILE` | Optional | Price catalog built by `python -m semoss_cost.aws_prices`, loaded at start-up. |
| `SEMOSS_COST_AWS_PRICE_API` | Default `false` | Also refresh prices from the AWS Price List API at each sync. |
| `SEMOSS_COST_AWS_TAG` | Optional `Key=Value` | Count only resources with this tag. |
| `SEMOSS_COST_AWS_SYNC_SECONDS` | Default `300`, 10 to 3600 | How long a sync may keep starting new services. After that it stops, reads nothing more, and says what it left out (see *A sync that runs long*). |
| `SEMOSS_COST_AWS_BEDROCK_MODELS` | Optional `id=Name;id=Name` | Map Bedrock model IDs to price-list model names. When a model has no price, the note suggests the price-list name with the same version (for example `gpt-6.3-astra` and "OpenAI GPT-6.3 Astra"); when no name has that version it lists the other versions without a ready-made setting, because they can be priced differently. Check it is the same model before using one. |
| `SEMOSS_COST_AWS_BEDROCK_ENGINES` | Optional `engine-id=bedrock-model-id;...` | Pair a SEMOSS model engine with a Bedrock model when their names do not match, for the Bedrock check. |
| `SEMOSS_COST_AWS_BEDROCK_LOG_GROUP` | Optional CloudWatch log group name | The log group that receives Bedrock model-invocation logging. Turns on the call-by-call check. |
| `SEMOSS_COST_DATABRICKS_ENABLED` | Default `false` | Turns on Databricks DBU estimates (see the Databricks section). Needs no extra package. |
| `SEMOSS_COST_DATABRICKS_HOST` | Required when enabled | The workspace URL, `https://...`, with no path or credentials. |
| `SEMOSS_COST_DATABRICKS_WAREHOUSE_ID` | Required when enabled | The SQL warehouse that runs the billing query. |
| `SEMOSS_COST_DATABRICKS_TOKEN` or `SEMOSS_COST_DATABRICKS_TOKEN_FILE` | One required when enabled | The access token of a dedicated service principal. Prefer the file form so the secret is not in the process environment listing. Set only one. |
| `SEMOSS_COST_DATABRICKS_WORKSPACE_IDS` | Optional, comma-separated numbers | Count only these workspaces. Empty means everything the token can see in the account. |
| `SEMOSS_COST_DATABRICKS_CA` | Optional | Trusted CA file for the Databricks TLS connection. |
| `SEMOSS_COST_SNOWFLAKE_ENABLED` | Default `false` | Turns on Snowflake credit estimates (see the Snowflake section). Needs no extra package. |
| `SEMOSS_COST_SNOWFLAKE_ACCOUNT` | Required when enabled | The account identifier used in the host name, such as `myorg-myaccount`. The add-on calls `https://<account>.snowflakecomputing.com`. |
| `SEMOSS_COST_SNOWFLAKE_WAREHOUSE` | Required when enabled | The warehouse that runs the usage queries. |
| `SEMOSS_COST_SNOWFLAKE_TOKEN` or `SEMOSS_COST_SNOWFLAKE_TOKEN_FILE` | One required when enabled | A programmatic access token (or OAuth token) of a dedicated user. Prefer the file form. Set only one. |
| `SEMOSS_COST_SNOWFLAKE_TOKEN_TYPE` | `PROGRAMMATIC_ACCESS_TOKEN` (default) or `OAUTH` | How Snowflake should read the token. |
| `SEMOSS_COST_SNOWFLAKE_ROLE` | Optional | The role to run the queries as. |
| `SEMOSS_COST_SNOWFLAKE_CREDIT_USD` | Optional, a number above 0 | What one credit costs you. Without it only credits are shown and dollars are unavailable. |
| `SEMOSS_COST_SNOWFLAKE_ENGINE_IDS` | Optional, comma-separated SEMOSS database ids | The SEMOSS databases that point at Snowflake, so a query that left no tagged statement is reported. |
| `SEMOSS_COST_SNOWFLAKE_CA` | Optional | Trusted CA file for the Snowflake TLS connection. |
| `SEMOSS_COST_BIGQUERY_ENABLED` | Default `false` | Turns on BigQuery query cost (see the BigQuery section). Needs no extra package, except `gcp` when `SEMOSS_COST_BIGQUERY_ADC` is used. |
| `SEMOSS_COST_BIGQUERY_PROJECTS` | Required when enabled | Comma-separated Google Cloud project ids that SEMOSS queries run in. Lowercase letters, digits and hyphens. |
| `SEMOSS_COST_BIGQUERY_LOCATIONS` | Optional, default `us` | Comma-separated dataset locations to read job history for, such as `us,eu,europe-west1`. Job history is kept per location. |
| `SEMOSS_COST_BIGQUERY_TOKEN`, `SEMOSS_COST_BIGQUERY_TOKEN_FILE` or `SEMOSS_COST_BIGQUERY_ADC=true` | Exactly one required when enabled | An OAuth access token, a file holding one (read again on every sync, so a refreshed token works), or Application Default Credentials through `google-auth` (install the `gcp` extra). An access token lasts about an hour, so on a server prefer `ADC`. |
| `SEMOSS_COST_BIGQUERY_TIB_USD` | Optional, a number above 0 | What one TiB of on-demand query costs you (Google's list price is per location). One price applies to every location. Without it only bytes are shown and dollars are unavailable. |
| `SEMOSS_COST_BIGQUERY_ENGINE_IDS` | Optional, comma-separated SEMOSS database ids | The SEMOSS databases that point at BigQuery, so a query that left no labelled job is reported. |
| `SEMOSS_COST_BIGQUERY_CA` | Optional | Trusted CA file for the BigQuery TLS connection. |
| `SEMOSS_COST_OPENAI_ENABLED` | Default `false` | Turns on the OpenAI usage report (see the model provider section). Needs no extra package. |
| `SEMOSS_COST_OPENAI_ADMIN_KEY` or `SEMOSS_COST_OPENAI_ADMIN_KEY_FILE` | Exactly one required when enabled | An OpenAI organization admin key. The file form is read again on every sync, so a rotated key works. |
| `SEMOSS_COST_OPENAI_PROJECT_IDS` | Optional, comma-separated | Count only these projects. Empty means everything the key can see. |
| `SEMOSS_COST_OPENAI_MODELS` | Optional, `engine_id=model` pairs, comma-separated | Maps a SEMOSS model engine to OpenAI's model name where the names differ. Without it models are matched by name. |
| `SEMOSS_COST_ANTHROPIC_ENABLED`, `_ADMIN_KEY`, `_ADMIN_KEY_FILE`, `_WORKSPACE_IDS`, `_MODELS` | As for OpenAI | The same settings for Anthropic. The key is an Anthropic organization admin key (`sk-ant-admin...`); the filter is by workspace id. |
| `SEMOSS_COST_ZILLIZ_ENABLED`, `_ADMIN_KEY`, `_ADMIN_KEY_FILE`, `_CLUSTER_IDS` | As for OpenAI | The same settings for Zilliz Cloud, the managed vector database. The key is a Zilliz Cloud API key of an organization owner or billing admin; the filter is by cluster id. `_MODELS` is not accepted, because Zilliz Cloud reports no models. |
| `SEMOSS_COST_OPENAI_CA`, `SEMOSS_COST_ANTHROPIC_CA`, `SEMOSS_COST_ZILLIZ_CA` | Optional | Trusted CA file for the provider's TLS connection. |
| `SEMOSS_COST_DATABRICKS_ENGINE_IDS` | Optional, comma-separated SEMOSS database ids | The SEMOSS databases that point at Databricks. With them, a SEMOSS query that left no tagged Databricks statement is reported; without them only tagged statements are compared. |
| `SEMOSS_COST_AWS_BEDROCK_LOG_REGION` | Optional region, default the first AWS region | Region of that log group. |
| `SEMOSS_COST_AWS_BEDROCK_CALLER` | Optional text, such as the role name | Count only invocation-log records whose caller identity contains this text. Set it to the role SEMOSS runs as, so other callers in a shared account are left out. |
| `SEMOSS_COST_AWS_ATHENA_ENGINES` | Optional, comma-separated SEMOSS database ids | The SEMOSS databases that point at Athena. With them, a SEMOSS query that left no tagged Athena query is reported; without them only tagged Athena queries are compared. |
| `SEMOSS_COST_ALERT_WEBHOOK_URL` | Optional `https` URL | Send budget alerts to a chat or automation webhook (Slack, Teams incoming webhook, or anything that accepts a JSON POST). Treated as a secret: never shown by the API or logs. `http` is allowed only for a literal loopback address. |
| `SEMOSS_COST_ALERT_SMTP_HOST` | Optional host name | Send budget alerts by email through this SMTP server. Also needs `SEMOSS_COST_ALERT_MAIL_FROM` and `SEMOSS_COST_ALERT_MAIL_TO`. |
| `SEMOSS_COST_ALERT_SMTP_PORT` | Default `587` | SMTP port. |
| `SEMOSS_COST_ALERT_SMTP_SECURITY` | `starttls` (default), `ssl` or `none` | Certificate-verified encryption. `none` is allowed only to a literal loopback host. |
| `SEMOSS_COST_ALERT_SMTP_USER`, `SEMOSS_COST_ALERT_SMTP_PASSWORD` | Optional, set together | SMTP login. The password is a secret and never shown. |
| `SEMOSS_COST_ALERT_MAIL_FROM`, `SEMOSS_COST_ALERT_MAIL_TO` | Plain `name@domain` addresses | Sender, and up to 20 comma-separated recipients. |
| `SEMOSS_COST_ALERT_INCLUDE_USERS` | Default `false` | Name the largest **users** in outgoing messages. Off by default so a chat channel does not become a list of who spent what. |
| `SEMOSS_COST_AUTOSYNC_DAYS` | Default `0` (off), max `90` | When set, a SEMOSS **administrator's** first request starts a background catch-up that reads model and database metadata for every closed day in that look-back not already covered by a completed sync. It uses that administrator's own SEMOSS session; no credential is stored, so collection stops when that session ends (15 minutes). Today is never read, and a day read before it closed is re-read. Progress and failures appear under `autosync` in `/platform/status`. |
| `SEMOSS_COST_MAX_HEAVY_READS` | Default `4`, range `1`-`64` | How many large reads (usage, workspace, model comparison, custom reports, allocations, budget evaluation, forecast) may run at once. A request that cannot get a slot within 10 seconds gets `503` with `Retry-After`. See *Sizing memory* below. |
| `SEMOSS_COST_READ_MEMORY_MB` | Range `32`-`65536`; default 30% of the container's memory limit, or `384` when no limit is visible | The memory the in-memory reads may reserve between them. See *Sizing memory* below. |
| `SEMOSS_COST_MALLOC_ARENAS` | Default `2`, range `0`-`64` | On Linux with glibc, caps the number of malloc arenas at startup and returns freed memory to the system shortly after each large read. `0` leaves the allocator alone. Ignored where glibc is not in use. An explicit `MALLOC_ARENA_MAX` in the environment is respected instead of this cap. See *Sizing memory* below. |
| `SEMOSS_COST_FRAME_ANCESTORS` | Default empty (no page may be framed). Up to 8 origins, comma or space separated; each an `https://` origin or `http://127.0.0.1` with no path (`localhost` and `[::1]` are refused, see below) | The sites allowed to show the **embedded usage-by-application page** (`/embed/applications`) in a frame, for example the SEMOSS address. Only that page can be framed; every other page keeps `frame-ancestors 'none'`. A malformed value stops startup with a message naming this setting. See *Show usage by application inside SEMOSS*. |

### Sizing memory

Most reads stream from the ledger and use almost no extra memory however large the window is
(the usage table). A few do not, because they summarise a whole window at once: the workspace
overview and budget cards, model comparison, custom reports, allocations, budget
evaluation and the forecast. Before reading, each of these counts the rows it is about to
load and reserves its estimated size from a shared pool, `SEMOSS_COST_READ_MEMORY_MB`.
When the pool is spoken for the request waits up to 10 seconds and is then turned away with
`503` and `Retry-After: 5`, with a message asking the person to try again. A single request larger
than the whole pool still runs, alone, so a big window is slow to get a turn rather than
impossible. The check run after each sync waits up to two minutes instead of giving up.

Rule of thumb, measured on a synthetic ledger and rounded up:

| Read | Memory per row |
|---|---|
| Priced events: model comparison, allocations, forecast, workspace usage | about 5.5 KB per stored event in the window |
| Budgets (workspace budget cards, budget evaluation) | about 9.5 KB per stored event in the largest budget window |
| Custom reports, and the SEMOSS side of model comparison | about 3.5 KB per SEMOSS row (one model call is two rows) |

For example, a budget over a month with 25,000 model calls needs about 240 MB for the one
request that evaluates it. Plan the container as: the service itself (about 70 MB), plus the
pool, plus headroom. The default of 30% of the container limit suits most deployments; if
one request alone is bigger than the pool (a very large budget window), either raise the
pool or shorten the window. The pool is a safety limit, not a reservation: memory not in
use stays available to everything else.

Row counts are not the only thing that sets the container's peak. On Linux with glibc, each
worker thread gets its own malloc arena and freed memory is not given back, so memory use
keeps climbing over many requests even when few run at once. In a 1 GiB test container, eight
parallel reports reached 839 MB with the default allocator and 316 MB with two arenas. The
service therefore sets two arenas when it starts (the same effect as the environment variable
`MALLOC_ARENA_MAX=2`, which you can set yourself instead and which is then respected) and asks
glibc to return freed memory about a second after each large read. This does nothing on other
platforms (macOS, Windows, Alpine/musl). `SEMOSS_COST_MALLOC_ARENAS=0` turns it off. The
**Status** response shows what was applied under `memory`: `read_pool_mb`, `malloc_arena_cap`
and `malloc_trim`.

URLs outside literal loopback require HTTPS. Local HTTP is allowed for
`127.0.0.1` and `::1`, not arbitrary hosts. For non-local access, use an approved
HTTPS deployment at a dedicated origin, such as `https://costs.example.org`;
subpath hosting is not supported by this configuration. Keep native credentials
out of command arguments, configuration examples, source control, and logs.

### One page for every cloud

The **Cloud usage estimates** section of the Integrations page shows every enabled cloud
together: one status list, one **Sync cloud usage for the selected dates** button, one totals
table and one lines table. A cloud's name appears in those tables only when more than one
cloud is enabled. Each cloud is its own figure on its own basis. The page never adds clouds
together, and a line with no price is unavailable, not zero.

AWS, Azure and GCP are built in. The rest of the add-on is cloud-neutral, so another
cloud is one provider class and no page changes:

| Route (admin only) | What it does |
| --- | --- |
| `GET /platform/cloud` | The enabled clouds, each with its `id` and `label`. |
| `GET /platform/cloud/{cloud}/status` | One cloud's status, `summary` and `details`. `{"enabled": false}` when off. |
| `POST /platform/cloud/{cloud}/sync` | Sync one cloud for a closed window. |
| `POST /platform/cloud/{cloud}/estimates` | One cloud's stored lines, totals and notes. |
| `POST /platform/cloud/sync` | Sync every enabled cloud. One cloud failing does not hide the others: each result is either its lines or an `error` with a `status_code`. |
| `POST /platform/cloud/estimates` | Every enabled cloud's lines merged and sorted, with per-cloud totals and notes. |

The older `/platform/aws/status`, `/platform/aws/sync` and `/platform/aws/estimates` routes
return the same bodies as the AWS entries above and stay for existing callers.
`/platform/aws/prices` and the Bedrock check stay AWS-specific.

**Adding a cloud.** Implement the `CloudProvider` protocol in `semoss_cost/cloud.py`: an `id`
(`aws`, `azure` or `gcp`), a `label`, a `basis` and `basis_text` (so forecasts name where the
figure came from), a `price_basis` and `exclusions` sentence, `load_prices()`, `status()`,
`sync(window, now)` returning a `CloudCollection` of `CloudDayLine` rows, and
`service_notes(services)`. Pass it to `create_platform_app(cloud_providers=[...])`. The
forecast series, allocation pools (`<cloud>-<service>`), ledger and page then pick it up.
`semoss_cost/aws_provider.py`, `semoss_cost/azure_provider.py` and `semoss_cost/gcp_provider.py` are the worked examples. Not every cloud is verified against a
live account: say so in the provider's `status()` text until it is.

The ledger keeps these in `cloud_price_catalog`, `cloud_lines` and `cloud_syncs`, keyed by
cloud. Rows from the earlier `aws_price_catalog`, `aws_lines` and `aws_syncs` tables are copied
over once on first start. The old tables are left in place and are never read again.

### A native cloud summary for another page (same-origin proxy)

`GET /platform/cloud/summary?start=YYYY-MM-DD&end=YYYY-MM-DD` (administrators only, 1 to 31
days, the end exclusive) returns what a page needs to draw every enabled cloud without
reading line by line: per cloud its label, its basis sentence, one entry per day
(`known_usd` and `unpriced_lines`), totals per service, how many days have any estimate, and
the cloud's caveats. Each cloud is its own series and nothing is added across clouds. A day
with no priced line has `known_usd: null`, which means unavailable, never zero. With no cloud
enabled the answer is an empty `clouds` list, not an error, so the page can say so. It is a
read and a `GET`, so a page served from the same origin as SEMOSS can call it with the SEMOSS
login it already holds (see "Using the SEMOSS login" above); it has no CORS and needs none.

The semoss-ui Cost tab uses it. To turn that on, have the reverse proxy in front of SEMOSS send
a path on the SEMOSS origin to the add-on, and name that path in the client's
`cost-plugin.json` (`"apiPath": "/cost/"`). For example with nginx:

```nginx
location /cost/ {
    proxy_pass http://127.0.0.1:8767/;   # the trailing slash drops the /cost prefix
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

Two things must hold for the read to be signed in. The SEMOSS cookie's `Path` has to cover
the proxy path (a cookie set with `Path=/Monolith` is not sent to `/cost/`, so either set it
with `Path=/` or mount the proxy under `/Monolith/cost/`), and the proxy must pass the
`Cookie` header through. The add-on sets no cookie at all.
The Cost tab shows a plain message for a 401 (no cookie arrived) and a 403 (not an
administrator).

The same proxy can serve the add-on's own pages (the start page, the administrator and
personal workspaces, the reports page and the framed page) if the add-on is told the prefix:

```bash
export SEMOSS_COST_BASE_PATH=/cost
```

The proxy must still remove the prefix before the request reaches the add-on (the trailing
slash in the example above); the add-on keeps answering at its own root. With the setting,
every link and script address in a page it sends starts with `/cost/`, its scripts send their
calls and redirects through `/cost/`, a visitor without a SEMOSS login is sent to `/cost/`. Without the setting nothing changes. The value is a
plain path of up to four segments (`/cost`, `/semoss/cost`); anything else, such as a query
or a `..` segment, stops the add-on starting, and `python -m semoss_cost check` reports it. The
public URL (`SEMOSS_COST_PUBLIC_URL`) stays an origin without a path. A request that reaches
the add-on with the prefix still on it is not found, so a proxy that does not strip it shows
a missing page instead of a half-working one. The page policy is unchanged (no `<base>` tag is
used). Checked in Chrome through a stripping proxy against the synthetic demo: a visitor with
no SEMOSS login saw the "Sign in to SEMOSS" page with a link, picking a persona on the demo's
stand-in SEMOSS page led straight into the administrator workspace with data, the framed page
worked and then showed the same notice once the cookie was dropped, a change without the write
token was refused, and every request the pages made went through `/cost/`. The browser held
one cookie, SEMOSS's; the add-on set none. A live check through a real SEMOSS and a same-origin proxy
found the read working as designed: 401 with no SEMOSS cookie, 200 for an administrator, 403
after switching to another account, 401 after signing out of SEMOSS, and 401 for a write that
carries only the SEMOSS cookie. That SEMOSS set its cookie with `Path=/`.

### An owner's summary of their own applications

`GET /platform/owned/summary?start=YYYY-MM-DD&end=YYYY-MM-DD` answers a question the
administrator-only reports cannot: what are the applications I own costing? Any signed-in
person can call it, not only administrators, and it is a `GET`, so a page on the SEMOSS origin
can use the SEMOSS login it already holds, as with the cloud summary above.

An application is listed only when SEMOSS reports the caller's own role on it as Owner (its
interface calls the role Author), whether the grant is direct or through a group. Edit and
read-only roles are not owners, and a role SEMOSS does not state is never treated as owner.
For each application the reply has its totals, one entry per day, totals per kind (model or
database) and the most used resources, summed over everyone who used the application. It
never lists a user or an individual operation, so being an owner does not reveal who did
what; an administrator's shared reports remain the only way to see that. Recorded cost and
usage estimate are separate fields and are never added together, and an amount nobody could
price is `null`, which means unavailable, never zero. A day with no usage has
`has_usage: false`. Before the first sync the reply says `synced: false` rather than showing
zero. Cloud-account cost is not split by application and stays administrator-only.

`limit` (1 to 200 applications, default 50) and `resources_per_application` (1 to 50, default
10) bound the reply. An application that used more than 2,000 distinct resources in the window
keeps exact totals but lists only the first 2,000 resources and says so in
`resources_truncated`.

The list route `GET /platform/applications` now also carries each application's `role` for the
caller (`OWNER`, `EDIT`, `READ_ONLY`, or `null` when SEMOSS did not say, and always `null` in
the administrator's all-applications list).

### AWS usage estimates (no Cost Explorer or billing access)

Some AWS accounts cannot use Cost Explorer or billing APIs, for example accounts in
the `aws-us-gov` partition. The plugin can still estimate AWS cost from what the
account **does** allow: read-only inventory and CloudWatch usage metrics, priced with AWS's
published on-demand list prices. This is off by default and works in any AWS partition.

It reads only metadata and metrics with the process's own AWS identity (the default
credential chain, normally an instance or task role). It never accepts or stores access
keys, and it never reads an invoice. Every figure is a **usage estimate at list price**:
discounts, reservations, savings plans, credits, taxes and support are excluded, and a line
with no price is unavailable, not zero.

#### Which partition this is, and which cost paths it leaves open

AWS keeps its regions in separate partitions, and that decides how a cost figure can be
obtained. The add-on works the partition out itself and shows it above the AWS estimates
(and in `GET /platform/aws/status` as `partition`). It reads the partition from the configured
regions (`us-gov-*` is `aws-us-gov`, `cn-*` is `aws-cn`) and then confirms it by asking STS who
the credentials belong to (`sts:GetCallerIdentity`, which needs no IAM permission). Only the
partition word is kept: the account id and the ARN are never stored, logged or returned. If the
check fails, the regions decide and the panel says so; it is retried on the next read.

| Path | Commercial (`aws`) | US government (`aws-us-gov`) |
| --- | --- | --- |
| Usage estimate from inventory and CloudWatch | Yes | Yes |
| Price List API (live list prices) | Yes, from `us-east-1` | No. It is only served from commercial endpoints. Build a price file with `python -m semoss_cost.aws_prices` and set `SEMOSS_COST_AWS_PRICE_FILE`. |
| Cost Explorer (what AWS billed) | Yes: `ce:GetCostAndUsage`, $0.01 per request, about a day late, tag breakdowns need an activated cost allocation tag | Not with these credentials. Billing for the partition lives in the linked commercial account, so call Cost Explorer there with separate commercial credentials. |
| Cost and Usage Report / data export | Yes, to an S3 bucket in the account | Created in the linked commercial account, then copied into an S3 bucket in the government partition |

Cost Explorer and the Cost and Usage Report are listed so you know what exists, but **this
add-on does not read either yet**; the panel says so on each line. Other partitions are shown as
"not verified". When the credentials are confirmed to be in a partition that cannot reach the
Price List API, a sync with `SEMOSS_COST_AWS_PRICE_API=true` skips that call and says why instead
of failing, and uses the stored price file. If the configured regions and the credentials are in
different partitions, or the regions span two partitions, the panel warns: one set of credentials
cannot reach both.

Bedrock tokens are priced at the model's standard on-demand price. A model called through a
global inference profile (`global.` prefix) is priced at its global price, which the price list
lists separately and which can differ. Models the price list does not carry, such as Titan,
stay unpriced until you map them; an unpriced line is never counted as zero.

The Bedrock estimate comes only from the token counts CloudWatch reports, so cache read and
write tokens, a model whose tokens CloudWatch does not report, and other regions can be missing
and the total can be well below the invoice (the panel says so when Bedrock lines are present).
Compare it with Cost Explorer, which bills each model under its own "Amazon Bedrock" service.

A sync lists one note for each Bedrock model it cannot price, after a first line that counts them
and names the first twelve, so a long list cannot hide that models are unpriced. A response keeps
at most 200 notes and says how many it left out. A model that is in the price list but only has
no global price (a `global.` profile of a model the price list prices in-geography only) says so
and is priced when you use the profile without the `global.` prefix, not a mapping. Names that
differ only in spelling ("Nova 2.0 Lite" for `nova-2-lite`, "Gemma 3 12B" for
`gemma-3-12b-it`, a price-list entry written like an id such as `xai.grok-4.6`) are matched as the
same version; a name that matches only by model name is listed as another version, with no
ready-made setting, because it may be priced differently.

EC2 is priced as on-demand instance hours, so instances covered by a Savings Plan or a
reservation cost less than the estimate shows (the panel says so when EC2 lines are present).
Price List reads retry with backoff when the API throttles, because one throttled page would
otherwise leave a whole service without prices for that sync. EBS prices use each volume
type's standard rate, not the Multi-AZ variants the price list also carries.

**1. Install the optional dependencies** (`boto3` to read AWS, `ijson` to read large price files):

```bash
uv sync --python 3.11 --frozen --extra aws
```

**2. Build a price catalog.** AWS publishes one price file per service and region. Download the
ones you need from a machine that can reach them, then convert them into one small catalog:

```bash
REGION=us-gov-west-1   # use your region
for offer in AmazonEC2 AmazonRDS AmazonS3 AmazonECS AmazonBedrock AmazonBedrockFoundationModels AWSELB AmazonEFS AWSSecretsManager awskms AmazonCloudWatch AmazonES AmazonElastiCache AmazonRedshift AmazonAthena; do
  curl -fsS -o "$offer.json" \
    "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/$offer/current/$REGION/index.json"
done
uv run --frozen --extra aws python -m semoss_cost.aws_prices --out aws-prices.json --region "$REGION" \
  --offer AmazonEC2=AmazonEC2.json --offer AmazonRDS=AmazonRDS.json --offer AmazonS3=AmazonS3.json \
  --offer AmazonECS=AmazonECS.json --offer AmazonBedrock=AmazonBedrock.json \
  --offer AmazonBedrockFoundationModels=AmazonBedrockFoundationModels.json \
  --offer AWSELB=AWSELB.json --offer AmazonEFS=AmazonEFS.json \
  --offer AWSSecretsManager=AWSSecretsManager.json --offer awskms=awskms.json \
  --offer AmazonCloudWatch=AmazonCloudWatch.json --offer AmazonES=AmazonES.json \
  --offer AmazonElastiCache=AmazonElastiCache.json --offer AmazonRedshift=AmazonRedshift.json --offer AmazonAthena=AmazonAthena.json
```

The EC2 file is several hundred MB; it is streamed, not loaded into memory. Copy `aws-prices.json`
to the plugin host. Re-running with `--merge aws-prices.json` refreshes only the offers and
regions you pass. If the host can reach the AWS Price List API with its own credentials, set
`SEMOSS_COST_AWS_PRICE_API=true` to refresh prices at each sync; any failure keeps the stored
catalog and is reported.

**A sync that runs long.** Every AWS call uses short limits (5 seconds to connect, 30 to read,
three attempts), so an endpoint the host cannot reach fails in seconds instead of holding the
sync for minutes. A sync also has a total budget, `SEMOSS_COST_AWS_SYNC_SECONDS`. Once it is
spent, the sync starts no further service and returns `complete: false` with `not_reached`
naming each service it never read. Lines already stored for those services are kept, not
deleted, and may be out of date. A service already running when the budget ends is allowed to
finish. Sync a shorter window, or raise the budget, to cover what was left.

**A sync whose credentials were refused.** If AWS rejects the credentials (wrong, expired, or
from the other partition), or cannot be reached, nothing was read, so the sync returns
`complete: false` with each service in `not_reached`, a first note that says why in words, and
`lines: 0`. Lines already stored for those services are kept, not deleted. A service that is
reachable but refuses one call (for example access denied) is still a note on an otherwise
complete sync. `python -m semoss_cost check --online` names the problem.

The Azure and GCP syncs behave the same way. Azure refusing the identity (a 401, or no token
could be had from its sign-in library) or being unreachable, and Google refusing the identity
(a 401, or no access token) or being unreachable, make that step `not_reached`, keep its stored
lines, and lead the notes with what was refused in words. The first note ends by naming what to
check: the identity the add-on runs as for Azure, the service account for GCP. A step that is
reachable but not allowed (`AuthorizationFailed`, `PERMISSION_DENIED`) is still a note. No note
carries a library's own text or an exception class name.

**Long lists of lines.** The estimate, Databricks, Snowflake, BigQuery and model provider lists return up to 500 lines
at a time. Each reply carries `total_lines`, `returned_lines`, `offset`, `truncated` and
`next_offset`, plus a `page_note` that says which lines it shows. Send `offset` with the dates
to read the next lines (the page has a button for it). The totals always count every line.

**3. Turn it on:**

```bash
export SEMOSS_COST_AWS_ENABLED=true
export SEMOSS_COST_AWS_REGIONS=us-gov-west-1
export SEMOSS_COST_AWS_PRICE_FILE=/etc/semoss-cost/aws-prices.json
# Optional: only count resources carrying this tag, so other workloads in the account are not included.
export SEMOSS_COST_AWS_TAG=app=semoss
# Optional: map a Bedrock model ID to its price-list name when it cannot be matched automatically.
export SEMOSS_COST_AWS_BEDROCK_MODELS='us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0=Claude Sonnet 4.5'
```

**4. Grant read-only access** to the process's role. All actions are read-only; the last is only
needed for `SEMOSS_COST_AWS_PRICE_API=true`. The [Required permissions](#required-permissions)
section explains each action and which ones depend on a setting:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": [
      "ec2:DescribeInstances", "ec2:DescribeVolumes", "ec2:DescribeNatGateways",
      "elasticloadbalancing:DescribeLoadBalancers", "elasticloadbalancing:DescribeTags",
      "elasticfilesystem:DescribeFileSystems",
      "secretsmanager:ListSecrets", "kms:ListKeys", "kms:DescribeKey",
      "logs:DescribeLogGroups",
      "es:ListDomainNames", "es:DescribeDomains", "es:ListTags",
      "elasticache:DescribeCacheClusters", "elasticache:DescribeServerlessCaches",
      "elasticache:ListTagsForResource", "redshift:DescribeClusters",
      "athena:ListWorkGroups", "athena:ListQueryExecutions", "athena:BatchGetQueryExecution",
      "athena:ListTagsForResource", "sts:GetCallerIdentity",
      "rds:DescribeDBInstances", "rds:DescribeDBClusters", "rds:ListTagsForResource",
      "ecs:ListClusters", "ecs:ListServices", "ecs:DescribeServices", "ecs:DescribeTaskDefinition",
      "s3:ListAllMyBuckets", "s3:GetBucketLocation", "s3:GetBucketTagging",
      "cloudwatch:GetMetricStatistics", "cloudwatch:ListMetrics",
      "pricing:GetProducts"
    ],
    "Resource": "*"
  }]
}
```

A SEMOSS administrator then opens **Integrations -> AWS usage estimates**, picks the dates and
selects **Sync AWS usage**. A service the role cannot read is skipped and named in the notes; it
never fails the other services. Sync closed days; each sync replaces the stored estimate for the
days it covers.

What is estimated, and how:

| Service | Quantity observed | Priced as |
| --- | --- | --- |
| EC2 | Hours with CloudWatch samples, per instance (Linux or Windows, shared tenancy) | Instance type x hours |
| EBS | Volume size from the day the volume was created | GB-month, prorated per day |
| RDS | Running hours from CloudWatch; allocated storage while the instance exists | Instance class, engine and Single/Multi-AZ; storage type |
| Aurora | Provisioned instances: running hours. Serverless v2: each hour's average ACUs from CloudWatch, added up per day. Cluster storage: the volume's used size (`VolumeBytesUsed`) | Instance-hour or ACU-hour price, and storage per GB-month, each at the standard or IO-optimized price to match the cluster. I/O requests, backups and snapshots are not included |
| S3 | Average Standard-class size per bucket per day | GB-month with AWS's volume tiers shared across buckets |
| Fargate | Current running task count x task CPU and memory, assumed constant for the day | vCPU-hours and GB-hours, x86 or ARM |
| Bedrock | Input and output tokens per model per day | On-demand price per million tokens |
| Load balancers (ALB and NLB) | Hours since the balancer was created, and the day's `ConsumedLCUs` (the per-minute samples summed, divided by 60) | Hourly price, and the capacity-unit-hour price (LCU or NLCU), per balancer type. Gateway and Classic balancers are not read |
| NAT gateways | Hours between create and delete, and `BytesInFromSource` plus `BytesInFromDestination` per day | Hourly price, and the per-GB data-processed price. Gateways with provisioned bandwidth and regional gateways are not priced |
| Secrets Manager | One line a day for each secret since it was created (only the list of secrets is read, never a value) | The per-secret monthly price, prorated per day |
| KMS keys | One line a day for each customer-managed key that is not waiting for deletion (AWS-managed keys are free) | The per-key monthly price, prorated per day |
| CloudWatch Logs | Each log group's `IncomingBytes` per day, and its current stored size assumed for each day since creation | Ingestion per GB, and storage per GB-month. At most the 500 groups with the most data are read; infrequent-access groups are not |
| OpenSearch domains | Each domain's current data, dedicated-master and UltraWarm node counts, and EBS volume size, assumed for every day of the window (a domain's creation time is not available) | Instance-hour price per node type; EBS storage per GB-month by volume type (gp2, gp3, io1, magnetic). Provisioned IOPS and throughput are not included |
| ElastiCache | Node-based clusters: node count x hours since the cluster was created. Serverless caches: the day's consumed ECPUs and average stored size | On-demand node-hour price by node type and engine (Redis, Valkey, Memcached); the ECPU and GB-hour prices for serverless. Reserved nodes, backups and the serverless minimum size are not included |
| Redshift | Provisioned clusters: node count x the hours CloudWatch reports the cluster running (a paused cluster reports none) | On-demand node-hour price by node type. Managed storage and serverless workgroups are not estimated |
| Athena | Each finished query's bytes scanned, from Athena's own query history (kept 45 days), summed per day and workgroup | The per-terabyte price, applied the way Athena bills it: whole megabytes, at least 10 MB per query. Failed queries, DDL and reused results are $0. Queries on provisioned capacity, Spark and federated-query functions are not estimated |
| EFS | The file system's current size in each storage class (Standard, Infrequent Access, Archive), assumed constant since creation | GB-month by class, prorated per day; the One Zone price when the file system is One Zone |

Not estimated: provisioned IOPS and throughput, snapshots, requests, data transfer (other than the data a NAT gateway processes), S3 classes other
than Standard, Fargate Spot, Savings Plan or Reserved pricing, Bedrock batch, cache, long-context and
provisioned throughput, and anything not listed above. EC2 and RDS compute is counted only for hours
with CloudWatch samples, so stopped hours are not billed (RDS storage still is). An RDS or EBS volume deleted before the sync is not seen. A Bedrock model
is priced only when its ID matches a price-list name exactly after normalization or you map it.

How it joins the rest of the plugin:

- EC2, EBS, RDS, S3, Fargate, load balancer, NAT gateway, EFS, Secrets Manager, KMS, CloudWatch Logs, OpenSearch, ElastiCache, Redshift and Athena estimates become shared-cost pools named `aws-<service>`, allocated
  across users by request count exactly like a pool you declare, in **Allocate shared infrastructure**,
  budgets and forecasts. The allocation warns when the estimates cover fewer days than the window.
- Bedrock is **not** allocated. It is account-level model spend that SEMOSS model calls are already
  priced against through rates, so it is shown as a cross-check on those rates.

#### Bedrock check against SEMOSS

Under the AWS estimates, **Bedrock check against SEMOSS** (administrators only; also
`POST /platform/aws/bedrock-reconciliation` with `{"window": ..., "tolerance_percent": "5"}`) lines up what
SEMOSS recorded for each model with what CloudWatch counted for the same model and dates:
input and output tokens, SEMOSS recorded USD, and the Bedrock estimate in USD, with the gap
(Bedrock minus SEMOSS, as a percentage of SEMOSS) for each. It needs a SEMOSS model sync and an AWS
sync for the dates, and it is shown per model and per day.

- Models match by name: a SEMOSS engine called `Claude Sonnet 4.5` matches the Bedrock model
  `anthropic.claude-sonnet-4-5-...`. If names differ, set `SEMOSS_COST_AWS_BEDROCK_ENGINES`
  (`engine-id=bedrock-model-id`). `SEMOSS_COST_AWS_BEDROCK_MODELS` still maps Bedrock IDs to price-list names.
- A row is **Agrees** when both token counts and the USD figures are within the tolerance
  (default 5%), **Differs** when any is not, **Incomplete data** when a value is unknown, and
  **Only one side** when a model has usage in just one place. A missing value is unknown, never zero:
  SEMOSS calls with no recorded cost or no tokens, and Bedrock lines with no price, make that comparison unknown.
- A gap is a prompt to look, not proof of an error. Bedrock counts every caller in the account and
  region, SEMOSS models can run on another provider, Bedrock input tokens exclude cache reads and
  writes, and prompt caching, batch and long-context pricing are not estimated.
- SEMOSS calls logged without a model are shown under `unknown-model` and cannot be matched.
- **Shared AWS account.** CloudWatch reports Bedrock usage per model for the whole account and
  region, not per caller. If other teams or applications use the same model, their calls show as
  extra Bedrock usage (**Only one side**, or a gap beyond the tolerance). Run the check in an
  account or region used only by SEMOSS where you can, and read a Bedrock-side surplus as "someone
  else also used this model" until you have ruled that out.
- **Failed calls are not counted.** A call that fails before SEMOSS gets a response (for example,
  access denied on a model the account cannot use) leaves a SEMOSS room but no message rows. The
  add-on reads only what SEMOSS logs, so such a call is not an event and the failure count
  under-reports. Bedrock's own error logs and metrics are the place to see those. The same holds
  for any provider: a call that is refused or fails before SEMOSS logs it leaves no event.
- **Cache and thinking tokens.** When SEMOSS reports no cache or thinking tokens for a call, the
  add-on does not count them and marks the event as having unreported special tokens. A cost that
  depends on them is not covered by the estimate.
- **Prompt text is not read.** The add-on collects token counts, times and IDs, never prompts or
  replies. That describes the add-on only: if your AWS account has Bedrock model-invocation logging
  turned on, those logs can contain prompt text under the account's own access controls.
- Personal users see only their own allocated share, never the AWS lines or pool totals.

#### Call by call, from the Bedrock invocation log

CloudWatch metrics only give token totals per model for the whole account. If the account also
sends **Bedrock model-invocation logging** to CloudWatch Logs, the add-on can pair each SEMOSS
model call with Bedrock's own record of it. This is optional and off until you set
`SEMOSS_COST_AWS_BEDROCK_LOG_GROUP`; the add-on cannot turn invocation logging on.

- This check reads CloudWatch Logs with `boto3`, so install the add-on with its aws extra
  (`uv sync --extra aws`, as in the AWS steps above); without it the button reports that the
  library is missing. A container or image built without the extra needs it added.
- Set `SEMOSS_COST_AWS_BEDROCK_LOG_GROUP` (and `_LOG_REGION` if it differs), and set
  `SEMOSS_COST_AWS_BEDROCK_CALLER` to the role SEMOSS runs as. Without the caller setting every
  caller in the account is counted, so another team's calls show as **Bedrock only**.
- Give the role `logs:StartQuery` and `logs:GetQueryResults` on that log group, and `logs:StopQuery`
  on `*` (AWS cannot limit it to a log group); the exact policy is under
  [Required permissions](#required-permissions). Each check runs one CloudWatch Logs Insights query
  per day, which CloudWatch bills by the data it scans.
- Sync SEMOSS model usage, then open **Integrations -> AWS usage estimates -> Call by call** and
  select **Match calls with the Bedrock log**. It does not need the AWS usage sync.
- The query selects only the time, request id, model, region, caller identity (shown as the role
  name, never the account id), input and output token counts, and any error code. Prompt and
  reply text is never requested, even though those records contain it.
- Models are matched by name first. If the SEMOSS engine's display name does not resemble the
  Bedrock model id, nothing pairs even though every token count agrees. When the add-on sees calls
  with the same tokens and time but different model names, a note under the results gives the exact
  `SEMOSS_COST_AWS_BEDROCK_ENGINES=engine-id=bedrock-model-id` setting to use (the same setting the
  Bedrock check uses; separate pairs with `;`). Set it once and the pairs match.
- SEMOSS does not store Bedrock's request id, so a pairing is a close match, not a join on the id:
  the same model, the same input and output tokens, and times within the chosen number of seconds
  (default 120, at most 300), nearest first. A pair with the same model and time but different
  tokens is shown as **Tokens differ**, never hidden.
- Results: **Matched**, **Tokens differ**, **SEMOSS tokens unknown**, **SEMOSS only** (no Bedrock
  record), **Bedrock only** (a record SEMOSS did not log; with the caller setting, calls that role
  made outside SEMOSS), and **Bedrock call failed** (a record with an error code). Failed calls
  appear here even though SEMOSS keeps no usage rows for them. Problems are listed first, up to
  200 rows.
- CloudWatch Logs Insights returns at most 10,000 records per query. If a day reaches that, the
  result says so, because calls after the cut are missing and would show as SEMOSS only.
- Field names follow the invocation-log JSON for streaming Converse calls
  (`input.inputTokenCount`, `output.outputTokenCount`, `input.cacheReadInputTokenCount`,
  `input.cacheWriteInputTokenCount`, `identity.arn`, `errorCode`). A plain Converse record has been
  checked against a real log; the InvokeModel shape has not.
- Bedrock's `inputTokenCount` leaves out tokens read from or written to the prompt cache, which have
  their own counts. A cached call is matched on input tokens alone, and if that does not agree, again
  with its cache tokens added, so it matches whichever way SEMOSS counts cached tokens. The row shows
  the cached tokens beside the input figure, and a note says which reading applied.

### Forecast from past usage

`POST /platform/forecast/series` (administrators; body `{"horizon_days": 1-90}`, default 30) and the
**Forecast from past usage** panel in Explorer forecast each cost series on its own: model calls and
database queries by basis (what SEMOSS recorded, or usage at your rates) and one series per AWS
service. There is no grand total, because those are different kinds of number.

* **History.** The last consecutive run of fully observed days, at most 120. Today is never used.
  A day counts only if a sync read it after it closed. On such a day a series with no events really
  was zero; a day that was never synced is a gap, and history before a gap is not used. A missing
  day is never filled with zero. Unpriced model calls are counted in a note and left out.
* **Cloud services with lines that have no price.** A service-day that has some priced lines and
  some without keeps the priced part, and the series is marked **(priced part only)**: its notes say
  how many of the lines in the history had no list price, and the figure is a floor on what the
  service will cost, never the whole of it (a line with no price is not counted as zero). Bedrock
  models with no price match are the usual case. A service with no priced line at all has no series
  and a note says so. If the share of unpriced lines changed during the history (prices were added
  and only part of it was read again), the notes say the series steps, and the cure is to sync the
  whole window again and forecast again.
  When some of those calls have a saved rate now (they were imported before it existed, and
  rates apply only at import), a second note counts them and points at **Price past usage again**,
  because until it runs the series built from your rates is short or missing. Calls whose
  resource has no rate at all are not counted there.
* **Method.** Four simple methods compete: the flat average of the last 7 or 14 days, the average
  for the same weekday over the last 4 weeks, and last week's average with the week-over-week change
  continued with damping. Each is tested by rolling origin: for every past day, forecast from the days
  before it and compare with what happened. The smallest error wins, so the method and the accuracy
  claim come from the same evidence. Ties go to the simpler method.
* **Range.** The 10th to 90th percentile of how far the chosen method's past totals were off,
  applied to the forecast total. It is what the tests saw, not a statistical guarantee, and a horizon
  longer than the test window is marked less certain.
* **Not enough history.** Under 14 consecutive days there is no forecast. From 14 to about 29 days
  there is a flat 14-day average with no range and no backtest, and the response says so.

### Azure usage estimates (no Cost Management or billing access)

Azure estimates sit beside AWS on the same Cloud usage estimates panel and the same
`/platform/cloud` routes (see [One page for every cloud](#one-page-for-every-cloud)). They are off
by default and are **a usage estimate at retail list price, never an invoice**: discounts,
reservations, savings plans, credits, taxes, support and software licences are excluded, and a
line with no price is unavailable, not zero.

**Not yet checked against a live Azure subscription.** The code was tested against real rows from
the public Retail Prices API and against stand-ins for Azure Resource Manager and Azure Monitor.
Treat the first run on a real subscription as a check, and compare the totals with Cost
Management before relying on them.

**What it reads.** Read-only calls to Azure Resource Manager and Azure Monitor with the process's
own Azure identity (a managed identity in Azure, a developer sign-in elsewhere). It never accepts
or stores keys and never reads an invoice. Give the identity **Reader** and **Monitoring Reader**
on each subscription.

| Service (as listed in the panel) | How it is counted |
| --- | --- |
| `vm`: virtual machines and Uniform scale sets (this includes AKS node pools) | Each hour with a CPU sample in Azure Monitor, at the size's hourly price for Linux or Windows, Spot or regular. Windows is priced as Linux when Azure Hybrid Benefit is set. Flexible scale sets are read as the machines they are. |
| `disk`: managed disks | The tier the provisioned size falls in (P10, E10, S10 and so on), attached or not, as a share of the month. |
| `blob`: blob storage | The daily average of the hourly `BlobCapacity` metric per access tier, priced per GB for the account's redundancy (tiered by size). |
| `postgresql`, `mysql`: flexible servers | vCore-hours (or server-hours for Burstable) with a CPU sample, plus provisioned storage. Zone-redundant high availability doubles both, because the standby is billed. |

**Not covered yet** (they are not in the totals, and the panel says so where it can tell):
Azure SQL Database and managed instances, Cosmos DB, App Service, Container Apps, Functions,
Kubernetes control plane add-ons, networking (public IPs, load balancers, NAT, gateways,
bandwidth), Premium SSD v2 and Ultra disks, premium and Data Lake Storage accounts, file shares,
backup storage, support, and the AI services (Azure OpenAI and AI Foundry). A VM that is stopped
but not deallocated is billed by Azure but emits no metrics, so it is not counted.

**Settings.**

| Variable | Meaning |
| --- | --- |
| `SEMOSS_COST_AZURE_ENABLED` | `true` to turn it on (default `false`). |
| `SEMOSS_COST_AZURE_SUBSCRIPTIONS` | Required. Comma-separated subscription ids. Ids are never shown on the page or returned by the API (a failure says "subscription ...1a2b"). |
| `SEMOSS_COST_AZURE_LOCATIONS` | Optional. Count only resources in these locations, for example `eastus,westeurope`. |
| `SEMOSS_COST_AZURE_TAG` | Optional `Key=Value`. Count only resources with that tag. |
| `SEMOSS_COST_AZURE_PRICE_FILE` | A saved catalog or a raw Retail Prices answer (`{"Items": [...]}`), read at start-up. |
| `SEMOSS_COST_AZURE_PRICE_API` | `true` to fetch prices from the public Retail Prices API as needed, one request per service and region, kept in the ledger. Only a service filter and a region are sent. |
| `SEMOSS_COST_AZURE_ARM_URL` | The Resource Manager address if it is not `https://management.azure.com` (a national cloud). Its public prices are not in the Retail Prices API, so use a price file. |
| `SEMOSS_COST_AZURE_SYNC_SECONDS` | How long a sync may run before it stops and says what it did not read (default 300). |

Install the sign-in library with `uv sync --extra azure`. Without it a sync is refused with that
instruction. To build a price file for chosen regions without any sign-in:
`python -m semoss_cost.azure_prices --region eastus --output azure-prices.json`.

### GCP usage estimates (no Cloud Billing export or billing access)

Google Cloud estimates sit beside AWS and Azure on the same Cloud usage estimates panel and the
same `/platform/cloud` routes (see [One page for every cloud](#one-page-for-every-cloud)). They are
off by default and are **a usage estimate at public list price, never an invoice**: sustained-use
and committed-use discounts, credits, taxes, support and operating-system licences are excluded,
and a line with no price is unavailable, not zero.

**Not yet checked against a live Google Cloud project, and its price matching is the least
verified part.** Google gives no way to read the Cloud Billing Catalog without signing in, so no
real SKU rows were available when this was written. The SKU matching rules follow Google's
documented shape and wording, and the tests use a hand-built sample, not a download. Google's real
wording may differ. For that reason the status panel shows how many prices were recognised per kind
(`vm_core`, `vm_ram`, `disk`, `storage`). If a count is 0 or far lower than expected, those lines
come out unavailable, never wrong, and the matching needs a fix. Run it once against a real project
and compare the totals with the Cloud Billing console before relying on them.

**What it reads.** Read-only calls to the Compute Engine, Cloud Storage and Cloud Monitoring APIs
(and the Cloud Billing Catalog for prices) with the process's own Google identity (Application
Default Credentials: a workload identity or attached service account on Google Cloud, a developer
sign-in elsewhere), asking for read-only scopes only. It never accepts or stores keys and never
reads an invoice or a billing export.

| Service (as listed in the panel) | How it is counted |
| --- | --- |
| `compute`: Compute Engine instances (this includes GKE nodes) | The hours Cloud Monitoring reports an instance as up (a stopped instance reports none), priced from the machine family's vCPU and memory rates, Spot or on-demand. Custom machine types are sized from their names. |
| `disk`: Persistent Disk | The provisioned size of `pd-standard`, `pd-balanced`, `pd-ssd` and their regional forms, attached or not, as a share of the month. |
| `storage`: Cloud Storage buckets | The daily average of Cloud Monitoring's stored bytes per bucket and storage class, priced for the bucket's location type (region, dual-region or multi-region), tiered by size. |

**Not covered yet** (they are not in the totals): Cloud SQL, GKE cluster management fees, GPUs, local
SSDs, shared-core machine types (`e2-micro`, `e2-small`, `e2-medium`, `f1-micro`, `g1-small`),
extended-memory custom machines, Hyperdisk and Extreme Persistent Disk, snapshots and images,
networking (load balancers, NAT, egress), Cloud Storage operations and retrieval fees, and the AI
services (Vertex AI).

**Settings.**

| Variable | Meaning |
| --- | --- |
| `SEMOSS_COST_GCP_ENABLED` | `true` to turn it on (default `false`). |
| `SEMOSS_COST_GCP_PROJECTS` | Required. Comma-separated project **ids** (not names or numbers). |
| `SEMOSS_COST_GCP_LOCATIONS` | Optional. Count only resources in these regions or bucket locations, for example `us-central1,eu`. |
| `SEMOSS_COST_GCP_LABEL` | Optional `key=value`. Count only resources with that label. |
| `SEMOSS_COST_GCP_PRICE_FILE` | A saved catalog or a raw `services.skus.list` answer (`{"skus": [...]}`), read at start-up. |
| `SEMOSS_COST_GCP_PRICE_API` | `true` to read the Cloud Billing Catalog with the process's own identity on every sync (Compute Engine and Cloud Storage), kept in the ledger. No project, bucket or resource name is sent. |
| `SEMOSS_COST_GCP_SYNC_SECONDS` | How long a sync may run before it stops and says what it did not read (default 300). |

Install the sign-in library with `uv sync --extra gcp`. Without it a sync is refused with that
instruction. To build a price file once and keep the catalog read out of every sync:
`python -m semoss_cost.gcp_prices --output gcp-prices.json` (this needs a Google sign-in too).

### Databricks usage estimates (DBUs)

Databricks bills compute in DBUs, at the account level. SEMOSS does not see them, so the add-on
reads them from Databricks. It is off by default.

**How.** One read-only query joins `system.billing.usage` to `system.billing.list_prices` and runs
through the SQL Statement Execution API on the SQL warehouse you name. The add-on sends the token only
as a bearer header to the configured host, never follows a redirect with it, and keeps it out of
every response, log line and error message. Create a dedicated service principal and give it only
`CAN USE` on that warehouse and `SELECT` on the `system.billing` schema (a metastore admin grants
the schema), plus `system.query.history` if you match queries (below). Billing tables cover the whole account, so use `SEMOSS_COST_DATABRICKS_WORKSPACE_IDS`
to narrow them. The warehouse runs the query, so it uses a little compute of its own.

**What you get.** Per day: workspace, product (SQL, JOBS, MODEL_SERVING and so on, from
`billing_origin_product`), SKU, SQL warehouse or serving endpoint, DBUs, and DBUs times the list price
in force when they were used. Admins sync a date range from **Integrations**, then see totals by
product and the lines. Each product also becomes its own series in **Forecast from past usage**.

**What it is not.** A usage estimate at list price, kept apart from the SEMOSS and AWS figures and
never added to them. Negotiated discounts, commitments, promotions and the cloud provider's own
charges for the machines and storage under classic compute are not in it. A usage line with no
matching list price, with more than one matching price, or priced in another currency is
unavailable, not zero, and is left out of totals. Databricks posts billing data hours late and may
correct it, so corrections are summed in and a recent day should be synced again to refresh it.
The query is limited to 20,000 result rows; a larger one is refused instead of kept partly.

**Not verified against a live workspace.** The query and its columns follow Databricks'
documented billing tables, and the add-on is tested against a stand-in for the API. Run one sync
for a day you can check in Databricks' own usage page before relying on it. Cost per user is not
available from billing tables: they identify the warehouse or endpoint, not the SEMOSS user.

#### Matching SEMOSS queries with Databricks statements

Billing cannot say which statement used which DBUs, and SEMOSS and Databricks each keep their own
log. To tie them together, SEMOSS can label each Databricks statement with the id of its own
query-tracking row (the query tag `semoss_query_id`). Databricks keeps the tag in
`system.query.history.query_tags`, and the add-on matches the two.

* **Turn tagging on in SEMOSS** (a separate SEMOSS change): set `DATABRICKS_QUERY_TAGS=true` in
  `RDF_Map.prop`. It applies only to Databricks engines and only on a pooled connection one thread
  owns. The tag is set with `SET QUERY_TAGS` just while the statement is submitted and removed with
  `UNSET` right after, so it costs two small extra statements per query and is off by default. It
  carries a random id only: no user, no query text.
* **Give the add-on read access** to `system.query.history` (Databricks grants it to account admins
  by default) and list the Databricks databases in `SEMOSS_COST_DATABRICKS_ENGINE_IDS`.
* **Match** from Integrations (`POST /platform/databricks/queries`). Each query is `matched`,
  `differs` (start more than the tolerance apart, or one side says it failed), `semoss_only` (no
  Databricks statement carries its id: tagging off, or Databricks' history lags by up to an hour),
  `databricks_only` (tagged, but SEMOSS has no such row, or the database is not listed), or
  `duplicate_tag` (several statements carry one id, so none is trusted).
* **Cost.** A matched query shows a share of its warehouse-day's estimated cost, by elapsed time.
  That is an allocation, not a bill: Databricks charges for the warehouse running, and overlapping
  statements make each share look larger. It is unavailable when no cost is synced for that
  warehouse and day, or when that day has an unpriced line.
* **Privacy.** The add-on never reads statement text or who ran a statement.
* **Not verified against a live workspace**: the tag syntax and the history columns follow
  Databricks' documentation, and that the JDBC driver reports a session tag in the history was not
  confirmed. Run one tagged query and check the row before relying on the match.

### Snowflake credit estimates

Snowflake meters compute in credits. SEMOSS does not see them, so the add-on reads them from the
account's own usage views through the SQL API. It is off by default.

**How.** Two read-only queries run on the warehouse you name, with a token you provide (sent only as
a bearer header to the configured host, never to a redirect, and kept out of every response, log
line and error). `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY` gives credits per warehouse per
hour, which become day lines. `QUERY_HISTORY` joined to `QUERY_ATTRIBUTION_HISTORY` gives, for each
statement SEMOSS tagged, the credits Snowflake attributes to that one query. Create a dedicated user
and role that can read those views and use the one warehouse, nothing else.

**What you get.** Per warehouse and day: compute credits, cloud services credits and hours metered.
Credits are Snowflake's own figures. Dollars are credits times `SEMOSS_COST_SNOWFLAKE_CREDIT_USD`,
because the price per credit depends on your edition, region and contract, and an ordinary account
cannot read it. With no price set the dollar figure is unavailable, never guessed or zero. Each
warehouse becomes its own series in **Forecast from past usage**, kept apart from the other bases.

**What it is not.** Not an invoice. Storage, data transfer, serverless features and contract
discounts are not in it. Snowflake posts usage hours late (cloud services credits up to six), so
sync a recent day again to refresh it. A result of more than 20,000 rows is refused, not kept partly.

**Matching SEMOSS queries.** Unlike Databricks, Snowflake attributes compute credits to individual
queries, so a matched query shows Snowflake's own figure rather than a share the add-on works out.
It leaves out warehouse idle time, cloud services and very short queries, and posts up to eight hours
late, so a query can show no credits yet (reported as "not posted yet", not zero). SEMOSS labels a
statement with the query tag `semoss:<query id>`; the add-on reads `QUERY_TAG`, status and timings,
never statement text or user names. Statuses are `matched`, `differs`, `semoss_only`,
`snowflake_only` and `duplicate_tag`, as for Databricks (`POST /platform/snowflake/queries`).

**Not verified against a live account.** The queries and columns follow Snowflake's documented
views and the add-on is tested against a stand-in for the SQL API. Run one sync for a day you can
check in Snowflake's own usage page before relying on it. The SEMOSS side that sets the query tag
for Snowflake is a separate SEMOSS change.

### Athena: exact cost per query

Athena is the one AWS service whose cost is knowable one query at a time: it keeps the bytes each
query scanned for 45 days and bills by them. The add-on reads that history for the day totals above
and, if you want a match to SEMOSS queries, for `POST /platform/aws/athena-queries`.

**How a SEMOSS query is matched.** Athena has no session tag and returns no label except the
statement itself, so SEMOSS (with `ATHENA_QUERY_TAGS=true` on the SEMOSS side) puts a leading
comment `/* semoss:<query id> */` in front of each `SELECT` or `WITH` it sends. Athena's history
returns the query text along with every other field. The add-on looks only at the first characters
for that comment, keeps the 36-character id, and drops the text on the spot: the text is never
stored, logged or returned. Statuses are `matched`, `differs`, `semoss_only`, `athena_only` and
`duplicate_tag`, as for Snowflake. Each matched row carries the dollars Athena bills for that one
query. A query on provisioned capacity shows no dollars (it is billed by the DPU-hour).

**Limits.** Athena returns its list roughly, not exactly, newest first, so the add-on reads a
workgroup until it has seen ten whole pages in a row that are older than the window. A workgroup
with more than 20,000 queries in its 45 days is reported as not estimated, never cut short. A sync
that runs out of time inside Athena keeps the previously stored Athena lines.

**Checked against a real account.** Thirty days of one workgroup (528 billed queries, 1.2 GB a day)
came to 0.8% above Cost Explorer's figure for the same days, every day present. The estimate
applies Athena's documented 10 MB minimum to every billed query, including those that scan nothing;
Cost Explorer's total suggests a few of those are billed less, so treat the estimate as a slight
overestimate on workloads with many tiny queries. The leading comment surviving in Athena's stored
text is confirmed for line comments in existing history; the SEMOSS side that adds the block
comment is a separate SEMOSS change and has not been run against a live Athena engine.

### BigQuery: billed bytes by day and by query

BigQuery bills an on-demand query for the bytes it processed, rounded up to a megabyte with a 10 MB
minimum per table. It writes that figure on every job as `total_bytes_billed`, so the add-on does not
work the bytes out: it reads Google's own number from `INFORMATION_SCHEMA.JOBS_BY_PROJECT` (180 days
of history) and prices it. It is off by default.

**How.** Read-only queries run through the BigQuery REST API in each configured project and
location, with a token you provide (sent only as a bearer header to `bigquery.googleapis.com`, never
to a redirect, and kept out of every response, log line and error). User names and statement text are
never selected. These reads are themselves billed queries, so each one is capped at 1 GiB billed
(they read job metadata, a few megabytes at most) and carries the job label
`semoss_cost=usage_read`, which tells them apart in the history.

**What you get.** Per project, location and day: queries and bytes billed. Dollars are bytes in TiB
times `SEMOSS_COST_BIGQUERY_TIB_USD`, because the price depends on location, edition and contract and
is not available to an ordinary account. With no price set the dollar figure is unavailable, never
guessed or zero. Each project becomes its own series in **Forecast from past usage**, kept apart from
the other bases.

**What it is not.** Not an invoice. The first TiB each month per billing account is free and
discounts and commitments exist, so dollars are the list price before them. Queries that ran in a
reservation are billed by the slots provisioned, not per query, so they are counted and left out of
the dollars (the sync note gives their slot-hours). Script parents are skipped so their child queries
are not counted twice. Storage, streaming inserts and other services are not included. One price is
applied to every configured location, so read each location separately if their prices differ.

**Matching SEMOSS queries.** BigQuery's JDBC `Labels` property is fixed for a whole connection, so it
cannot carry a different id for each query. SEMOSS instead puts `/* semoss:<query id> */` in front of
each `SELECT` or `WITH` statement (`BIGQUERY_QUERY_TAGS=true`, off by default, a separate SEMOSS
change). The id is cut out of the stored statement inside BigQuery, so statement text never reaches
the add-on. A matched query shows the bytes BigQuery billed for that one job and the dollars at your
price; a cache hit is free, a reservation query shows no dollars, a job still running shows none yet.
Statuses are `matched`, `differs`, `semoss_only`, `bigquery_only` and `duplicate_tag`, as for
Snowflake (`POST /platform/bigquery/queries`).

**Not verified against a live project.** The queries and columns follow Google's documented
`INFORMATION_SCHEMA.JOBS` view and the add-on is tested against a stand-in for the REST API; it has
not been run against a real project. Google's pages do not say that a leading comment is kept in the
stored statement text, so check one labelled query in the job history, and one sync against a day in
the Google Cloud billing report, before relying on it.

### OpenAI and Anthropic: the provider's own usage report

SEMOSS records the tokens and cost of each model call it makes. OpenAI and Anthropic also keep
organization-level reports of what they served, so the two can be lined up. Each provider is off by
default and is enabled separately.

**How.** Four read-only calls per sync, with an organization admin key (sent only as a header to the
provider's own host, never to a redirect, and kept out of every response, log line and error). OpenAI:
`/v1/organization/usage/completions` (tokens and requests per model and project) and
`/v1/organization/costs` (dollars per line item and project). Anthropic:
`/v1/organizations/usage_report/messages` (tokens per model and workspace) and
`/v1/organizations/cost_report` grouped by description (dollars per model and token type; the report's
amounts are cents and are converted to dollars). Prompts and user names are never requested. An
admin key can do far more than read usage, so keep it in a secret store, prefer the file form, and use
a key created only for this.

**What you get.** Per day: tokens (and OpenAI requests) per model, and the provider's reported dollars.
**OpenAI's cost report names no model**, so its dollars are shown per line item and in total, never split
by model; only its tokens are compared per model. Anthropic's cost report does name the model, so its
dollars are compared per model too. Costs the report does not tie to a model (for example web search)
are totalled and shown as "not tied to a model", never added to a model. Each provider with reported
dollars becomes its own series in **Forecast from past usage**, kept apart from the other bases.

**Comparing with SEMOSS** (`POST /platform/providers/reconciliation`). One provider at a time, per model and
per day, with a tolerance: SEMOSS's input and output tokens and recorded dollars against the provider's.
Models are matched by name (dates and "latest" are ignored); where names differ, map the SEMOSS engine
with `..._MODELS`. A gap is a prompt to look, never proof of an error: the provider's report counts every
caller of the organization's keys, so a model also used outside SEMOSS shows more there, and a SEMOSS model
on another provider shows none. A value the provider did not report is unknown, not zero. Input tokens
differ in meaning: OpenAI's include cached tokens, Anthropic's here are the uncached ones with cache
reads and writes reported apart.

**What it is not.** Not the invoice: Anthropic's cost report leaves out Priority Tier, and the most recent
day can be incomplete (Anthropic posts cost daily, usage about half an hour after a call). Google's Gemini
is not covered by this adapter.

**Not verified against a live organization.** The paths, parameters and fields follow each provider's
published reference and the add-on is tested against stand-ins only. Parts of the references conflict or
were not readable (whether OpenAI's cost amount is dollars, which Anthropic API version header to send,
and Anthropic marks these two endpoints legacy), so check one synced day against the provider's own usage
page before relying on it.

### Zilliz Cloud: a managed vector database's own usage report

A SEMOSS Milvus engine is often a Zilliz Cloud cluster. Zilliz Cloud reports its charges per day, which
this adapter reads with the same provider settings and panel as OpenAI and Anthropic (off by default).

**How.** One read-only call per sync: `POST https://api.cloud.zilliz.com/v2/usage/query` with a start and
an inclusive end at midnight UTC, sent with a Zilliz Cloud API key of an organization owner or billing admin
(a header only to that host, never to a redirect, never in a response, log line or error).

**What you get.** Reported dollars per day, cost type (for example `compute`, `storage`, `read_vcu`) and
cluster id, shown by cost type and in total, and as its own series in **Forecast from past usage**. Zilliz
Cloud reports no model, collection or caller, so nothing is split by SEMOSS engine and there is no comparison
with SEMOSS's record; to tie a cluster to an engine, use `..._CLUSTER_IDS` to limit the report to the cluster
that engine uses. A charge with no cluster id (for example a data transfer) has none shown, and is left out
when cluster ids are set. A report in another currency than USD is not read.

**Not verified against a live organization.** Built from Zilliz Cloud's published reference only. The
reference does not say whether `amount` is in dollars (assumed here), how long a range may be (a sync is at most 31 days
here), or which key scopes can read usage, so check one synced day against Zilliz's own usage page
before relying on it.

### AWS Textract and Transcribe: priced from what SEMOSS recorded

AWS bills Textract by page and Transcribe by second of audio. Neither CloudWatch (request counts only)
nor Transcribe's job record reports those quantities, so SEMOSS records them itself: its four AWS function
engines (Textract, Transcribe, and their custom-embeddings variants) write one row per call to the
`FUNCTION_TRACKING` table of the user tracking database. A row holds the engine, the operation, the AWS
region, when it ran, whether it failed and the pages (Textract, from the response's document metadata) or
audio milliseconds (Transcribe). It never holds a file name, the text or, for this add-on, a user: the add-on
does not read the user columns. This needs **user tracking turned on** and a SEMOSS build that has the table;
the add-on reports a clear error when it is missing.

**How.** It is part of the AWS estimates (on with `SEMOSS_COST_AWS_ENABLED`) and needs no AWS permission,
because it reads SEMOSS, not AWS. `POST /platform/functions/sync` reads the rows for the dates with the
administrator's own SEMOSS session (by UTC day, like the other engine adapters) and prices them with the
Price List; `status` and `estimates` report them.

**What it charges.** Textract asked for tables and forms is billed as both features (pages x the tables page
price plus the forms page price); asynchronous text detection is billed at the text price. Transcribe is
seconds of audio x the standard per-second price, rounded up per call. A failed call is not billed. Prices
are the lowest-volume rate (Textract's first million pages a month); a month beyond that is cheaper per page,
so the dollars can be slightly high for a very large user.

**What it is not.** Not the invoice, and not every call: only calls SEMOSS's own engines make are recorded.
A call with no recorded quantity (for example a transcript with no spoken word) is counted and left out of the
dollars, which then understate the total. Transcribe's length is the end of the last spoken word, so trailing
silence is not counted. Each of the two services is its own series in **Forecast from past usage**.

**Not verified against a live AWS account.** The prices were read from the real Price List (and checked against
AWS's pricing page), but no Textract or Transcribe call was run, so the rows SEMOSS writes and the page counts
AWS reports have been tested with stand-ins only. Compare one synced day with Cost Explorer before relying on it.

### Other vector databases: what the add-on does not read

SEMOSS's other vector engines are covered, or cannot be, for these reasons:

* OpenSearch managed domains, PGVector on RDS or Aurora, and FAISS or Chroma on a host the add-on already
  prices: costed as the AWS resource they run on.
* **Amazon S3 Vectors:** the price list has its rates (under Amazon S3, `Vectors-*` usage types), but the
  service reports no stored size, vector count or request count through its API, so SEMOSS cannot be priced
  from AWS's side. Its charges appear only in the AWS bill.
* **Pinecone:** usage dollars come only from an asynchronous cost export on the Enterprise plan. Not read.
* **Weaviate Cloud and Azure AI Search:** no usage or billing API was found (Azure AI Search reports only
  point-in-time size counters). Not read.
* **Elastic Cloud:** its billing API reports ECU units, not dollars. Not read.

### Budget alerts, run-out dates and top drivers

Each budget card shows where it is heading and what is driving it:

- **Run-out date.** From the spend so far, the card says, for example, "At this pace the budget
  runs out on 2026-12-26 (UTC), 5 days before the window ends." The pace is the average since the
  budget window began, needs at least one full day of data, and is not shown while any in-scope
  operation is unpriced (a missing price is never counted as zero). Infrastructure-pool budgets
  have no pace.
- **Biggest drivers.** The three largest known contributors by resource, application and user,
  with their share of the known spend. The dimension a budget already fixes is not repeated (a
  personal budget lists no users). Unpriced operations are left out, not treated as free. A user
  only sees application names they can open.
- **Alerts** now include the over-budget case: a threshold alert fires at the budget's warning
  percentage and a separate **over budget** alert fires when known spend reaches the limit.
  Alerts show the same drivers, and a projected-overrun alert carries the run-out date.

**Sending alerts out.** An alert that only appears on a page is easy to miss, so the add-on can
also send them to a webhook, by email, or both. The destination is set by whoever deploys the
add-on in the `SEMOSS_COST_ALERT_*` variables above, never in the web UI, so no signed-in user can
point the server at an address. It is off until you set one.

- Threshold, over-budget and projected-overrun alerts are sent. Missing-price and no-data alerts
  stay in the app.
- Each condition is announced **once per channel** (per budget, window and kind), in one message
  that groups everything new by budget. A failed send is recorded and tried again at the next
  check; editing an unrelated control does not re-announce.
- A check runs after every successful sync (including the administrator catch-up) and whenever an
  administrator selects **Evaluate budgets**. The add-on holds no SEMOSS credential of its own,
  so it cannot sync by itself: **if nobody signs in and syncs, no new alert is sent.** Pair it with
  `SEMOSS_COST_AUTOSYNC_DAYS`, which refreshes data when an administrator signs in.
- A message holds the budget name, known spend against the limit, the run-out date, and the largest
  resources and applications (users only with `SEMOSS_COST_ALERT_INCLUDE_USERS=true`). It never
  holds prompts, replies or credentials. Anything that is not a plain number or a name is stripped
  of control characters. In the message text, `@` is followed by an invisible character (so a name
  cannot ping a channel), square brackets become parentheses (so it cannot hide a link behind a
  label), asterisks, backticks and tildes are dropped, and webhook text escapes `& < >`. Names are chosen by whoever creates
  an application, so they are treated as untrusted. The same facts arrive unchanged (control
  characters aside) in an `alerts` array for automations.
- Evaluating budgets answers at once and sends the alerts in the background, so a receiver that is
  down or slow never holds up the page. Each channel's whole attempt (connecting, greeting, STARTTLS,
  login and sending together) is given up on after 10 seconds and shown as failed. The **Alert
  delivery** panel shows the outcome. **Send a test message** waits for the result, trying every
  channel at the same time, so it takes at most about 10 seconds.
- The webhook URL and the SMTP password are secrets. They are not logged, not returned by any API
  and not put in an error message; the **Alert delivery** panel under **Budgets** shows only the
  host name and the result of the last attempt. Redirects from a webhook are not followed.
- Select **Send a test message** to check a destination. It carries no budget data.
- Alerts are notifications only. They do not stop spending, and a budget is only as complete as its
  priced usage.

### What your SEMOSS instance must provide

Every call the add-on makes to SEMOSS uses the user's own SEMOSS session and CSRF token, so
two things must be true before the plugin can connect:

1. **SEMOSS must have its CSRF filter enabled.** The plugin asks
   `/api/config/fetchCsrf` for an `X-CSRF-Token` before it uses a user's session. An
   instance without the filter does not return one, and the user is refused with "SEMOSS did
   not provide a CSRF token." In the SEMOSS container image the filter is off unless
   you set `ENABLE_CSRF=true` in the container environment (the image's
   `setCSRF.sh` then turns it on in `web.xml` at start-up). Restart the SEMOSS
   container after changing it. Other deployments need the equivalent CSRF filter
   active in the Monolith `web.xml`.
2. **`SEMOSS_COST_PLATFORM_URL` must be HTTPS, or HTTP to a literal `127.0.0.1` or
   `::1`.** The same rule applies to `SEMOSS_COST_PUBLIC_URL`. The name
   `localhost` is not a literal loopback address, so
   `http://localhost:9090/Monolith` is rejected at start-up with "Use HTTPS URLs,
   or literal loopback HTTP, without credentials." For a SEMOSS on your own
   machine, either use `http://127.0.0.1:<port>/Monolith`, or put a TLS proxy in
   front of it and point `SEMOSS_COST_PLATFORM_CA` at the certificate you trust.
   Do not turn certificate verification off.

3. **SEMOSS must be a build that records model usage with its engine.** A sync reads
   `AdminGetEnterpriseUsage` model logs. Each row needs `TIME`, `MESSAGE_ID` and
   `MESSAGE_TYPE`; tokens, latency, model, application, room, login type, recorded
   cost and the billed-to columns are optional. A row with no `MODEL_ID` is kept
   under the model `unknown-model`, which has no rate, so only a cost SEMOSS
   recorded counts for it. Recorded cost, login type, cache and thinking tokens and
   the billed-to columns come from SEMOSS builds that include the usage-cost change
   (SEMOSS PR #3164, merged 2026-10-16). On an older build the add-on still syncs,
   but those figures stay empty and costs are estimated from token rates.

Native sessions last 15 minutes. After that the administrator or user signs in
again.

Settings are read at startup. Update the process manager's environment and
restart the cost process to apply changes.

## First run on a new SEMOSS

A SEMOSS that has just been started has recorded nothing, so every page starts empty. Do these in
order. The add-on's own **Setup and access** panel (Integrations, administrators only) then tells
you, value by value, what works and what is still missing.

1. **Turn on what SEMOSS records.** Set these in SEMOSS's `RDF_Map.prop` or, in the container
   image, as environment variables, and restart SEMOSS. SEMOSS records only what happens after
   they are on, so make some use of it afterwards.

   | Setting | Without it |
   | --- | --- |
   | `MODEL_INFERENCE_LOGS_ENABLED=true` (already `true` in the shipped `RDF_Map.prop`) | No model calls, tokens or recorded cost. |
   | `USER_TRACKING_ENABLED=true` (`false` as shipped) | No database queries, and no Textract or Transcribe usage. A query sync is rejected by SEMOSS. |
   | `ENABLE_CSRF=true` (container image) | Every read is refused with "SEMOSS did not provide a CSRF token". |

   Check the CSRF filter took effect: `curl -s -D - -o /dev/null -H 'X-CSRF-Token: Fetch'
   <SEMOSS>/api/config/fetchCsrf` must show an `X-CSRF-Token` header. `<SEMOSS>` is the same
   address as `SEMOSS_COST_PLATFORM_URL`, including its `/Monolith` path (without the path SEMOSS
   answers 404). If it does not, the filter is
   still commented out in the Monolith `web.xml` (the lines between `CSRF_FILTER_FLAG_START` and
   `CSRF_FILTER_FLAG_END`); enable it there and restart SEMOSS.

2. **Start the add-on** (see [Start the service](#start-the-service)) with `SEMOSS_COST_ENABLED=true`
   and `SEMOSS_COST_PLATFORM_URL`. Serve it where the SEMOSS cookie reaches it (see
   [Using the SEMOSS login](#using-the-semoss-login)). Run `python -m semoss_cost check --online` to
   catch setting mistakes before starting; it reports every one at once.
3. **Sign in to SEMOSS as an administrator** and open the add-on. There is no second login.
4. **Open Integrations and read Setup and access.** Work down the rows marked *Needs action*; each
   names the setting, permission or rate that is missing.
5. **Sync usage.** Choose a range of days that has ended, and sync. Usage for today is not complete
   until the day ends, and a sync of days with no activity correctly reads nothing. The same is
   true of the owner's Cost tab in app settings: it reads "No usage" until the day it covers has
   closed, so for a demonstration use calls made on an earlier day.
6. **Enter rates** for the models that SEMOSS did not record a cost for. Until then their dollar
   value reads *Unavailable*, never zero.
7. **Turn on one cloud at a time** (AWS, Azure, GCP). Grant it the read-only access listed in
   [Required permissions](#required-permissions) and sync. A service the identity cannot read is
   named in the panel with the exact permission, and the other services still work.

### Reading Setup and access

Each row is one value the add-on shows. It is built from what the syncs already did, so opening it
makes no call to SEMOSS and reads nothing from a cloud. The one exception is AWS: until the
credentials have been confirmed once, it asks AWS's identity service (STS) which partition they
belong to, which is what lets it say "these credentials are in the other partition".

| State | Meaning |
| --- | --- |
| Working | The value is being read and shown. |
| Needs action | Something an administrator must change. *What to do* says what. |
| Waiting | Turned on, but nothing has been read yet. Sync. |
| Not turned on | An optional value. *What to do* says which setting turns it on. |

*Needs* lists the access a value uses even when it works, so it can be granted before the first
sync. A cloud service reads **Working** only if every region, subscription or project that was
tried was read; one that was refused or denied anywhere is *Needs action* and names where. A
service that was read but found nothing says so ("It found nothing to count"): the account has none
of that kind, or none had usage in the days read, and that is not an error. The *Dollar value* row
counts the lines that are stored, so a later sync that read nothing does not change it.

What the panel can and cannot tell you:

- A failed sync stays on the panel until a later sync succeeds.
- A read that succeeds but returns nothing is shown as *Needs action* with the SEMOSS setting to
  check, because the add-on cannot tell "nothing ran" from "SEMOSS is not recording it". If nothing
  did run in those days, make a call and sync again.
- Databricks, Snowflake, BigQuery and the provider reports show only whether they are on and
  whether they have read yet. A failed sync of those appears as the error on the page, not on the
  panel. Textract and Transcribe are the exception: a failed read stays on the panel, with the
  setting or SEMOSS build it needs, until a later sync succeeds.
- Bedrock call-by-call matching shows whether it is on; confirm its access with the check in the
  AWS panel.

## Required permissions

This is the complete list of what the add-on needs. Anything not listed here is **not** used:
it never needs a SEMOSS service account, AWS billing or Cost Explorer access, any AWS write
permission, `sts`, `iam`, `bedrock:*` (it never calls Bedrock), or access to S3 objects.

### 1. SEMOSS: no service account, only the signed-in person's own rights

The add-on holds **no standing SEMOSS credential**. Everyone signs in with their own SEMOSS native
account, and every call to SEMOSS runs as that person for the 15 minutes their session lasts. SEMOSS
decides what each call may do. There is nothing to provision for the add-on itself.

| Who | What they can do | SEMOSS right it relies on |
| --- | --- | --- |
| Any SEMOSS user (any login type) | See their own usage and cost, personal budgets and alerts, and only for applications they can currently open | A valid SEMOSS login. The add-on reads who they are (`GetUserInfo`) and the applications they can open (`/api/auth/project/getProjects`). It never reads another user's data for them. |
| SEMOSS **administrator** | Everything else: sync usage, shared and all-user reports, rates, pools, budgets, evaluate and alert delivery tests, allocations, forecasts, the AWS panels, application access (Secure) | SEMOSS admin status (`/api/auth/admin/user/isAdminUser` returns true). Admin calls used: `AdminGetEnterpriseUsage` (model usage logs), `AdminSqlQuery` on `UserTrackingDatabase` (query metadata), `AdminGetEnterpriseUsageFilterOptions` (ID-to-name catalog), `/api/auth/admin/project/getProjects`, `/api/auth/admin/user/getAllUsers` and `/api/auth/admin/project/getProjectUsers`. |

- Admin-only functions return 403 for everyone else, enforced by the add-on **and** by SEMOSS itself.
- **Secure is the one place the add-on writes to SEMOSS.** An administrator can add, change or
  remove a user's permission on an application (`addProjectUserPermission`,
  `editProjectUserPermission`, `removeProjectUserPermission`, levels such as `READ_ONLY`, `EDIT`
  and `OWNER`). These change real SEMOSS permissions, are done as that administrator, and need an
  explicit confirmation. Nothing else writes to SEMOSS.
- The administrator's session must outlive a sync. The optional catch-up
  (`SEMOSS_COST_AUTOSYNC_DAYS`) stops when that session ends, so it cannot collect unattended.
- What SEMOSS must expose: the CSRF filter on, and a build that records model usage (see
  [What your SEMOSS instance must provide](#what-your-semoss-instance-must-provide)). Query
  metadata needs SEMOSS's query-tracking database (`UserTrackingDatabase`).

### 2. The host that runs the add-on

| Need | Detail |
| --- | --- |
| Outbound HTTPS to SEMOSS | To `SEMOSS_COST_PLATFORM_URL`, with a trusted certificate (`SEMOSS_COST_PLATFORM_CA` if private). Plain HTTP only to a literal `127.0.0.1` or `::1`. |
| Inbound from browsers | At the origin in `SEMOSS_COST_PUBLIC_URL` (HTTPS outside loopback). |
| Write access to the ledger | Read and write on the SQLite file in `SEMOSS_COST_DB` **and its directory** (SQLite creates journal files beside it). This is the only place the add-on writes. Back it up like any database; it holds usage metadata, budgets, rates and alert history, never passwords. |
| Read access to optional files | `SEMOSS_COST_PLATFORM_CA` and `SEMOSS_COST_AWS_PRICE_FILE`, when set. |
| An unprivileged account | It needs no root and no extra capabilities. Run it as an unprivileged user; the only application data it writes is the ledger. |
| Outbound to an alert destination | Only if configured: the webhook host over HTTPS, and the SMTP host and port. The SMTP account must be allowed to send as `SEMOSS_COST_ALERT_MAIL_FROM`. No SEMOSS or AWS permission is involved. |

### 3. AWS: read-only IAM, only if AWS mode or call-by-call matching is on

The add-on uses the process's own identity from the default AWS credential chain (normally the
instance or task role). It never takes access keys. All actions below are read-only. If you use none
of the AWS features, grant nothing.

**A. AWS usage estimates** (`SEMOSS_COST_AWS_ENABLED=true`), in every region listed in
`SEMOSS_COST_AWS_REGIONS`:

| Action | Used for | Needed when |
| --- | --- | --- |
| `ec2:DescribeInstances`, `ec2:DescribeVolumes` | EC2 instances and EBS volumes | Always |
| `ec2:DescribeNatGateways` | NAT gateways | Always |
| `elasticloadbalancing:DescribeLoadBalancers` | Application and Network Load Balancers | Always |
| `elasticloadbalancing:DescribeTags` | The load balancer tag limit | Only with `SEMOSS_COST_AWS_TAG` |
| `elasticfilesystem:DescribeFileSystems` | EFS file systems and their size by storage class | Always |
| `secretsmanager:ListSecrets` | The count and age of secrets (never `GetSecretValue`) | Always |
| `kms:ListKeys`, `kms:DescribeKey` | Customer-managed KMS keys | Always |
| `kms:ListResourceTags` | The KMS tag limit | Only with `SEMOSS_COST_AWS_TAG` |
| `logs:DescribeLogGroups` | CloudWatch log groups and their stored size | Always |
| `logs:ListTagsLogGroup` | The log group tag limit | Only with `SEMOSS_COST_AWS_TAG` |
| `es:ListDomainNames`, `es:DescribeDomains` | OpenSearch domains, node counts and volumes | Always |
| `es:ListTags` | The OpenSearch tag limit | Only with `SEMOSS_COST_AWS_TAG` |
| `elasticache:DescribeCacheClusters`, `elasticache:DescribeServerlessCaches` | ElastiCache clusters and serverless caches | Always |
| `elasticache:ListTagsForResource` | The ElastiCache tag limit | Only with `SEMOSS_COST_AWS_TAG` |
| `redshift:DescribeClusters` | Redshift clusters (their tags come with the list) | Always |
| `athena:ListWorkGroups`, `athena:ListQueryExecutions`, `athena:BatchGetQueryExecution` | Athena workgroups and each query's bytes scanned (the response also carries the query text, which is read only for the tag and never kept) | Always |
| `athena:ListTagsForResource`, `sts:GetCallerIdentity` | The Athena tag limit (the workgroup's ARN is built from the caller's account) | Only with `SEMOSS_COST_AWS_TAG` |
| `rds:DescribeDBInstances` | RDS and Aurora instances and storage | Always |
| `rds:DescribeDBClusters` | Aurora cluster storage type and tags | Always |
| `rds:ListTagsForResource` | The RDS tag limit | Only with `SEMOSS_COST_AWS_TAG` |
| `ecs:ListClusters`, `ecs:ListServices`, `ecs:DescribeServices`, `ecs:DescribeTaskDefinition` | Fargate services and their CPU and memory | Always |
| `s3:ListAllMyBuckets`, `s3:GetBucketLocation` | Which Standard-class buckets live in the region | Always |
| `s3:GetBucketTagging` | The S3 tag limit | Only with `SEMOSS_COST_AWS_TAG` |
| `cloudwatch:GetMetricStatistics` | Running hours (EC2, RDS), bucket size (S3), Bedrock token counts | Always |
| `cloudwatch:ListMetrics` | Finding Bedrock models that have usage | Always (also used by the Bedrock check) |
| `sts:GetCallerIdentity` | Confirming the partition (no IAM permission is needed; only the partition is kept) | Always |
| `pricing:GetProducts` | Refreshing list prices from the AWS Price List API, called in `us-east-1` | Only with `SEMOSS_COST_AWS_PRICE_API=true` |

If a tag limit hides Fargate services that do carry the tag, also allow `ecs:ListTagsForResource`
(read-only). AWS's documentation does not say whether `DescribeServices` returns tags without it,
and the add-on does not request it by default.

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Sid": "SemossCostAwsEstimatesReadOnly",
    "Effect": "Allow",
    "Action": [
      "ec2:DescribeInstances", "ec2:DescribeVolumes", "ec2:DescribeNatGateways",
      "elasticloadbalancing:DescribeLoadBalancers", "elasticloadbalancing:DescribeTags",
      "elasticfilesystem:DescribeFileSystems",
      "secretsmanager:ListSecrets", "kms:ListKeys", "kms:DescribeKey",
      "logs:DescribeLogGroups",
      "es:ListDomainNames", "es:DescribeDomains", "es:ListTags",
      "elasticache:DescribeCacheClusters", "elasticache:DescribeServerlessCaches",
      "elasticache:ListTagsForResource", "redshift:DescribeClusters",
      "athena:ListWorkGroups", "athena:ListQueryExecutions", "athena:BatchGetQueryExecution",
      "athena:ListTagsForResource", "sts:GetCallerIdentity",
      "rds:DescribeDBInstances", "rds:DescribeDBClusters", "rds:ListTagsForResource",
      "ecs:ListClusters", "ecs:ListServices", "ecs:DescribeServices", "ecs:DescribeTaskDefinition",
      "s3:ListAllMyBuckets", "s3:GetBucketLocation", "s3:GetBucketTagging",
      "cloudwatch:GetMetricStatistics", "cloudwatch:ListMetrics"
    ],
    "Resource": "*"
  }]
}
```

These reads are granted on `*` because the add-on has to see every resource to find the ones
that count. `SEMOSS_COST_AWS_TAG` limits what is **counted**, not what the role can list. Leave out
the `rds:ListTagsForResource`, `s3:GetBucketTagging`, `es:ListTags` and `elasticache:ListTagsForResource` lines if you do not set a tag, and add
`"pricing:GetProducts"` only for `SEMOSS_COST_AWS_PRICE_API=true`. A service the role cannot read is
skipped and named in the sync notes, never silently counted as zero, and never stops the others.

**B. Call-by-call matching** (`SEMOSS_COST_AWS_BEDROCK_LOG_GROUP` set). This needs three CloudWatch
Logs actions, on the region of that log group (`SEMOSS_COST_AWS_BEDROCK_LOG_REGION`):

| Action | Resource it can be limited to |
| --- | --- |
| `logs:StartQuery` | The log group |
| `logs:GetQueryResults` | The log group |
| `logs:StopQuery` | **Cannot be limited**: AWS defines no resource type for it, so it needs `"*"` |

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "SemossCostInvocationLogQuery",
      "Effect": "Allow",
      "Action": ["logs:StartQuery", "logs:GetQueryResults"],
      "Resource": [
        "arn:aws:logs:REGION:ACCOUNT_ID:log-group:LOG_GROUP_NAME",
        "arn:aws:logs:REGION:ACCOUNT_ID:log-group:LOG_GROUP_NAME:*"
      ]
    },
    {
      "Sid": "SemossCostStopInvocationLogQuery",
      "Effect": "Allow",
      "Action": "logs:StopQuery",
      "Resource": "*"
    }
  ]
}
```

Replace `aws` with `aws-us-gov` (or your partition), and fill in the region, account and log group
name. `logs:StopQuery` on `*` can only stop a query by its ID, and the add-on uses it only to cancel
a query it started itself after a timeout.

What this grants in practice: the role can run Logs Insights queries against that log group, so it
can **read every record in it, including prompts and replies of every caller in the account**,
even though the add-on only ever selects time, request ID, model, region, caller, token counts and
error code. The add-on does not read prompt text, but the role could. Limit the audience of that
role, and use `SEMOSS_COST_AWS_BEDROCK_CALLER` so other callers' records are left out of the
results. Logs Insights bills by the data scanned.

**C. Turning invocation logging on** is outside the add-on. Someone with the rights to configure
Bedrock model-invocation logging must send it to CloudWatch Logs; the add-on cannot do this and
needs no Bedrock permission to read the result.

**Not needed:** `logs:DescribeLogGroups`, `ce:*`, `aws-portal:*`, `bedrock:*`, any `Put`, `Create`,
`Update`, `Delete` or `Tag` action, `sts:*`, and any permission on S3 objects.

### 4. Databricks: a dedicated service principal, only if Databricks usage is on

Unlike AWS, Databricks has no ambient credential, so the add-on needs a token. Use a service
principal that exists only for this: `CAN USE` on the one SQL warehouse, and `USE CATALOG` on
`system`, `USE SCHEMA` on `system.billing` and `SELECT` on `system.billing.usage` and
`system.billing.list_prices`, and `SELECT` on `system.query.history` to match queries. It never needs write
access to anything.

### 5. Snowflake: a dedicated user and role, only if Snowflake usage is on

The add-on needs a token for a user that exists only for this. Give its role `USAGE` on the one
warehouse and read access to the `SNOWFLAKE.ACCOUNT_USAGE` views it uses (`WAREHOUSE_METERING_HISTORY`,
`QUERY_HISTORY`, `QUERY_ATTRIBUTION_HISTORY`), for example through the `SNOWFLAKE` database roles
Snowflake provides for usage and governance views (confirm which roles cover these three views in
Snowflake's documentation for your account). It never needs write access to anything.

### 6. BigQuery: a dedicated service account, only if BigQuery usage is on

Use a service account that exists only for this, in each project listed in
`SEMOSS_COST_BIGQUERY_PROJECTS`: `roles/bigquery.jobUser` (to run the usage query) and
`roles/bigquery.resourceViewer` (`bigquery.jobs.listAll`, to read the project's job history). With
`SEMOSS_COST_BIGQUERY_ADC=true` it is the account the add-on runs as (for example a workload identity
on GKE or the service account of a Cloud Run service). It never needs access to any dataset or table,
and never write access to anything.

### 7a. Google Cloud: read-only roles, only if GCP usage is on

Give the identity the add-on runs as, in each project listed in `SEMOSS_COST_GCP_PROJECTS`:
`roles/compute.viewer` (instance and disk inventory), `roles/monitoring.viewer` (instance uptime and
bucket size) and a role that includes `storage.buckets.list` (the bucket list, for example a custom
role). To read prices with `SEMOSS_COST_GCP_PRICE_API=true` the identity needs no IAM role, only a
token with the Cloud Billing read-only scope, which the add-on requests. It asks for read-only
scopes only and never needs write access to anything, nor access to any object in a bucket.

### 7. OpenAI, Anthropic and Zilliz Cloud: an organization-level key, only if a provider report is on

The OpenAI and Anthropic usage and cost reports need an organization **admin** key, and Zilliz Cloud's
usage report needs an API key of an organization owner or billing admin; an ordinary project or
workspace API key is refused. Admin keys are powerful (they can manage keys and members), so create
one only for this add-on, store it where only the service can read it (`..._ADMIN_KEY_FILE`), rotate it
on a schedule, and revoke it if the add-on is retired. The add-on only ever sends it to
`api.openai.com`, `api.anthropic.com` or `api.cloud.zilliz.com` and only for read requests.

## Add the native SEMOSS menu

### One-time frontend installation

Use the **modified sibling `semoss-ui` checkout provided with this work**, based
on SEMOSS UI `v5.4.0`. A fresh, unmodified upstream checkout does not contain this
cost-menu integration. Other SEMOSS UI releases need compatibility validation.

From `semoss-cost`, build that frontend once:

```bash
cd ../semoss-ui
npm exec --yes --package=node@24 -- pnpm install --frozen-lockfile --ignore-scripts --filter @semoss/client...
npm exec --yes --package=node@24 -- pnpm exec turbo run build --filter=@semoss/client...
cd ../semoss-cost
```

Node 24 and pnpm 10.13.x are the frontend's supported toolchain. The built client
includes a disabled `cost-plugin.json` by default. Do not edit compiled
JavaScript bundles to inject navigation.

### Configure the menu

In a shell with the same `SEMOSS_COST_ENABLED` and `SEMOSS_COST_PUBLIC_URL` values
as the cost service, run:

```bash
uv run --frozen python local/configure_navigation.py
```

The helper validates the flag and, when enabled, the service URL before atomically
writing `data/instance/cost-plugin.json`. The enabled configuration looks like:

```json
{
  "enabled": true,
  "url": "http://127.0.0.1:8767"
}
```

This is **public configuration**, not a secret store. It contains only enablement
and the browser-facing cost-service URL.

For the prepared Docker Desktop instance, deploy the optional read-only overlay:

```bash
docker --context desktop-linux compose \
  -f local/compose.yaml -f local/compose.navigation.yaml \
  up -d --no-deps --force-recreate --wait --wait-timeout 240 semoss
```

**This recreates the SEMOSS container and interrupts its active sessions.** Its
existing data volumes are retained. The overlay mounts the rebuilt client and
runtime configuration; it does not rebuild Java, modify the base image, provision
SEMOSS accounts, or start the separate cost service.

For another deployment, the helper accepts `--output /path/to/cost-plugin.json`.
Serve that file beside the modified client's built `index.html`. Use your
deployment system to publish it read-only and preserve the cost service's exact
public origin.

After deployment, refresh SEMOSS and open its sidebar:

- Administrators see **Cost administration**, linking to `/admin`.
- Other users see **My costs**, linking to `/my-costs`.
- Links open a new tab; the plugin independently authenticates and authorizes
  the user. The menu label is not an authorization decision.

Changing the flag or URL requires regenerating and redeploying this file, not
rebuilding the frontend. The Compose recipe uses `--force-recreate` so its
file-backed configuration mount is refreshed. Missing or invalid configuration
hides the link and logs a browser error. A valid disabled configuration does not
contact the cost service.

## Show usage by application inside SEMOSS

A system owner can see cost by application, with every application's users beneath it,
in the **Cost** tab of SEMOSS **Settings > Enterprise Usage**. The tab frames this
add-on's page `/embed/applications`; it does not read SEMOSS data itself. It needs a
SEMOSS UI that has the Cost tab (SEMOSS UI `dev`, which adds it to the existing
admin-only Enterprise Usage page).

What the page shows, for the dates chosen (this month by default) and for model
calls, database queries or both:

- A row per application, largest first, with recorded and estimated cost in USD,
  operations, unpriced operations, failures and the number of users.
- Open a row to see each user of that application, their cost and their share of it.
  Usage with no application shows as **[unassigned]**.
- A system owner (a SEMOSS administrator) sees **all applications and all users**.
  Anyone else who opens the page directly sees only their own usage, as on
  *My costs*. The framed page cannot be reached from the Cost tab by non-administrators,
  because Enterprise Usage is an administrator page.

The page has no sign-in of its own. It uses the SEMOSS session the browser already holds, so
a user signed in to SEMOSS sees it at once, with no second login; one who is not signed in is
told to sign in to SEMOSS. That works when the browser sends SEMOSS's cookie to the add-on:
serve the add-on under the same address as SEMOSS (`SEMOSS_COST_BASE_PATH`), or on a host
that SEMOSS's cookie is scoped to.

### Turn it on

1. **Let SEMOSS frame the page.** Set `SEMOSS_COST_FRAME_ANCESTORS` on the add-on to the
   exact address people use for SEMOSS, for example
   `SEMOSS_COST_FRAME_ANCESTORS=https://semoss.example.com`, and restart it.
2. **Point the SEMOSS UI at the add-on.** The Cost tab reads `cost-plugin.json` beside the
   built client's `index.html`, the same file and format as the sidebar menu above:

   ```json
   { "enabled": true, "url": "https://costs.example.com" }
   ```

   `local/configure_navigation.py` writes it. It is read when the page opens, so
   changing it does not need a rebuild. With `"enabled": false`, or no file, the tab
   says Cost is not turned on and frames nothing.
3. **Let the add-on see SEMOSS's cookie.** The framed page uses the SEMOSS login, so the
   browser must send SEMOSS's session cookie to it. The recommended layout is the one the Cost
   tab already uses: a path on the SEMOSS address that the reverse proxy sends to the add-on
   (`SEMOSS_COST_BASE_PATH`), which makes the cookie first-party. A different site is not
   supported: browsers do not send a cookie to a framed page on another site.

For a local trial, serve both on `127.0.0.1` (cookies ignore ports) and set
`SEMOSS_COST_FRAME_ANCESTORS=http://127.0.0.1:<SEMOSS port>`.

Open SEMOSS as `http://127.0.0.1:<port>`, not `http://localhost:<port>`. Cookies are scoped by
host name, so SEMOSS's cookie for `localhost` would not reach the add-on on `127.0.0.1`, and
the add-on refuses `localhost` for that reason. It also refuses `[::1]`, which
browsers ignore in a framing policy.

### The endpoint behind it

`POST /platform/usage/applications?scope=shared|personal` returns the same figures as
JSON for your own tooling. The body takes `window`, `kind` (`model` or `database`; leave it
out for `model`, or send `null` for both kinds together; any other word, including `all`, is
refused with `422`), `limit` (applications, up to 500) and `users_per_application` (up to 500).
`scope=shared` needs a SEMOSS administrator and otherwise returns `403`. It uses the
large-read limits above, answers `409` until a sync has run, and answers `422` when
one report would hold more than 100,000 application and user combinations; choose a
shorter range.

## How it works

```text
SEMOSS model/query metadata
          |
          | Administrator-triggered sync
          v
Normalized identities, resources, timestamps, and quantities
          |
          | SEMOSS-recorded model amount or current operator rate
          v
SQLite ledger: operation + saved pricing snapshot
          |
          +--> Permission-filtered itemized reports and cost traces
          +--> Shared-cost allocations and audit runs
          +--> Budget evaluation and workload forecasts
```

### Collection and storage

The plugin connects to the configured SEMOSS instance, not directly to AWS,
Azure, or GCP. Administrators explicitly sync model or query metadata for a
date window of at most 31 calendar days in the SEMOSS timezone. Start dates are inclusive and end dates exclusive.
Current-day imports require opt-in and remain provisional.

- **Models:** logged responses, model IDs, native identity, timestamps, token
  metadata, available application IDs, and recorded cost metadata. Requests
  without a recorded response are not priced by this source.
- **Database queries:** query IDs, database IDs, native identity, timestamps,
  elapsed time, and available failure status from `QUERY_TRACKING`.
  This source has no application ID or measured CPU/I/O quantities.

The connected collector does not import `catalina.out`, prompts, model answers,
SQL text, or passwords into the ledger. Missing application attribution remains
unassigned; it is not guessed from the database or user.

The ledger retains usage, pricing snapshots, control versions, allocations,
saved report definitions, and alerts. It is bound to the SEMOSS source URL and
timezone; do not reuse it for another instance without a reviewed migration.
Keep its directory private and use SQLite-aware backups.
Commitment declarations and optimization-review decisions are part of the same
versioned controls. Removing a current declaration does not erase its audit history.

### Three different kinds of cost

| Basis | How it is obtained | Interpretation |
| --- | --- | --- |
| SEMOSS-recorded model cost | Available `COST_MICROS` converted to USD | An amount recorded by SEMOSS, not independently reconciled against a vendor invoice |
| Usage estimate | Operator-managed rates per logged operation, elapsed query second, or million input/output tokens | An estimate with an explicit assumption and saved rate version |
| Allocated infrastructure | Declared monthly USD pools, calendar-prorated and distributed by configured weights or observed usage | A share of an existing expense, not an additional expense |

Recorded model cost takes precedence over a manual estimate. Missing prices,
missing quantities, ambiguous input/response pairing, and unsupported special-token
pricing do not silently become zero-cost events. Known zero and unavailable are
different states.

Configure rates **before the first import** when estimates are needed. Changing a
rate later does not change operations that were already imported, and syncing the
same dates again does not either (it reports them as unchanged). To price imported
history with the saved rates, use **Price past usage again** below. **Explain cost**
shows the operation's evidence and saved valuation.

#### Price past usage again

Integrations, under Managed pricing. It applies the **saved** rates to operations already
in the ledger, for the selected dates (at most 31 days), in two steps:

1. **Preview** changes nothing. It reports how many operations would be newly priced or
   have their price refreshed, the estimated USD in those dates before and after, and the
   resources that still have no rate (so you can see what to add).
2. **Apply** writes the previewed result. It is refused if the saved rates have changed
   since the preview (preview again), and it applies the same dates, type and mode that
   were previewed.

Two modes. **Only unpriced operations** (the default) fills in operations that have no
price and leaves everything already priced alone. **All estimated operations** also
refreshes operations that already have an estimate, for when a rate was wrong. In both:

- A cost SEMOSS recorded is never changed.
- An operation that has a price never becomes unpriced because a rate was removed; it
  keeps the price it had.
- The earlier valuation of every changed operation is kept in the ledger under the run
  id, and the run (who, as user id and login type, when, rates version, dates, mode and the
  counts) is listed under Earlier repricing runs and at `GET /platform/reprice/runs`. An
  apply that changes nothing writes nothing and records no run: the response then has
  `applied: true`, `changed: false` and `run_id: null`. `changed` is true only when an apply
  wrote something (a preview always has `changed: false`).
- Applying resolves the open budget alerts, as saving rates does, so budgets are judged
  again on the new prices at the next evaluation.

`POST /platform/reprice` takes `window`, optional `kind` (`model` or `database`), `mode`
(`unpriced` or `all`), and `apply` with the `controls_version` the preview returned.
Administrators only. There is no undo button: the earlier valuations are kept so a change
can be traced, not restored automatically.

Shared pools can be distributed by logged operation count, query elapsed time,
equal active subjects, or explicit weights, grouped by user, application, or
resource. Unattributed amounts remain unallocated. Do not add a pool's allocations
to another estimate of the same infrastructure expense.

The connected pricing controls use **USD only**. Query elapsed time is not CPU
time, and a per-query estimate is not an exact database bill.

### Authorization and privacy

The backend obtains identity and administrator status from SEMOSS and rechecks
authenticated requests. Personal usage is matched by **both user ID and login
type**, then filtered against current application access before pagination.
Totals cover all authorized matches, not just the displayed page.

Administrators can manage native direct application grants using `OWNER`, `EDIT`,
and `READ_ONLY`. These actions change **real SEMOSS application permissions**;
there is no separate cost-plugin grant database. Confirmation is required.
New grants have no expiry; edits to existing expiring grants are refused rather
than silently extending access.

Application ownership does not grant access to other users' itemized costs. An owner
can read their applications' summed totals (`/platform/owned/summary`), which list no
user and no individual operation.
Only SEMOSS administrators can request all-user financial reports. Revoking a
direct grant takes effect on subsequent reads, but does not remove independent
group/public access. Own application-unassigned operations remain visible.
Personal allocation shares and budget alerts may retain earlier financial
activity for applications that are no longer accessible.

The add-on keeps one in-memory connection per SEMOSS login (at most 5 per person, where a
newer one replaces that person's oldest, and 256 in total). A connection expires after 15
minutes, is checked with SEMOSS on every request, and does not survive a restart. Run one
worker. The browser receives no cookie from the add-on, only a write-CSRF token that is derived
from its own SEMOSS cookie; it never receives the upstream SEMOSS cookie back.

## Navigate the cost workspace

Both interfaces use the same responsive navigation and cost terminology.
Administrators receive management controls; users receive only their authorized
personal views. The sidebar flows from **Home** to **Secure**:

1. **Home:** review recorded model cost, usage estimates, operations and unpriced
   observations separately. The daily chart offers operations, recorded USD or
   estimated USD. Missing days/amounts remain unavailable. Click an observed day
   or focus it and press Enter/Space to open that day's itemized Explorer.
2. **Cost Explorer:** choose a date window, application or resource/model, usage
   type and grouping. Use the section links for usage totals, itemized operations,
   infrastructure shares and administrator workload forecasts. **Explain cost**
   opens the stored source and pricing evidence for one operation.
3. **Reports:** customize and save model-metadata views. This is the existing
   saved-report builder inside the same navigation, not a second permission
   system. It does not report database operations.
4. **Integrations:** inspect the last successful model/query sync and import
   metadata as an administrator. Configure rates below the connection cards.
   AWS/Bedrock, Azure and GCP cards explicitly say **Not implemented**; they
   neither authorize cloud accounts nor collect invoices. Local hardware costs
   are declared estimates, not automatically metered hardware consumption.
5. **Budgets:** inspect known costs against each budget's limit, with progress,
   remaining amount and data-quality state. A known overrun is flagged even if
   additional operations are unpriced. Each budget uses its **own configured
   period and scope**, not the Explorer filters. Administrators configure and
   evaluate budgets; users see their own account budgets and alerts.
6. **Commitments** (administrators): add/edit/remove a manual monthly USD
   obligation with provider, start, exclusive end, optional resource and evidence
   note. The window amount is calendar-prorated; term status is as of today.
   This is not a reservation purchase, utilization calculation, provider quote or
   verified saving. Do not add a declaration to an overlapping usage expense,
   allocation or invoice.
7. **Optimizations:** review observed unpriced activity, failed queries and
   missing application attribution. Administrators can save a note and one of
   **Open**, **Reviewing**, **Planned** or **Dismissed**. These decisions are
   scoped to reporting access, selection filter, resource/type and dates.
   Users cannot edit them. A finding is a lead to investigate, not proof of
   avoidable spend; there is no captured-savings state or automatic remediation.
8. **Secure:** inspect browser/SEMOSS transport, native RBAC and collection
   boundaries. Loopback HTTP is labeled development transport. Cloud security
   posture is **Not assessed**; configuration does not imply certification or a
   compliance score. Administrators also manage real application grants here.

**Report context** is collapsed on Home and expanded in Explorer/Integrations.
Open **Edit dates & filters**, change the fields, then select **Run usage report**.
The current dates, grouping, filters and chart measure survive navigation and
reload in the same tab, scoped to your exact identity and workspace. Losing the
SEMOSS login clears these settings; results and session tokens are not saved to browser
storage. Storage failures are shown explicitly.

Reports carry over dates and compatible application/model filters. Database-only
Explorer filters do not carry into the model-only builder; the page explains that
boundary. Selecting a saved report applies that report's own settings. Changing
filters invalidates displayed results; a failed refresh reports an error rather
than a successful empty or zero-cost result.

## Administrator and user workflows

### Administrator

1. Sign in to SEMOSS, then open the cost-service root. Start on **Home**, then open **Secure** for
   application access. Review the selected application, exact user/login type,
   and role before confirming any grant change.
2. In **Integrations**, configure **Managed pricing** for relevant resource/model
   IDs, with a meaningful assumption or price-source note. Configure
   non-overlapping infrastructure pools in **Cost Explorer** if needed.
3. In **Integrations**, choose a completed date window (days in the SEMOSS timezone) and use **Sync model
   metadata** and/or **Sync query metadata**. For an initial closed-period import,
   set the exclusive end date no later than today and uncheck **Allow today's
   provisional metadata**.
4. In **Cost Explorer**, run a usage report. Select **All users (SEMOSS admin)** when appropriate,
   group by resource, application, user, day, or type, and inspect **Explain cost**.
5. Calculate infrastructure allocations in **Cost Explorer** and evaluate
   **Budgets** after syncing. Budgets select a cost basis to avoid double counting.
6. Use **Reports** for reusable model views, **Forecast from past usage** in Explorer for a
   range and backtest per series, and **What-if forecasts** for explicit workload scenarios. Review evidence-backed findings in
   **Optimizations**; record planning obligations in **Commitments** when useful.

Imports are manual (or caught up at an administrator's first request), and budgets are evaluated after each
sync or on demand. Alerts are notifications, not spending caps or resource shutdowns; they reach
a webhook or email only when the deployment configures one (see Budget alerts). Workload scenarios express
assumptions; the historical backtest needs sufficient observed, priced history
and does not certify scenario accuracy.

### User

1. Sign in to SEMOSS, then follow **My costs** from the SEMOSS sidebar (or open the cost-service root).
2. Review **Home**, then use **Cost Explorer** to select dates, application or
   resource/model, and usage type. Run the report.
3. Review quantities, cost status, and itemized operations. Open **Explain cost**
   to distinguish recorded amounts from estimates; calculate your infrastructure
   shares separately.
4. Use **Budgets** for personal progress/alerts and **Reports** for saved model
   views. **Optimizations**, **Integrations** and **Secure** explain data gaps,
   source availability and access without exposing administrative controls.

An administrator-created or shared saved report does not override personal data
access. If access changes, subsequent report results can change; reports are live
views, not frozen financial statements.

## Disable the plugin

1. Set `SEMOSS_COST_ENABLED=false` in the cost service's deployment environment
   and restart that service using the same platform factory. Setting a variable
   in another shell does not change an already running process.
2. If the native menu is installed, export the same value in the configuration
   shell, rerun `local/configure_navigation.py`, and redeploy its output using the
   same overlay/deployment procedure above.
3. Refresh open SEMOSS pages.

When kept running in disabled mode, `/health` returns:

```json
{"status": "ok", "cost_enabled": false}
```

Cost pages, login, APIs, static assets, and API documentation return HTTP 404.
The disabled factory does not initialize/open the ledger, contact SEMOSS, or
require `SEMOSS_COST_PLATFORM_URL`. You can instead omit the service entirely.

**Disabling retains existing ledger data and does not undo native SEMOSS
application grants.** Hiding only the menu does not disable a still-enabled cost
service. The synthetic demo and legacy operator API remain independent.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Every page says "Sign in to SEMOSS" although you are signed in to SEMOSS | The browser is not sending SEMOSS's cookie to the add-on. Check that the add-on is served under the SEMOSS address (`SEMOSS_COST_BASE_PATH`), the cookie's `Path` (`/Monolith` is not sent to `/cost/`), and that `SEMOSS_COST_PLATFORM_COOKIE_NAME` is the cookie your SEMOSS sets (often `monolith` or `JSESSIONID`). |
| A request fails with 409 "This ledger file was made for a different SEMOSS URL (or timezone)" | The ledger file belongs to another SEMOSS URL or timezone. Point `SEMOSS_COST_DB` at a new file, or set `SEMOSS_COST_PLATFORM_URL` and `SEMOSS_COST_PLATFORM_TIMEZONE` back. `python -m semoss_cost check` reports this before the start. |
| Cost pages return 404 | Confirm the platform factory and `SEMOSS_COST_ENABLED=true` in the running process, not merely a shell or the SEMOSS container. |
| Native menu is absent | Confirm the modified frontend was built/deployed, its `cost-plugin.json` is served beside `index.html`, and the file is enabled. Check browser errors and refresh. |
| Menu appears but the plugin is unavailable | The menu does not start the service. Check the URL, service process, and service-side flag independently. |
| Invalid host or same-origin error | Use the exact `SEMOSS_COST_PUBLIC_URL`; do not interchange `localhost` and `127.0.0.1` or change the browser port. Check proxy host forwarding. |
| A request fails with "SEMOSS did not provide a CSRF token" | The SEMOSS instance has no CSRF filter. Enable it (`ENABLE_CSRF=true` in the SEMOSS container image), restart SEMOSS, and retry. See [What your SEMOSS instance must provide](#what-your-semoss-instance-must-provide). |
| Service will not start: "Use HTTPS URLs, or literal loopback HTTP, without credentials" | `SEMOSS_COST_PLATFORM_URL` or `SEMOSS_COST_PUBLIC_URL` uses plain HTTP with a host other than `127.0.0.1` or `::1` (including `localhost`). Use HTTPS, or `127.0.0.1`. |
| AWS sync says "Price List API skipped" | The credentials are in a partition that does not serve the Price List API (for example `aws-us-gov`). Use a price file. See [Which partition this is](#which-partition-this-is-and-which-cost-paths-it-leaves-open). |
| AWS sync says "No AWS price catalog" | Set `SEMOSS_COST_AWS_PRICE_FILE` to a catalog built with `python -m semoss_cost.aws_prices`, or enable the Price List API. See [AWS usage estimates](#aws-usage-estimates-no-cost-explorer-or-billing-access). |
| An AWS service is "not estimated: AccessDenied" | Grant the process's role the read-only actions in the AWS section. Other services still estimate. |
| An AWS line shows "Unavailable" | The catalog has no price for that resource (for example an unlisted instance type or a Bedrock model that needs mapping). Rebuild the catalog or set `SEMOSS_COST_AWS_BEDROCK_MODELS`. |
| Sync fails with "SEMOSS returned incompatible usage metadata" | The message ends with the fields SEMOSS sent wrongly (names only, never values), for example `message_type` or `tokens`. Nothing from that page was imported. Check that the SEMOSS build records model usage (see [What your SEMOSS instance must provide](#what-your-semoss-instance-must-provide)) and that the window is a closed day range. |
| TLS verification fails | Check the SEMOSS hostname and trusted CA file. Do not turn verification off. |
| HTTP 401 or 403 | Reauthenticate after expiry/restart; confirm native administrator status for admin operations and current application grants for personal reports. |
| Anything is missing, empty or Unavailable | Open Integrations, **Setup and access**. It names the exact setting, permission or rate. See [First run on a new SEMOSS](#first-run-on-a-new-semoss). |
| Empty usage or unavailable costs | Check tracking, sync dates, permissions, source quantities, and rates. A successful empty read does not prove there was no activity. |
| Existing amounts do not change after a rate update | Rates apply when an operation is first imported, and a re-sync reports already imported operations as unchanged. Preview and apply **Price past usage again** (Integrations) for the dates you want updated. |
| An ID shows instead of a model or application name | Names are read from SEMOSS's administrator catalog (`AdminGetEnterpriseUsageFilterOptions`) each time an administrator syncs. Sync again as an administrator; a SEMOSS version without that catalog, or a failed read, leaves the ID visible and never fails the sync. Application names are shown only for applications the signed-in user can currently open. Hover a name to see its ID. |
| Query usage has no application | The query-tracking source does not provide an application ID. It remains unassigned. A model call has an application only when SEMOSS logged one, so calls made outside an application, or logged by a SEMOSS build that does not record it, are unassigned too. |
| Home shows no data yet | An administrator must sync metadata in Integrations. A successful empty import still does not establish zero spend. |
| A review is no longer visible | Check the selected dates, reporting scope, filter and status. Reviews belong to an evidence scope; they do not carry into another scope. |
| A declaration amount differs from its monthly rate | Window USD is calendar-prorated only over the overlapping term. Monthly USD is the manually declared full-month obligation. |
| A save reports a version conflict | Another settings version was saved. Use Secure's advanced controls to reload, review the current values, and retry intentionally rather than overwriting them. |
| Source/timezone mismatch | Use the ledger associated with this source. Do not bypass the binding check or silently combine deployments. |

## Current limits and further references

- Collection is administrator-driven: there is no unattended service-account
  collector, so days are only read while an administrator signs in.
- No live AWS/Azure/GCP billing collectors, CloudWatch collector, automatic
  provider price catalog, or invoice reconciliation. Provider preparations
  discussed separately are not implemented connectors.
- No production SSO or high-availability session store. The local Docker setup
  and custom frontend overlay are development tools, not an assessed production
  deployment.
- No complete IDE/MCP attribution chain, accepted-delivery-outcome accounting,
  or vendor-funded or externally hosted credit reconciliation.
- No automatic reservation purchases, measured commitment utilization, verified
  cloud savings, remediation jobs, cloud posture scan or compliance assessment.
- Model metadata can be absent, and usage completeness remains unknown.
  Neither illustrative local prices nor synthetic demo output is a verified bill.
- The native UI integration is validated against the modified `v5.4.0` checkout.
  Its production build and focused tests passed, but the upstream full-project
  TypeScript check is not clean; see the release qualification below.

Further references:

- [Technical overview, workflows, and API](../README.md#connected-control-center)
- [Prepared local instance and credentials handling](../README.md#run-against-the-prepared-local-instance)
- [Native frontend integration and release qualification](../README.md#optional-native-semoss-menu)
- [SEMOSS UI build and runtime configuration](../../semoss-ui/README.md#optional-cost-reporting)
- [Environment gate and authorization implementation](../src/semoss_cost/platform.py)
- [Public navigation configuration helper](../local/configure_navigation.py)
- [Read-only local frontend overlay](../local/compose.navigation.yaml)

The local acceptance scripts are for prepared test fixtures and include grant
and pricing mutations. They are not production onboarding commands.
