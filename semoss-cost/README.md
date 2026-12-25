# SEMOSS Cost

Standalone cost-accounting backend for SEMOSS: native-identity reporting,
metadata-only usage collection, traceable pricing, shared-cost allocation,
budgets, workload forecasts, and a separate synthetic billing demo.
The standalone add-on does not require backend changes to SEMOSS. Optional native
menu integration is provided in the matching SEMOSS frontend source checkout.

**Start here:** [Plugin enablement and operation guide](docs/plugin-guide.md)  
**Permissions:** it needs no SEMOSS service account (everyone signs in as themselves) and no AWS write access; the exact SEMOSS, host and AWS IAM requirements are in [Required permissions](docs/plugin-guide.md#required-permissions).
covers setup, native-menu installation, administrator/user workflows, cost
calculation, RBAC, disabling the plugin, and troubleshooting.

**Prototype boundary:** the connected control center reads actual SEMOSS metadata,
**not provider invoices**. Recorded model amounts, operator-priced estimates,
and infrastructure allocations remain separate. The only billing adapter is
`fixture`; there is no live AWS/Azure/GCP billing collector, CloudWatch collector,
automatically verified provider price catalog, or invoice reconciliation.
The add-on has no login of its own: it uses the SEMOSS login the browser already holds. Do not use
synthetic data or the local validation prices for financial reporting.

## Connected control center

Open **http://127.0.0.1:8767/** for the real-instance workspace. This is a separate
add-on, not a page installed inside the SEMOSS application. The synthetic demo
on port **8766** remains isolated.

**Starting on a new SEMOSS?** An administrator's Integrations page has a **Setup and access**
panel: one row per value the add-on shows, whether it works, and exactly which SEMOSS setting,
cloud permission or rate is missing. The order to follow is in the guide's
[First run on a new SEMOSS](docs/plugin-guide.md#first-run-on-a-new-semoss).

### Home-to-Secure workspace

The connected plugin now has an original, responsive product interface with a
shared sidebar instead of one long management page. It borrows familiar
cost-management interaction patterns, not Pump branding, data, or billing claims.

Every page, the sign-in screen and the synthetic demo share one light, neutral theme
(system font, black primary actions, outlined secondary actions, a green sidebar
accent, 8px corners). Only generic design tokens are used: no third-party fonts,
logos or brand assets. State is never conveyed by color alone: every chip,
bar and card also carries its text label.

| Area | Working behavior |
| --- | --- |
| **Home** | Separate recorded-cost and estimate cards, logged/unpriced counts, observed daily trends and next-step links. Cards and findings open Cost Explorer with their context (type, resource and a **Show only** issue filter: unpriced, failed or no application recorded) applied; the Home overview itself is never narrowed by that filter. Unknown amounts and missing days are not filled with zero. |
| **Cost Explorer** | Date, resource/model or application filters; grouping, paginated items and cost traces. Select a chart day to drill down. Section links lead to infrastructure shares and administrator what-if forecasts. |
| **Compare models** | In Cost Explorer: per-model responses, recorded and estimated cost (kept separate, averaged only over responses with a known amount), unpriced counts, latency (median, p95, missing count) and unanswered requests, for the current report context and RBAC scope. Unanswered requests are inputs with a transaction ID and no logged response; they may be failures or still running. Models are not ranked and quality is not measured; models under 30 responses are marked small-sample. |
| **Reports** | Model-metadata report builder, selected columns and versioned personal/shared saved views, with the same sidebar. Database items remain in Explorer. |
| **Integrations** | Actual SEMOSS model/query sync state, with the last successful sync shown as a UTC time (the exact timestamp is in the tooltip). Cards are tinted by state: imported, not synced, declared estimates, and dashed/muted for AWS/Bedrock, Azure and GCP billing, which are explicitly unavailable, not pretend connections. Administrators can import metadata on demand and manage rates. Optional catch-up collection (`SEMOSS_COST_AUTOSYNC_DAYS`, see the environment table) borrows the signed-in administrator's own session and stops when it ends. |
| **Budgets** | Known spend, limit, remaining amount and progress for each budget's own date window; existing configuration, evaluation and in-app alerts. Each budget shows a state chip and a progress bar that is dark when normal, amber near the threshold and red when over budget; a hatched bar means the figure is a lower bound because some operations are unpriced. A known overrun stays an overrun even when some operations are unpriced. |
| **Commitments** | Administrator-only, versioned declarations of monthly obligations, terms, provider, optional resource and evidence note; add, edit and remove. Calendar-prorated amounts are planning records, not purchases, measured utilization or savings. Amounts are shown to the cent (the exact value is in the tooltip) and each declaration has an Active, Upcoming or Ended chip. |
| **Optimizations** | Findings grounded in authorized unpriced operations, failed queries and missing application attribution. Administrators can move a finding through `open` → `reviewing` → `planned` → `approved` → `implemented` → `verified` (or `dismissed`), with a note and an accountable owner (required from `approved`); `verified` also needs written evidence. Each save is a versioned control change, so the history is retained; users have a read-only view. No savings amount or automatic remediation is claimed. |
| **Secure** | Transport, native authorization and metadata-collection configuration; administrator application-grant management. Each readiness check is tinted by its state (configured, development, not assessed). Cloud posture is **not assessed**, and there is no compliance score. |

Dates, grouping, filters and chart measure survive navigation/reload in the same
browser tab, scoped to the SEMOSS identity and administrator/personal workspace.
They are cleared when SEMOSS ends the login; report results and session tokens are not stored
there. On Home, open **Edit dates & filters** to change the context, then **Run
usage report**. Explorer and Integrations expand those controls automatically.
Reports reuse the context's dates and compatible application/model filters;
database-only filters do not carry into the model-only builder.

Budgets use their configured dates and scopes, not the Explorer resource/date
filter. Personal budgets remain exact-account financial records. Commitments use
the current report dates for proration and report term state as of today.
Review decisions are tied to the reporting access scope, selection filter,
resource/type and dates; a decision does not apply to a different evidence scope.
Changing declared controls does not reprice historical usage or create a cloud bill.
All authorization remains server-side; navigation visibility never grants access.

### Optional deployment and separate interfaces

The connected plugin is **off by default**. Enable it explicitly before starting:

```bash
export SEMOSS_COST_ENABLED=true
```

Unset the variable or set `SEMOSS_COST_ENABLED=false` and restart to disable it.
Only `true` and `false` are accepted (case-insensitive); invalid values fail startup.
When off, the factory registers no cost pages, login, APIs, static assets, or API
documentation. Only `/health` remains, returning `cost_enabled: false`. It does not
open/create the cost database or contact SEMOSS, and does not require the platform
URL. Existing ledger data is retained, not deleted. Installations that do not need
cost reporting can omit this separate package/service entirely.

The flag controls this add-on, not the explicitly separate synthetic demo or the
legacy operator API. **Automatic registration in SEMOSS's native sidebar is not
part of an unmodified SEMOSS release.** The optional native-menu installation
below connects the same flag to SEMOSS's sidebar; setting an environment variable
alone does not install a frontend integration that is absent from an existing image.

When enabled, the start page redirects a browser that holds a SEMOSS login according to SEMOSS's current role (a browser without one is told to sign in to SEMOSS first):

- **[Administrator console](http://127.0.0.1:8767/admin):** native application
  and user search, direct application grants, all-user itemized reports, prices,
  pools, budgets, imports, and forecasts. Its HTML route and management APIs
  both require SEMOSS administrator permission. Opening a protected page without
  a SEMOSS login returns to the start page; API requests still return HTTP 401.
- **[My costs](http://127.0.0.1:8767/my-costs):** a separate user interface with
  application/date/type filters, grouped totals, paginated operation line items,
  quantities, statuses, saved pricing explanations, personal allocation shares,
  and personal alerts. It contains no administrative forms. Administrators may
  also use this page to inspect their own usage.

Grant management forwards the authenticated administrator's request to native
SEMOSS project RBAC, using **both user ID and login type**, and the existing roles
`OWNER`, `EDIT`, and `READ_ONLY`. No competing local permission store is created.
The form requires explicit confirmation because these changes affect real
application access, not merely cost-report visibility. New direct grants have
no expiry in the current native admin API; edits to expiring grants are refused
rather than silently making them permanent. Manage their expiry in SEMOSS.

Personal line-item totals, traces, and saved AI report execution are filtered
server-side by exact identity and current accessible applications returned by
SEMOSS. Group/public access is delegated to SEMOSS, not reimplemented. Revocation
takes effect on the next read. Removing a
direct grant does not remove independent group or public access. Application
ownership never authorizes other people's cost items; only SEMOSS administrators
can request all-user financial reports. Own operations without an application ID
remain visible as unassigned. Account-level budget alerts and infrastructure
shares remain personal financial records and may include earlier usage for
applications no longer accessible.

Line-item pagination occurs **after** identity, permission and report filtering;
totals cover all authorized matches, not just the current page. Pages are live
reads, not a frozen export snapshot. Native permission lookup failures fail the
request explicitly, not as a successful empty/zero-cost report.

### Optional native SEMOSS menu

The sibling [SEMOSS UI checkout](../semoss-ui/README.md) is based on the official
`v5.4.0` tag (`087be9918eb23904297eff999b338c5fa725e57f`). Its sidebar reads a small,
same-origin runtime configuration, shipped disabled by default. When enabled,
administrators see **Cost administration** and users see **My costs**, including
users whose catalog menu is admin-only. Links open the appropriate plugin page
in a new tab; the plugin still signs users in and independently enforces RBAC.
This is not single sign-on, and a menu link is never an authorization grant.

For this prepared local instance, build the matching client once, then generate
configuration from the same environment used to start the plugin:

```bash
# Start in semoss-cost. Use the supported Node 24 runtime and frozen dependencies.
cd ../semoss-ui
npm exec --yes --package=node@24 -- pnpm install --frozen-lockfile --ignore-scripts --filter @semoss/client...
npm exec --yes --package=node@24 -- pnpm exec turbo run build --filter=@semoss/client...
cd ../semoss-cost

export SEMOSS_COST_ENABLED=true
export SEMOSS_COST_PUBLIC_URL=http://127.0.0.1:8767
uv run --frozen python local/configure_navigation.py
docker compose -f local/compose.yaml -f local/compose.navigation.yaml \
  up -d --no-deps --force-recreate --wait --wait-timeout 240 semoss
```

Start/restart the cost service with the same exported setting using the connected
startup command below. The base Compose deployment is unchanged; the optional
overlay mounts only the rebuilt client and public configuration read-only, leaving
SEMOSS data volumes intact. It does not patch compiled bundles, rebuild Java, or
change the baseline image. The custom frontend is a development overlay, not the
published/assessed frontend artifact; review and package it before production use.

To turn it off, set `SEMOSS_COST_ENABLED=false`, regenerate the configuration,
run the same Compose command, restart the plugin, and refresh open SEMOSS pages.
No frontend rebuild is needed for flag or URL changes. Regeneration validates the
flag and service origin before replacing the prior configuration. Configuration
contains no credentials; the service URL must be an HTTPS origin or literal
loopback HTTP origin. Disabled navigation does not contact the cost service.
Missing or malformed frontend configuration hides the link and logs an explicit
browser error instead of leaving a broken entry.

Both native roles were verified in the enabled and disabled states. The focused
frontend tests pass and the production client build succeeds. The upstream
`v5.4.0` client has 310 full-project TypeScript diagnostics with its frozen lockfile;
comparison with the unmodified source found no added diagnostics and none in the
changed sidebar/component files. This is not a clean full-project type-check.

### Six connected workflows

1. **Native reporting:** sign in to SEMOSS as usual. Identity and admin
   permission come from SEMOSS and are rechecked for authenticated requests.
   Ordinary users see only their exact user ID + login type. Administrators can
   sync metadata and select all-user reports. The
   [saved AI report workspace](http://127.0.0.1:8767/native-reports) supports
   filters, columns, grouping, and personal/shared presets; a preset never grants
   access to somebody else's data.
2. **Explainable costs:** each operation has a trace containing source evidence,
   resource, identity, time, quantities, valuation basis, and the immutable
   pricing snapshot used. Available SEMOSS model `COST_MICROS` takes precedence.
   Missing prices, missing token quantities, ambiguous request/response pairing,
   and non-zero cache/thinking-token counts are not silently treated as zero.
   When SEMOSS leaves the cache or thinking token columns empty (as a stock
   deployment does), input and output tokens are still priced as a usage
   estimate and the cost trace says those counts were not reported and are
   excluded.
3. **Database metering:** read `QUERY_TRACKING` metadata through an admin-only,
   fixed query, not by importing `catalina.out` or arbitrary SQL. Track query IDs,
   databases, user identities, timestamps, elapsed milliseconds, and failure flags.
   Tracking must be enabled in SEMOSS. The source has **no application ID, CPU/I/O
   measurement, or exact per-query bill**. Elapsed time is not CPU time; per-query
   and per-elapsed-second prices are explicitly managed estimates.
4. **Shared infrastructure:** define monthly USD pools and allocate by logged
   operations, query elapsed time, equal active subjects, or explicit weights.
   Select user, application, or resource dimensions and optional scope filters.
   Pools are calendar-prorated; rounding conserves the declared total. Missing
   attribution/weights remain unallocated. Saved runs retain their controls
   version and input digest. Only administrators can retrieve full audit runs;
   personal results hide other users and pool totals. Allocations redistribute
   an existing expense and must not be added to another estimate of that expense.
5. **Budgets and alerts:** configure user/application/resource/deployment budgets
   against one cost basis. Evaluate to persist deduplicated threshold,
   projected-overrun, missing-price, and insufficient-data alerts. Users can view
   and acknowledge only authorized alerts; historical/resolved alerts remain
   auditable. Each budget shows the date it will run out at the current pace and its
   largest resource, application and user drivers. Alerts are **notifications**, not hard caps or
   shutdowns; they stay in the app unless the deployer sets a webhook or SMTP destination
   (`SEMOSS_COST_ALERT_*`), after which each new threshold, over-budget or projected-overrun alert
   is sent once per channel after a sync or evaluation. Syncs are still started by an administrator.
6. **Workload forecasts:** vary active users, requests per user, token sizes, query
   durations, and growth. Fixed pools stay separate from variable consumption;
   select only non-overlapping fixed costs. The separate historical backtest uses
   a rolling seven-day mean with one-day holdouts and requires 14 consecutive,
   observed, fully priced days. Missing history is not filled with zero. Its MAE
   measures the baseline, not the accuracy of a what-if scenario; no validated
   prediction interval is claimed.

Report/import windows are half-open and limited to 31 days. Current-day imports
require explicit opt-in and remain provisional. Source completeness is unknown,
even after a successful empty read. Model operations are logged responses;
requests that never produce a response are not priced by that source. No prompts,
model answers, SQL text, or passwords are stored in the cost ledger.

### Run against the prepared local instance

The local development instance is available at
**https://localhost:8443/SemossWeb/**. It uses Docker Desktop's `desktop-linux`
context and a SEMOSS image that is already present locally and named by
`SEMOSS_LOCAL_IMAGE` (required, no default), not a public image distributed by this project. Its development TLS material was provisioned
in the external `semoss-cost-local-tls` volume. The Compose file intentionally
does not create accounts, generate certificates, or download images.

```bash
cd semoss-cost
export SEMOSS_LOCAL_IMAGE=<name:tag of a locally available SEMOSS image>
docker --context desktop-linux compose -f local/compose.yaml up -d
docker --context desktop-linux compose -f local/compose.yaml ps
uv sync --python 3.11 --frozen
umask 077
export SEMOSS_COST_PLATFORM_URL=https://localhost:8443/Monolith
export SEMOSS_COST_ENABLED=true
export SEMOSS_COST_PLATFORM_CA="$PWD/data/instance/readiness-ca.pem"
export SEMOSS_COST_PLATFORM_TIMEZONE=UTC
export SEMOSS_COST_PUBLIC_URL=http://127.0.0.1:8767
export SEMOSS_COST_DB="$PWD/data/instance/platform.db"
uv run --frozen python -m semoss_cost check   # every settings problem at once, no network
uv run --frozen python -m semoss_cost serve --host 127.0.0.1 --port 8767
```

`serve` runs the same check first and exits with a plain list instead of a traceback.
`check --online` also makes two read-only calls (SEMOSS, and the AWS partition).
See the [plugin guide](docs/plugin-guide.md#start-the-service). Running `uvicorn
semoss_cost.platform:create_platform_app --factory` directly still works.

Do not start a second process if the control center is already running.
The protected, ignored [runtime directory](data/instance/) contains
[admin.json](data/instance/admin.json) and [reader.json](data/instance/reader.json)
with the generated local test credentials. Read them locally; do not paste them
into chat, command arguments, screenshots, or source control. Native
self-registration was disabled after these accounts were created.

Settings:

- `SEMOSS_COST_ENABLED`: default `false`; explicitly set `true` to register the
  connected plugin. Changing this requires a process restart.
- `SEMOSS_COST_PLATFORM_URL`: required SEMOSS Monolith base URL. Remote upstreams
  require HTTPS; loopback HTTP is permitted only for local development and only
  for a literal `127.0.0.1` or `::1`, not `localhost`. The SEMOSS instance must
  also have its CSRF filter enabled (`ENABLE_CSRF=true` in the container image).
  See [What your SEMOSS instance must provide](docs/plugin-guide.md#what-your-semoss-instance-must-provide).
- `SEMOSS_COST_AWS_ENABLED` (default `false`) and related `SEMOSS_COST_AWS_*` settings estimate AWS
  infrastructure and Bedrock cost from read-only inventory and CloudWatch metrics when Cost Explorer
  and billing are unavailable. Install with `uv sync --extra aws`. Estimates are at list price and are
  not invoices. A Bedrock check compares them with the usage SEMOSS recorded per model. See [AWS usage estimates](docs/plugin-guide.md#aws-usage-estimates-no-cost-explorer-or-billing-access). Cloud estimates share one page and one set of `/platform/cloud` routes, so another cloud is one provider class: see [One page for every cloud](docs/plugin-guide.md#one-page-for-every-cloud). `GET /platform/cloud/summary` gives a page that is served from the SEMOSS origin a display-ready read of every enabled cloud: see [A native cloud summary for another page](docs/plugin-guide.md#a-native-cloud-summary-for-another-page-same-origin-proxy). `GET /platform/owned/summary` gives an application's owner the summed usage of the applications they own, without naming any user: see [An owner's summary](docs/plugin-guide.md#an-owners-summary-of-their-own-applications).
- `SEMOSS_COST_AZURE_ENABLED` (default `false`) and related `SEMOSS_COST_AZURE_*` settings estimate Azure virtual machine, managed disk, blob storage and PostgreSQL/MySQL flexible server cost from Azure Resource Manager and Azure Monitor read-only calls, priced with the public Azure Retail Prices API. Install with `uv sync --extra azure`. Retail list price, not an invoice, and not yet checked against a live subscription. See [Azure usage estimates](docs/plugin-guide.md#azure-usage-estimates-no-cost-management-or-billing-access).
- `SEMOSS_COST_GCP_ENABLED` (default `false`) and related `SEMOSS_COST_GCP_*` settings estimate Google Cloud Compute Engine instance, Persistent Disk and Cloud Storage bucket cost from Compute Engine, Cloud Storage and Cloud Monitoring read-only calls, priced with the Cloud Billing Catalog (read with the process's own Google sign-in, or from a saved price file). Install with `uv sync --extra gcp`. List price, not an invoice, and not yet checked against a live project; the panel shows how many prices were recognised. See [GCP usage estimates](docs/plugin-guide.md#gcp-usage-estimates-no-cloud-billing-export-or-billing-access).
- `SEMOSS_COST_SNOWFLAKE_ENABLED` (default `false`) and related `SEMOSS_COST_SNOWFLAKE_*` settings read Snowflake credits per warehouse-day and, for tagged statements, per query, from the account usage views through the SQL API. Dollars need a price per credit you state. Not an invoice. See [Snowflake credit estimates](docs/plugin-guide.md#snowflake-credit-estimates).
- `SEMOSS_COST_DATABRICKS_ENABLED` (default `false`) and related `SEMOSS_COST_DATABRICKS_*` settings estimate Databricks DBU cost at list price from the account's billing system tables, through a SQL warehouse and a dedicated service-principal token. Not an invoice. See [Databricks usage estimates](docs/plugin-guide.md#databricks-usage-estimates-dbus).
- `SEMOSS_COST_PUBLIC_URL`: exact browser origin, default `http://127.0.0.1:8767`.
  Host and write-origin checks use this value.
- `SEMOSS_COST_PLATFORM_CA`: optional trusted CA file; TLS verification is never
  disabled. The example trusts this instance's development certificate.
- `SEMOSS_COST_PLATFORM_TIMEZONE`: IANA timezone of source timestamps, default
  `UTC`. Imports are bound to the source URL and timezone.
- `SEMOSS_COST_PLATFORM_COOKIE_NAME`: SEMOSS's session-cookie name, default `monolith`;
  configure it explicitly for an instance using a different cookie. The add-on reads this
  cookie on every request.
- `SEMOSS_COST_PLATFORM_LOGIN_URL`: optional address of SEMOSS's own sign-in page, linked from
  the start page for a visitor who is not signed in.
- `SEMOSS_COST_DB`: persistent ledger path. The connected default is
  `data/platform.db`; the example uses the permission-restricted instance directory.

The add-on has no sign-in, no password form and sets no cookie. It acts as the SEMOSS
login the browser already holds, so it must be served where the browser sends SEMOSS's session
cookie (the same address, for example behind the same ingress with `SEMOSS_COST_BASE_PATH`).
A write-CSRF token derived from that cookie is read from `GET /platform/session`. Connections
are in memory, checked with SEMOSS on every request, expire after 15 minutes, and are rebuilt
from the cookie after a restart. Run one worker. Controls,
imports, revisions, allocations, report definitions, and alerts persist in SQLite.
Changed rates apply to newly valued operations. Historical operations are priced again only when an administrator previews and applies "Price past usage again", which keeps each earlier valuation and records the run.
Keep the directory private and use SQLite-aware backups.

The SEMOSS container has an internal-only network; a minimal TLS passthrough
ingress publishes only `127.0.0.1:8443`. Containers use read-only root filesystems,
unprivileged users, resource limits, and task-specific persistent volumes.
It is **development-only**, not production hardening.
Compose requests 6 GiB for SEMOSS and 128 MiB for ingress.

### Connected API

All `/platform` routes except `GET /platform/signin` require a SEMOSS login. Writes also require
`X-Cost-CSRF`. Personal scope is the default; `scope=shared` requires SEMOSS admin.

| Routes | Purpose |
| --- | --- |
| `GET /platform/signin`; `GET /platform/session` | Where to sign in to SEMOSS (no credentials are taken here); who the SEMOSS login is, with the write token and a permission refresh |
| `GET /platform/applications` | Paginated native accessible applications; `scope=shared` is admin-only |
| `GET /platform/users` | Admin-only bounded native user search; returns identity pairs, not full user records |
| `GET/POST/PUT/DELETE /platform/applications/{id}/members` | Admin-only native direct-grant listing, add, edit and revoke; no local RBAC persistence |
| `GET /platform/status`; `POST /platform/sync/{model\|database}` | Source health and admin-only bounded metadata imports |
| `POST /platform/usage`; `GET /platform/trace/{kind}/{event_id}` | Permission-filtered operation reports (`limit`, `offset`, `total_events`, `next_offset`) and cost explanations |
| `POST /platform/workspace` | Authorized overview, observed timeline, evidence-backed findings, budget progress, admin-only commitment summaries and configuration checks; accepts the usage-query filters |
| `GET/PUT /platform/controls` | Admin-only versioned rates, pools, budgets, commitment declarations and review decisions; `version` reads history, `expected_version` prevents lost updates |
| `POST /platform/allocations`; `GET /platform/allocation-runs/{run_id}` | Authorized shares and admin-only persisted audits |
| `POST /platform/budgets/evaluate`; `GET /platform/alerts`; `POST /platform/alerts/{id}/acknowledge` | Evaluate (and announce new alerts to a configured webhook or email), inspect, and acknowledge alerts |
| `GET /platform/alerts/delivery`; `POST /platform/alerts/delivery/test` | Admin-only delivery status (host and last result only) and a test message |
| `POST /platform/forecast` | Admin-only workload scenarios and historical-baseline backtest |
| `GET /platform/snowflake/status`; `POST /platform/snowflake/sync`, `/estimates`, `/queries` | Admin-only Snowflake credit estimates (404 unless enabled) |
| `GET /platform/databricks/status`; `POST /platform/databricks/sync`, `/estimates`, `/queries` | Admin-only Databricks DBU estimates (404 unless enabled) |
| `POST /platform/forecast/series` | Admin-only forecast of each cost series from its own past, with a range and a rolling backtest ([how](docs/plugin-guide.md#forecast-from-past-usage)) |
| `/platform/report-options`, `/platform/reports/run`, `/platform/report-views` | Native AI report options, execution, and saved definitions |

The prepared instance has real test-user database activity and **illustrative**
rates of $0.01 per logged query, a $31 monthly hosting pool, and a $0.02 personal
validation budget. These are not measured hardware costs or provider prices.
Model metadata reads succeeded but returned no model rows; no LLM/provider calls
were made to manufacture an example. Consequently, real model billing and
long-history forecast accuracy are not established by this local check.

## Connected workspace demo with synthetic data

To see the whole connected workspace, including AWS, Azure and GCP side by side, without a
SEMOSS instance or any cloud account:

```bash
uv run --frozen python -m semoss_cost.platform_demo
```

It listens on `127.0.0.1:8768` only. Open `/demo/signin`, a stand-in for the SEMOSS sign-in page, and pick `alice` (a SEMOSS
administrator), `bob` or `carol`; the demo has no passwords at all. It loads the last 28 closed days first (`--days 1-31`, or
`--no-prime` to start empty and press the sync buttons yourself) into a new temporary
database (`--database` to choose one, `--port` to change the port).

A small stand-in answers the SEMOSS calls the add-on makes with generated model calls and
database queries for three applications and three people. One synthetic provider class,
used once per cloud, returns day lines in the same shape the real AWS, Azure and GCP readers
return, so the cloud panel, shared-cost pools, forecast series and budgets work on them
exactly as on real estimates. One AWS Bedrock model has no price on purpose, to show that a
missing price is unavailable, not zero. It also saves one rate
(0.0125 USD per query-second for the synthetic warehouse, version 1 of the saved rates) so the
Home page shows a usage estimate instead of unpriced database queries; a database that already
has saved rates keeps them. Every status and note says the data is synthetic.
The numbers are made up: they show the interface, not a real cost, and no network call to a
cloud or to SEMOSS is made.

## Interactive demo

```bash
cd semoss-cost
uv sync --python 3.11 --frozen
uv run --frozen uvicorn semoss_cost.demo:create_demo_app --factory --host 127.0.0.1 --port 8766
```

Open **http://127.0.0.1:8766/**. No cloud credentials or API token are needed for
this deliberately isolated, synthetic-only demo. It has three pages, the **Cost
dashboard** (`/`), **Pricing & Infrastructure** (`/pricing`) and **Report workspace**
(`/reports`), linked by a breadcrumb at the top. They use the same light theme as the
connected workspace but are a separate, synthetic surface without its sidebar.

1. Start with **SEMOSS production tags only**: 14 days total **$181.50**, excluding
   14 unrelated records. **$14.00** remains unallocated but visible.
2. Choose **All demo connection charges**: the total becomes **$1,441.50**.
3. Restore the SEMOSS scope. The next-30-day baseline is **$388.93**; choosing
   **50% higher spend** changes the scenario to **$583.39**.
4. Click **Simulate LLM request**. With the initial rate card, each click persists a **$0.006000** estimate.
   Historical billing and its forecast remain unchanged.
5. In **My Costs**, switch between synthetic **Alice** and **Bob**. Choose an
   application and either **Application use** or **Development / testing** before
   simulating a request. The server attributes the request to the selected
   synthetic session, not a person ID in the request body.
6. Select Bob and use **Playground (owned by Alice)**. Bob's personal estimate
   increases; Alice's personal usage does not. Alice's separate owned-application
   total includes Bob's use. These two views must not be added as separate charges.
7. Open **Pricing & Infrastructure**, then **Enter synthetic pricing admin**.
   Select **AWS**, **Azure**, **GCP**, or **Local / on-premises** and enter descriptive
   configuration. Local hosting includes CPU, memory, GPUs, monthly operations,
   and hardware amortization. Edit model rates and a change/source note, then
   **Preview pricing** and **Save pricing version**.
8. For example, change the initial model's input rate to `6.00`, leaving output
   at `15.00`. The preview shows **$0.009000** for 1,000 input + 200 output tokens.
   Return to the dashboard and simulate another request. The new event costs
   **$0.009000**; previous events keep their original rates. Reloading the page
   or restarting the server preserves the saved profile. Select **AI model**
   when configuring multiple model rates.
9. Open **Report workspace** at **http://127.0.0.1:8766/reports**. Select Alice
   or Bob, filter applications/models/users, select columns, group by application,
   model, user/login type or day, and choose sorting and a group limit.
   Save a personal view, or enable the explicitly public synthetic admin to
   publish a shared preset or inspect all sample users.

The report workspace uses a fixed, separate synthetic metadata sample for
December 12-14. It is not the live request simulator, does not use the editable
pricing profile, and does not expose a real SEMOSS connection. Source status
labels identify unconnected or unsupported collectors, rather than displaying
zero-cost database/storage/GPU totals. Saved view definitions persist in the
demo database; a view never grants data access.

The demo uses a fixed synthetic clock/date of December 15, 2026. Its 14-day
history is illustrative, not your AWS account's spending. "Live" means an
immediate local API update after a simulated event, not a streaming cloud bill.

Data persists in `data/synthetic-demo.db`, independently of `SEMOSS_COST_DB`.
The runner refuses a pre-existing non-demo database. Its overview and synthetic
persona-switch endpoints are intentionally unauthenticated, have trusted-host
and cross-origin-write checks, and cannot configure accounts, import arbitrary
records, or call models. Simulation requires the demo's HttpOnly, SameSite=Strict
persona cookie; the public persona switch is **not real authentication**.
Both personas can view the synthetic operator overview. The personal API,
separately tested, derives identity from server-side credential mappings.
The ordinary business API remains bearer-protected with an unexposed random
credential. Keep this demo bound to loopback; it is not a production auth model.
The pricing page has a separate, explicitly public synthetic-admin session
(HttpOnly, SameSite=Strict cookie). It can only preview/change the synthetic
pricing profile, not invoke the ordinary operator API. It is not granted by
the Alice/Bob persona switch, but anyone using this local demo can enable it.
Do not enter real identities, account details, or secrets in this public POC.
Static assets are bundled locally, with no CDN or external requests.
The demo factory explicitly disables native SEMOSS sources, even if their
environment variables are set. Native imports are available in the authenticated connected control center and
the ordinary operator-protected API, never the public demo dashboard.

## Modules

| Module | Responsibility |
| --- | --- |
| [models.py](src/semoss_cost/models.py) | Validated connection, record, batch, manifest, and report contracts |
| [adapters.py](src/semoss_cost/adapters.py) | Billing adapter protocol and fixture implementation |
| [ledger.py](src/semoss_cost/ledger.py) | SQLite transactions, import provenance, corrections, deletion tombstones, manifest versions |
| [selection.py](src/semoss_cost/selection.py) | Exact tag filtering and conflict-aware component matching shared by preview and reports |
| [forecasting.py](src/semoss_cost/forecasting.py) | Pure daily-mean baseline and explicit spend scenarios |
| [usage.py](src/semoss_cost/usage.py) | Rate-snapshot token estimates and separately summarized usage |
| [pricing.py](src/semoss_cost/pricing.py) | Cloud/local configuration, manual model rate cards, pure preview and price resolution |
| [semoss_connector.py](src/semoss_cost/semoss_connector.py) | Opt-in SEMOSS API transport, fixed metadata-only query, pagination and safe errors |
| [semoss_usage.py](src/semoss_cost/semoss_usage.py) | Native usage contracts, exact recorded costs, identity pairs and coverage-aware summaries |
| [platform_client.py](src/semoss_cost/platform_client.py), [platform_sessions.py](src/semoss_cost/platform_sessions.py) | SEMOSS native authentication, CSRF, identity checks and bounded in-memory sessions |
| [platform_access.py](src/semoss_cost/platform_access.py) | Typed native applications, exact user identities and direct-grant contracts; no independent permission database |
| [platform.py](src/semoss_cost/platform.py) | Connected control center, permission-aware API, native report views and static UI |
| [query_usage.py](src/semoss_cost/query_usage.py) | Bounded, metadata-only query-tracking collector |
| [costing.py](src/semoss_cost/costing.py), [operations_ledger.py](src/semoss_cost/operations_ledger.py) | Cost evidence, immutable rate snapshots, revisions, versioned controls and persistent operational ledger |
| [allocation.py](src/semoss_cost/allocation.py) | Pure, conservative shared-pool allocation and exact rounding |
| [budgets.py](src/semoss_cost/budgets.py) | Scoped budget evaluation, run-out date, top drivers and notification-only alert contracts |
| [alert_delivery.py](src/semoss_cost/alert_delivery.py) | Optional webhook and email delivery of budget alerts; settings, message building, no secrets in output |
| [workload_forecast.py](src/semoss_cost/workload_forecast.py) | Fixed/variable workload scenarios and observed-history backtesting |
| [snowflake_usage.py](src/semoss_cost/snowflake_usage.py) | Snowflake credits per warehouse-day and per tagged query, via the SQL API |
| [databricks_history.py](src/semoss_cost/databricks_history.py) | Matches SEMOSS database queries to Databricks statements by query tag, with a time-share cost |
| [databricks_usage.py](src/semoss_cost/databricks_usage.py) | Databricks DBUs at list price from the billing system tables, via the SQL Statement API |
| [series_forecast.py](src/semoss_cost/series_forecast.py) | Per-series forecast with a range, chosen and scored by rolling-origin backtest |
| [aws_partition.py](src/semoss_cost/aws_partition.py) | Which AWS partition the credentials are in and which cost paths that leaves open |
| [reports.py](src/semoss_cost/reports.py) | Validated customizable report definitions, filtering, grouping, sorting and selected metrics |
| [people.py](src/semoss_cost/people.py) | Personal usage, activity breakdowns, and separate authorized app-owner aggregates |
| [identity.py](src/semoss_cost/identity.py) | POC personal-token validation and server-side identity lookup |
| [demo.py](src/semoss_cost/demo.py) | Isolated synthetic data, dashboard endpoints, and local static assets |
| [attribution.py](src/semoss_cost/attribution.py) | Pure resource-to-component attribution and exact per-currency totals |
| [api.py](src/semoss_cost/api.py) | Application configuration, bearer authentication, HTTP contracts and explicit errors |

The dependency direction is API -> adapters/ledger/attribution -> selection/domain models.
No cloud SDK appears in the domain, ledger, or attribution modules. The fixture
adapter accepts already-normalized batches; a future provider collector must
translate its source schema before handing off a validated batch. Add live inventory
and provider-pricing integrations when those capabilities are implemented, rather
than adding nonfunctional methods to the billing adapter.

## Quickstart

Use Python 3.11+ and [uv](https://docs.astral.sh/uv/). Python 3.11 is the validated
runtime for this increment.

```bash
cd semoss-cost
uv sync --python 3.11 --frozen
umask 077
export SEMOSS_COST_API_TOKEN="$(uv run python -c 'import secrets; print(secrets.token_urlsafe(32))')"
export SEMOSS_COST_DB="$PWD/data/cost.db"
uv run --frozen uvicorn semoss_cost.api:create_app --factory --host 127.0.0.1 --port 8765
```

Keep the service in the foreground. Use another terminal with the same securely
supplied environment token to run the examples. Never commit, log, or put a real
token in an example file. Startup fails if the token is absent, shorter than
32 characters, or contains whitespace.

Environment:

- `SEMOSS_COST_API_TOKEN`: required single-operator API credential.
- `SEMOSS_COST_DB`: SQLite file path; defaults to `data/cost.db` relative to the
  process working directory. Parent directories are created at startup.
- `SEMOSS_COST_SEMOSS_URL`, `SEMOSS_COST_SEMOSS_COOKIE`,
  `SEMOSS_COST_SEMOSS_TIMEZONE`: optional native connector settings, configured
  together. See [SEMOSS-local usage connector](#semoss-local-usage-connector).

Use a stable absolute database path and restrict directory permissions.
Back up with SQLite's backup API or stop the service before copying its database.
The lockfile pins the development and runtime dependencies.

### Load the synthetic example

These commands run from this directory. Avoid shell tracing and shell-history
entries containing literal credentials. Curl reads the bearer header from stdin
so the token is not placed in its process arguments:

```bash
cost_curl() {
  printf 'Authorization: Bearer %s\n' "$SEMOSS_COST_API_TOKEN" |
    curl --fail-with-body --silent --show-error --header @- "$@"
}

cost_curl -X PUT http://127.0.0.1:8765/connections/demo \
  -H 'Content-Type: application/json' --data-binary @examples/connection.json
cost_curl -X PUT http://127.0.0.1:8765/deployments/semoss-demo \
  -H 'Content-Type: application/json' --data-binary @examples/deployment.json
cost_curl -X POST http://127.0.0.1:8765/connections/demo/imports \
  -H 'Content-Type: application/json' --data-binary @examples/billing-batch.json
cost_curl 'http://127.0.0.1:8765/deployments/semoss-demo/costs?start=2026-12-01&end=2026-12-02'
```

Expected USD results:

- Selected connection total: `13.25`.
- Attributed deployment total: `12.00`.
- Application: `9.50`; inference: `2.50`.
- Unmatched connection cost: `1.25`.

Rerunning the same import does not duplicate charges. Restarting the server with
the same database path retains connections, manifests, and imported records.

### Tag-based cloud billing proof of concept

This example uses **local synthetic billing records only**. No cloud credentials,
SDK calls, tag changes, or infrastructure changes are involved. It demonstrates
the normalized tags that future cloud billing adapters will supply.

Use the running API and `cost_curl` helper above. The separate `tag-demo`
connection avoids mixing these records with the original demo.

```bash
cost_curl -X PUT http://127.0.0.1:8765/connections/tag-demo \
  -H 'Content-Type: application/json' --data-binary @examples/connection.json
cost_curl -X POST http://127.0.0.1:8765/connections/tag-demo/imports \
  -H 'Content-Type: application/json' --data-binary @examples/tagged-billing-batch.json

# Preview the proposed manifest without saving or changing any deployment.
cost_curl -X POST \
  'http://127.0.0.1:8765/deployments/preview?start=2026-12-01&end=2026-12-02&limit=100&offset=0' \
  -H 'Content-Type: application/json' --data-binary @examples/tagged-deployment.json

cost_curl -X PUT http://127.0.0.1:8765/deployments/tagged-semoss \
  -H 'Content-Type: application/json' --data-binary @examples/tagged-deployment.json
cost_curl \
  'http://127.0.0.1:8765/deployments/tagged-semoss/costs?start=2026-12-01&end=2026-12-02'
```

The [manifest](examples/tagged-deployment.json) requires both
`application=semoss` **and** `environment=production`. Components can then match
`component=application` or `component=inference`, scoped to a connection.

Expected results from the [billing fixture](examples/tagged-billing-batch.json):

- Eight records inspected; five included, three excluded.
- Only USD appears: the untagged EUR charge is excluded entirely.
- In-scope total: `16.25`; attributed total: `12.00`.
- Application: `9.50`; inference: `2.50`.
- Unallocated in-scope cost: `4.25`, including a deliberately ambiguous `3.00`
  charge and a `1.25` charge with no matching component.
- One ambiguous record is flagged. Preview identifies both matching component
  IDs; it is counted once in the in-scope total, never in either component.

Resolve the deliberate overlap by correcting the billing fixture's classification
or changing the manifest, then preview again. Do not assign arbitrary precedence
to hide conflicts.

#### Matching rules

- `required_tags` gates the entire deployment. All keys and values must match.
  An explicit resource ID **cannot bypass** this gate.
- Keys and values are case-sensitive, with whitespace preserved. There is no
  wildcard, substring, implicit case conversion, or missing-value fallback.
  Empty string values are supported; a missing key is not an empty value.
- Inside a component, explicit resource references and tag selectors are
  alternatives (OR); each selector requires all its tags (AND).
- A selector must specify a selected `connection_id` and at least one tag.
  Multiple matches within the same component count once.
- Matching different components is `ambiguous`. These charges remain in
  `unmatched_connection_cost`; reports expose `ambiguous_record_count`.
- Missing or different required tags mean `excluded`. Excluded charges do not
  contribute amounts, currencies, or provisional counts to the report.
- Omitting `required_tags`, or providing `{}`, preserves the original unfiltered
  connection behavior. Existing saved manifests and records remain readable.

The preview returns paginated records with `excluded`, `unmatched`, `attributed`,
or `ambiguous` status and matching component IDs. Summary counts cover the full
requested period, not just the page. Ordering is manifest connection order,
billing date, then record ID. Pagination is not snapshot-pinned across separate
requests: avoid importing changes while comparing pages.

Tags are stored **on each billing line**, not fetched from current resource
inventory. Corrections can update them through the existing import contract.
Tag filters apply at report time; all imported records remain in the ledger for
audit and other deployments. This is accounting selection, **not an access-control
boundary**: the single operator can preview excluded records.

Future AWS/Azure/GCP adapters must map billing-export tags/labels to `tags` with
documented provider-specific semantics. A tag on a live resource does not prove
that it is present on historical billing lines. Untagged credits, shared services,
and unsupported tag dimensions will be excluded by a strict filter, potentially
understating the full deployment cost. Freshness still does not prove completeness.
No provider-specific export mapping or live tag discovery is implemented here.

## API

Interactive schema (this standalone API only; the connected control center publishes no schema to anonymous callers): `http://127.0.0.1:8765/docs`. Use **Authorize** to enter the
token. All business endpoints require `Authorization: Bearer <token>`.
Only liveness and API schema/documentation are unauthenticated.

| Method | Path | Behavior |
| --- | --- | --- |
| GET | `/health` | Process liveness, not storage or billing freshness |
| GET | `/connections?limit=100&offset=0` | List configured connections, ordered by ID |
| PUT | `/connections/{id}` | Create or update a fixture connection |
| POST | `/connections/{id}/imports` | Atomically apply a billing batch |
| POST | `/deployments/preview?start=YYYY-MM-DD&end=YYYY-MM-DD&limit=100&offset=0` | Preview a manifest supplied in the body without saving; page size 1-1000 |
| PUT | `/deployments/{id}` | Save a manifest; changed content creates a new version |
| GET | `/deployments/{id}` | Read the current manifest and version |
| GET | `/deployments/{id}/costs?start=YYYY-MM-DD&end=YYYY-MM-DD` | Current-manifest cost attribution over an inclusive start/exclusive end date window |
| POST | `/deployments/{id}/forecast` | Baseline and scenario from tagged billing history |
| POST | `/usage` | Persist an immutable synthetic usage event and its price snapshot |
| POST | `/usage/priced` | Resolve a managed rate card and persist its version and rate snapshot |
| POST | `/pricing/preview` | Validate a profile and preview local budget/sample token estimates without saving |
| GET | `/pricing/profiles?limit=100&offset=0` | List latest saved profiles (operator only) |
| PUT | `/pricing/profiles/{id}?expected_version=0` | Create a profile or publish a revision using the current version |
| GET | `/pricing/profiles/{id}?version=1` | Read an immutable pricing version; omit version for latest |
| GET | `/deployments/{id}/estimates?start=YYYY-MM-DD&end=YYYY-MM-DD` | Separate tag-scoped estimated spend and up to 20 recent events |
| GET | `/me/deployments/{id}/estimates?start=YYYY-MM-DD&end=YYYY-MM-DD` | Personal-credential-only usage, development/application-use breakdowns, and authorized owned-app totals |
| GET | `/semoss/sources` | Operator-only configured native sources and last successful sync times; no credentials |
| POST | `/semoss/sources/{id}/sync` | Operator-only bounded, transactional native model-metadata import |
| GET | `/semoss/sources/{id}/usage?start=YYYY-MM-DD&end=YYYY-MM-DD` | Operator-only imported native costs and token totals, grouped by model and application |
| GET | `/me/semoss/sources/{id}/usage?start=YYYY-MM-DD&end=YYYY-MM-DD` | Personal native usage, scoped to a server-granted source and exact user ID/login-type pair |
| POST | `/reports/run` | Operator-only custom report over imported native metadata |
| POST | `/me/reports/run` | Same report definition, automatically restricted to the personal credential's source identity |
| GET / PUT / DELETE | `/report-views` (GET), `/report-views/{id}` (PUT/DELETE) | Operator-managed shared presets |
| GET / PUT / DELETE | `/me/report-views` (GET), `/me/report-views/{id}` (PUT/DELETE) | Own presets; GET also returns shared presets for granted sources |

Dates are provider billing dates, not inferred request timestamps.
Money is accepted and returned as decimal strings, never JSON floats.
Input supports at most 18 integer and six fractional digits. Aggregation uses
50-digit decimal precision; currencies are never combined or converted.

Errors: `401` invalid/missing authentication, `404` unknown entity or connection,
`409` unknown deletion, conflicting usage retry, or stale pricing revision;
`422` invalid input, missing model rate, or profile/connection mismatch;
`503` storage failure. Storage exceptions are logged server-side;
database details are not returned to clients.

### Customizable report views

Reports configure presentation independently of collection or pricing.
Example body for either report-run endpoint or a saved-view PUT:

```json
{
  "name": "Application model costs",
  "source_id": "local",
  "window": {"start": "2026-12-01", "end": "2026-12-15"},
  "application_ids": [],
  "model_ids": [],
  "identities": [],
  "group_by": "application",
  "metrics": ["recorded_cost_usd", "input_rows", "unpriced_response_rows"],
  "sort_by": "recorded_cost_usd",
  "descending": true,
  "limit": 100
}
```

- Dates are calendar days in the SEMOSS timezone (`SEMOSS_COST_PLATFORM_TIMEZONE`; the synthetic
  demo uses UTC), inclusive start/exclusive end, spanning 1-31 days.
- Empty filter lists mean all **authorized** values. Entries within one list
  are OR; applications, models, identities and dates combine with AND.
  Identity entries use `{"user_id":"opaque-id","login_type":"NATIVE"}`.
- Grouping supports `application`, `model`, `user` (including login type), and
  `day`. Missing dimensions remain visible as unassigned groups.
- Select any nonempty, unique subset of `recorded_cost_usd`, `input_rows`,
  `response_rows`, `input_tokens`, `output_tokens`, `cache_read_tokens`,
  `cache_creation_tokens`, `thinking_tokens`, and `unpriced_response_rows`.
  The sort metric must be selected. Unknown values sort last in either direction.
- `limit` is 1-1000 groups. The response reports the complete group count,
  selected-column totals across **all** matching groups, and coverage counters,
  independently of this display limit. No matching records yields unavailable
  cost, not a claim of zero spending. Recorded costs are USD and are not invoices.

PUT creates a preset with `expected_version=0` (the default). To replace it,
pass its current revision as `?expected_version=N`; stale writes return `409`.
DELETE also requires the current `expected_version`. Definitions, not result
snapshots, are persisted; updating a preset increments its revision. GET lists
available saved views. The browser's **Save personal view** copies a selected
shared preset into personal ownership rather than modifying the shared one.
Preset dates are fixed; the demo's date shortcuts are relative to its sample
clock, not a scheduled rolling report.

Personal ownership comes from the server credential's stable `person_id`,
never the request body. Personal lists include their own views and shared
definitions for sources they are granted. Shared presets may contain filters
outside an individual's scope; executing them still intersects with that
person's exact source identity. This can legitimately return no rows.
Only the operator can publish/delete shared presets in the normal API.
The demo uses its separate public synthetic-admin role for that demonstration.

The backend supports real imported metadata through the operator/personal
report routes. The browser builder remains synthetic-only; it does not accept
live credentials. Database/storage/compute collectors, formula editors,
shared-infrastructure allocation rules, drag-and-drop layouts and automatic
SEMOSS permission synchronization are not part of this increment.

### SEMOSS-local usage connector

This first native connector reads **AI usage and existing SEMOSS-recorded costs**.
It does not query AWS, Azure, GCP, or model-provider APIs. It targets the
`AdminGetEnterpriseUsage(source=["model"], view=["logs"], ...)` Pixel interface
found in the inspected SEMOSS checkout. It has been validated against mocked
HTTP responses, **not a running SEMOSS instance**; the deployed release must
provide the same metadata contract.

**Permissions:** this upstream endpoint requires a SEMOSS administrator session.
That is different from cloud administrator access. The add-on does not elevate
permissions, automatically sign in, or fall back to unrestricted database reads.
Deployments lacking that permission can leave the connector disabled; a denied
sync reports an error, never a successful zero-cost import. Ordinary-user
upstream collection and database/resource collectors are not implemented yet.

#### Configure an approved source

Run the normal `semoss_cost.api:create_app` factory, not the synthetic demo.
Set the existing operator token and database path, then configure:

- `SEMOSS_COST_SEMOSS_URL`: full approved endpoint, for example
  `https://semoss.internal/Monolith/api/engine/runPixel`.
- `SEMOSS_COST_SEMOSS_COOKIE`: secret cookie header supplied through a protected
  process environment or secret manager, containing `JSESSIONID=<session>`.
  It may also contain the deployment's required routing/affinity cookie.
  Do not commit it, put it in command arguments, paste it in chat, or enter it
  into the pricing page. A dedicated approved session is preferable to an
  administrator's interactive session.
- `SEMOSS_COST_SEMOSS_TIMEZONE`: IANA timezone of the upstream API's naive
  timestamps/calendar windows, for example `UTC`. Verify this against the
  deployed server; the connector never guesses it.

All three are required together. The environment-configured source ID is
`local`. Startup validates configuration, but does not contact SEMOSS.
HTTPS certificate verification is enabled. HTTP is permitted only for literal
loopback addresses (`127.0.0.1` or `::1`). Redirects and environment proxy settings
are not followed. TLS certificates must be trusted by the HTTP client's normal
trust configuration; there is no insecure-TLS switch.

Credentials stay in memory, are omitted from source responses, and are never
stored in SQLite. Expired/denied sessions require operator renewal and service
restart. The API has no route accepting arbitrary upstream URLs, Pixel, SQL, or
credentials. The standard SEMOSS request path may create transient insights
and ordinary request/audit records; it does not invoke models or alter business
data through this connector.

For multiple instances or different page bounds, a custom factory can pass a
`semoss_sources` dictionary of validated `SemossSource` objects to `create_app`.
Supply secrets from protected environment variables. After the first sync, each
source ID is bound to its URL and timezone; changing either requires a new
source ID, preventing accidental mixing of different installations.

#### Import and inspect

Using the `cost_curl` helper above with the **add-on operator token**:

```bash
cost_curl http://127.0.0.1:8765/semoss/sources
cost_curl -X POST http://127.0.0.1:8765/semoss/sources/local/sync \
  -H 'Content-Type: application/json' \
  --data '{"start":"2026-12-01","end":"2026-12-02"}'
cost_curl \
  'http://127.0.0.1:8765/semoss/sources/local/usage?start=2026-12-01&end=2026-12-02'
```

Sync dates mean **source-local completed days**, inclusive start/exclusive end,
for 1-31 days. The connector translates the exclusive end to the upstream
inclusive date convention. It deliberately rejects a window containing the
current source-local day: this version is not real-time metering.
**Days are SEMOSS-local.** Sync windows, report dates, day groups, budget windows, run-out dates,
forecast history and the default dates all count calendar days in the SEMOSS timezone the ledger
is bound to, so a day in the cost center is the same day people see in SEMOSS. Instants (event
times) are stored in UTC and shown in that timezone. Two things stay on UTC days because their
source is bucketed that way: AWS usage estimates (CloudWatch daily statistics) and the Bedrock
checks, where SEMOSS usage is counted by UTC day so both sides cover the same hours. A ledger
created by an earlier version that stored UTC dates is converted once at startup (nothing is
re-read from SEMOSS). Database-query days from before the change were read by UTC day, so after
upgrading a non-UTC deployment, sync the first and last day again to fill the edge hours.
A naive timestamp that falls in a daylight-saving gap (a skipped hour) or repeat (an hour that
occurs twice) is read at the earlier offset, so the same input always gives the same
instant. The sync result and status line say how many rows were read this way
(`dst_adjusted`).

Default pagination is 250 rows/page and at most 20 pages, with a 2 MB response
cap per page. A full final page cannot prove the end was reached and fails:
narrow the window, or use bounded factory settings (maximum 500 rows/page,
100 pages and 10,000 rows total). There is no automatic scheduler or watermark
that could skip late-arriving events. Re-sync overlapping closed windows.

All pages must validate before one SQLite transaction writes anything.
Retries deduplicate by `(source ID, message ID, message type)`. Changed source
records replace their previous normalized values, retaining each import's
allowlisted metadata snapshot and counts for provenance. Concurrent syncs of
one source use an optimistic revision check; a losing sync returns `409` and
must be retried. Missing rows do not delete earlier imports.

Duplicate rows across pages fail with `409`; an upstream error on any page
leaves the existing ledger unchanged. Offset pagination is not a source
snapshot: even a completed-day import cannot prove completeness if historical
records are inserted, corrected, deleted or retained differently during a read.
Reports always declare `completeness: "unknown"`.

#### Native costs and personal access

The allowlist stores message/transaction IDs, model/application/room IDs,
user ID/login type, timestamps, method, token counts, latency and recorded
cost micro-dollars. Display names and unrecognized fields are discarded.
No message-body/detail endpoint is called; prompts, responses, SQL text and
credentials are not persisted. Protect the ledger and backups: opaque user
IDs and usage metadata still require access control and retention policies.

`COST_MICROS` contributes only from RESPONSE rows and is converted exactly to
USD. This is SEMOSS's recorded model-price cost, not an invoice. Unknown prices
stay `null`, not zero; reports expose priced/unpriced response counts and
missing token-category counts. Known subtotals may be partial. Explicit
recorded zero is preserved as zero. Cache and thinking counts are subsets,
not extra total tokens. Per-model and per-application views overlap.

Native data lives in separate `semoss_*` tables. It is not added to billing,
fixture forecasts, or synthetic usage estimates, and changing the add-on's
pricing profiles does not reprice imported SEMOSS costs. Applying local rates
to unpriced native calls requires a later category-aware pricing integration.

A custom factory can grant a personal token access to its own native usage:

```python
PersonalAccess(
    person_id="local-alias",
    deployment_ids=[],
    semoss_identities={
        "local": SemossIdentity(user_id="opaque-semoss-id", login_type="NATIVE")
    },
)
```

Import `PersonalAccess` from `semoss_cost.people` and `SemossIdentity` from
`semoss_cost.semoss_usage`, and pass the mapping through `personal_tokens` as
described below. The native source mapping is independent of deployment grants.
Both identity fields match exactly, without trimming or case folding. Legacy
rows with missing login types remain unattributed; matching just a user ID
never grants access. Personal tokens cannot sync or read operator-wide totals.
The response is `private, no-store`; query parameters cannot change the identity.
This server-configured mapping is not automatic SEMOSS SSO or permission
synchronization, and does not confer application-owner access.

Connector errors include `403 access_denied`, `409 unstable_pagination`,
`422 open_window/window_too_large`, and `502` for network, upstream, schema or
Pixel failures. Upstream bodies and exception details are not returned or
logged. An upstream Pixel error can mean permissions, missing features, or
disabled/unavailable logs; check SEMOSS's own logs rather than treating it as
zero usage. Reports return `404` until a source has a successful sync.

### Forecast contract

```json
{
  "history_start": "2026-12-01",
  "history_end": "2026-12-15",
  "forecast_days": 30,
  "spend_change_percent": "50"
}
```

The history window is inclusive/exclusive and must span 7-90 days. Each currency
must have at least one in-scope billing record on every calendar day; missing
days return `422`, not assumed zero spend. This guard does not establish billing
completeness. Import explicit zero-cost records only when a source establishes
zero usage, not to conceal missing data.

For each currency, `daily-mean-v1` computes the full-precision daily average,
multiplies by 1-90 forecast days, and scales the scenario by the supplied
percentage (-100 to 500). Monetary projections round to cents; daily averages
display six decimal places. The forecast starts at `history_end`; it does not
automatically bridge a gap between stale billing and today's date.

Net credits and unallocated in-scope charges are included in the daily mean.
Live usage estimates are not added. There is no seasonality, capacity model,
backtested accuracy claim, or validated prediction interval. Responses preserve
the request, method, manifest version, daily history, and assumptions for
inspection; forecast runs are not yet persisted as immutable audit artifacts.

### Usage estimate contract

```json
{
  "event_id": "synthetic-request-1",
  "connection_id": "demo",
  "occurred_at": "2026-12-15T12:00:00Z",
  "model": "Synthetic text model",
  "input_tokens": 1000,
  "output_tokens": 200,
  "input_rate_per_million": "3.00",
  "output_rate_per_million": "15.00",
  "currency": "USD",
  "tags": {"application": "semoss", "environment": "production"}
}
```

Rates are caller-supplied illustrative prices per million tokens, not verified
provider rates. Each estimate is `(input * input_rate + output * output_rate) /
1000000`, rounded half-up to six decimal places. The rate snapshot, usage event,
and calculated estimate are persisted separately from billing.

An identical `(connection_id, event_id)` retry returns the stored estimate.
Changed content under the same ID returns `409`; this endpoint is not a
correction API. Use separate IDs for distinct billable attempts. Timezones are
required; date filtering uses UTC. Deployment tag filtering also applies to
usage summaries. Empty summaries mean no matching recorded events, not proven
zero provider spend.

This first metering contract supports only non-overlapping text input/output
tokens. Cache categories, audio, images, provisioned capacity, tools, actual
provider price resolution, and automatic SEMOSS instrumentation are not yet
supported. Unsupported fields are rejected rather than silently ignored.

### Managed pricing and local infrastructure

The normal API's pricing routes require the **operator bearer credential**.
Personal credentials cannot change or read pricing profiles. The management
page at `/pricing` belongs to the isolated demo, not the normal API factory.
No cloud SDK or additional cloud privilege is required.

Create a profile with `PUT /pricing/profiles/local?expected_version=0`,
after registering the referenced `demo` connection:

```json
{
  "name": "Local SEMOSS cost pool",
  "connection_id": "demo",
  "currency": "USD",
  "hosting": {
    "provider": "local",
    "location": "Illustrative server rack",
    "cpu_cores": 16,
    "memory_gib": 64,
    "gpu_count": 1,
    "monthly_operating_cost": "120.00",
    "monthly_hardware_amortization": "80.00"
  },
  "model_rates": [
    {"model": "Synthetic text model", "input_per_million": "3.00", "output_per_million": "15.00"}
  ],
  "change_note": "Illustrative assumptions, not measured or provider-verified prices"
}
```

For cloud hosting replace `hosting` with:

```json
{
  "provider": "aws",
  "scope_id": "synthetic-account-label",
  "region": "us-east-1",
  "billing_export": "approved-export-reference"
}
```

`provider` also accepts `azure` and `gcp`; `scope_id` describes an account,
subscription, or project. The optional export reference is a label, **never
fetched**. Provider selection is configuration only, not a live connection or
evidence of billing access. The actual billing adapter remains `fixture`.
Do not store credentials in these fields.

Profiles contain 1-50 distinct, case-sensitive model names. All monetary inputs
are nonnegative decimal strings, up to six fractional digits and `1000000`
per field. CPU and memory are positive integers; GPU count may be zero.
The profile currency applies to every rate and local cost input; changing
currency does not convert existing amounts. UI/report totals retain separate
currencies.

Preview with `POST /pricing/preview` using the same body. Local monthly budget
is **operations + hardware amortization**; cloud infrastructure budget is `null`
(unknown), not zero. Hardware amortization is the purchase cost divided by its
assumed useful life in months, supplied by the administrator. A preview includes
sample 1,000-input/200-output-token estimates per model.

Local infrastructure is one aggregate cost pool per profile, not resource
telemetry, a provider bill, or a per-person allocation. The budget does not
change billing history, its forecast, or personal usage. No infrastructure
allocation method is implemented yet. For self-hosted models whose cost is
already in that pool, enter explicit zero token rates, or treat token rates as
an alternative internal allocation view, **not an additional expense**.

Every changed save creates an immutable version with a server timestamp and
required change/source note. Updating requires `expected_version` equal to the
current version; concurrent/stale edits return `409`. An unchanged save with
the correct expected version returns the same version. A profile's connection
cannot change; create another profile for another connection.

To price an event centrally, send the usual usage metadata and tokens to
`POST /usage/priced`, replacing caller-supplied rates/currency with:

```json
{"profile_id": "local", "profile_version": 1}
```

`profile_version` is optional: omission selects the latest saved version at
ingestion. It does **not** select by `occurred_at`; backfills must explicitly pin
the appropriate historical version. There are no scheduled effective dates.
Missing models return `422`; unknown profiles/versions return `404`. Responses
include `price_basis: "managed_profile"` and `pricing_reference` alongside
the exact rates/currency embedded in the event. Retries of an unchanged event
return the original result even after pricing changes. Switching its profile,
explicit version, or usage content returns `409`. The legacy `/usage` endpoint
still accepts caller-supplied rate snapshots; summaries label mixed price bases.

This is a manual two-token-category catalog. It does not automatically discover
Bedrock models, normalize cache/batch/region tiers, or price database queries,
image/audio usage, provisioned throughput, or GPU seconds.

### Per-person attribution and access

The trusted operator/metering service may attach the following object to a
`POST /usage` event:

```json
{
  "attribution": {
    "actor_id": "bob",
    "application_id": "playground",
    "application_owner_id": "alice",
    "activity": "application_use"
  }
}
```

All four fields are required when attribution is supplied. `activity` supports
`development` and `application_use`. IDs are stable opaque identifiers, not
display names or email addresses. The existing event ID identifies one billable
attempt. Attribution is immutable with the event; retrying the same ID under a
different person returns `409`. Legacy events without attribution remain
unattributed, count in deployment totals, and are never guessed into a person.

Only the operator credential can ingest events and specify attribution or prices.
Personal credentials cannot submit events, alter manifests, read broad billing,
or query other users' histories. Their identity and grants come from a
server-configured mapping, not headers such as `X-Semoss-User`, URL parameters,
or event metadata. The personal endpoint returns `403` for ungranted deployments
and `401` for invalid credentials, with `Cache-Control: private, no-store`.
Ownership metadata recorded on an event does **not** grant access: owned-app
visibility is controlled by current server-side application grants.

The normal application factory defaults to no personal credentials. A POC
integrator can supply distinct secret tokens through a custom factory:

```python
import os

from semoss_cost.api import create_app
from semoss_cost.people import PersonalAccess


def create_with_people():
    return create_app(personal_tokens={
        os.environ["SEMOSS_COST_ALICE_TOKEN"]: PersonalAccess(
            person_id="alice",
            deployment_ids=["semoss"],
            owned_application_ids=["playground"],
        ),
        os.environ["SEMOSS_COST_BOB_TOKEN"]: PersonalAccess(
            person_id="bob",
            deployment_ids=["semoss"],
            owned_application_ids=["assistant"],
        ),
    })
```

This example reads separately provisioned environment secrets; the stock factory
does not automatically load those two variable names. Tokens must be at least
32 non-whitespace characters and must differ from the operator credential.
Use random generated secrets, not the synthetic labels in this document.
Personal clients send their own bearer token to the `/me/...` endpoint.
Cookie-based personal access is disabled in the normal factory; the isolated demo
explicitly opts in and generates fresh persona credentials on every restart.
Reload the demo or select a persona again after a restart.

The report has three non-additive views:

- `my_usage`: only requests triggered by the credential's person, including up
  to 20 of that person's recent in-scope events.
- `by_activity`: development/testing versus application use for those requests.
- `owned_applications`: aggregate counts and per-currency costs across users of
  authorized applications, without their per-request histories or actor IDs.

The deployment's tag rules and UTC date range apply to all three views. A
personal report's excluded count refers only to that person's excluded events,
not other people's activity. Owned-app permission grants must use globally stable
application IDs and are effective only within the person's granted deployments.

This measures **recorded text-model usage estimates**, not a person's complete
development bill. Shared compute, builds, storage, background jobs, and reconciled
provider charges are not allocated per person yet. Actual SEMOSS integration must
derive actor identity and application context from authenticated server-side
execution, synchronize grants from SEMOSS permissions, and replace the POC token
mapping with verified sessions or an approved identity provider.

### Import and correction contract

`(connection_id, record_id)` identifies a charge. An existing ID with changed
content replaces that charge, rather than adding another charge. A batch is
limited to 10,000 records and 10,000 explicit deletions.

```json
{"deleted_record_ids": ["compute-2026-12-01"]}
```

Known deletions can be retried without changing totals; deletion retries count as
`unchanged`. An unknown deletion rejects and rolls back the whole batch.
Reimporting a deleted ID restores it. Omitting a record from a batch does **not**
delete it. This is a change-batch API, not a complete export snapshot API.

Every successful import retains its validated normalized payload, result, and
timestamp in `imports`, even when the batch changes nothing. Failed imports
commit neither charges nor import metadata. Fixture provenance is normalized
JSON; preserving raw provider files and provider export versions belongs to
future live adapters.

### Attribution semantics

After the deployment tag filter, membership is an exact
`(connection_id, resource_id)` match or a component tag-selector match.
A resource cannot be explicitly assigned to two components within one manifest;
runtime tag overlaps are reported as ambiguous. Charges without a resource ID
can still match tags; otherwise they remain unmatched.

`attributed_total` is the deployment's directly matched cost.
`selected_connection_total` includes imported charges in the selected connections
for the requested dates **after applying `required_tags`**. With no required tags,
it retains its original all-connection meaning. `unmatched_connection_cost` is
the in-scope remainder, including ambiguous matches; it is not automatically a
component cost. Excluded records are counted separately, without monetary totals.
Per currency:

```text
selected_connection_total = attributed_total + unmatched_connection_cost
attributed_total = sum(component totals)
```

Each report includes its manifest version, required tags, excluded and ambiguous
record counts, in-scope provisional record count, latest
successful import time per connection, `synthetic: true`, and
`source_completeness: "unknown"`. A recent or empty import does not prove complete
billing coverage. No records means an empty currency list, not verified zero spend.

Manifest edits deliberately reattribute queried history using the **current**
manifest. Previous definitions are preserved, but historical/as-of report APIs
and effective-dated membership are not implemented. Multiple deployments can
reference the same resource; their reports must not be summed as disjoint costs.
The latest imported correction wins; there is no provider revision-order check.

## Validation

```bash
# The suite is meant to run with every extra installed (aws, azure, gcp); tests that need an
# extra skip without it, and mypy only sees the optional packages' types with it.
uv run --frozen --all-extras --group dev pytest -q
uv run --frozen ruff check src tests local
uv run --frozen ruff format --check src tests local
uv run --frozen --all-extras --group dev mypy src
```

Tests exercise validation and pure attribution without IO. API/storage integration
tests use isolated temporary databases and in-process HTTP, never cloud services.
They cover import retries, corrections, deletion retries, atomic rollback,
currency separation, decimal conservation, connection scoping, authentication,
manifest changes, and restart persistence. Tag tests cover exact all-tag scope,
connection-scoped selectors, ambiguity, same-component deduplication, exclusion
despite explicit resource membership, correction-driven selection changes,
paginated unsaved previews, legacy manifests, and the documented tagging fixture.

Pytest enforces at least 80% combined statement/branch coverage for the package.
There is no remote CI configured because this directory is not a Git repository.
The commands above are the intended future CI gates.

Connected tests also cover exact identities, permission revocation, stale-session
refusal, atomic metadata imports, cost snapshots, missing quantities, conservative
allocation, audit access, alert lifecycle, and forecasting without invented history.
Workspace tests also verify recorded/estimated separation, review scope and
restart persistence, commitment proration, budget windows and overruns, live
application revocation, default-off asset/API behavior, and configuration checks
without a fabricated security score.

Optional acceptance checks for **this prepared local test instance only**:

```bash
uv run --frozen python local/verify_instance.py
uv run --frozen python local/verify_rbac.py --create-fixture
uv run --frozen --with playwright python local/verify_browser.py
uv run --frozen --with playwright python local/verify_workspace.py
uv run --frozen --with playwright python local/verify_navigation.py --expected enabled
```

The API check creates one harmless `SELECT 1` query under each test identity and
syncs real metadata. On a fresh, empty control ledger, explicitly add
`--seed-validation-controls` once; it refuses to overwrite existing controls.
The browser check uses locally installed Google Chrome, reads credentials without
printing them, exercises management forms, creates/deletes a test report view,
and verifies reader isolation, narrow-screen layout, and session failure recovery.
It saves new versions of the illustrative controls. The RBAC check creates one
dedicated private `Cost RBAC Validation` application on its first explicitly
requested run; later runs reuse its ID from the private runtime directory.
It exercises native grant/edit/revoke and current-session access, then leaves
the test reader with read-only access. The browser check uses that same
application for its grant form checks. Neither check fabricates model activity
or database-to-application attribution. All checks require the
prepared account/engine files and assume the documented validation prices.
They are controlled local integration checks, not hermetic unit tests or cloud
billing validation. Playwright is optional and is not a runtime dependency.
The workspace check exercises Home-to-Secure navigation, per-tab filters,
keyboard chart drill-down, empty/unavailable costs, a deliberately injected HTTP
failure and recovery, mobile layout, and both roles. It creates a uniquely named
test commitment and review, checks reload persistence, then removes only its own
fixtures (restoring the prior review if present). Versioned audit history remains.
The navigation check requires the optional frontend overlay above. It signs in
through native SEMOSS, verifies the role-specific link, follows it, and signs into
the corresponding cost interface. After deploying a disabled runtime configuration,
run it with `--expected disabled` to verify both roles have no link and make no
requests to the cost service.

## Operational and integration boundaries

- Anyone holding the operator token can read and modify all connections and
  deployments. Separate personal tokens can read only their granted personal
  views. Those legacy routes are separate from native `/platform` authentication.
  Neither path implements production SSO or full deployment-aware multi-tenancy.
- Keep it bound to loopback. Before remote exposure, add TLS, request-size limits,
  rate limiting, credential management, and deployment-scoped authorization.
  OpenAPI documentation currently loads its UI assets from public CDNs.
- No CORS allowance is configured. The connected UI uses its own same-origin
  native-session backend, not a browser-visible operator token. The add-on has
  not been registered in SEMOSS's UI. Local instance setup enabled query tracking
  and created isolated test accounts and query activity; SEMOSS source is unchanged.
- SQLite is for a single-host prototype, not a horizontally scaled production
  deployment. Reports currently load the selected period's records into memory.
- No background collectors, automatic refresh, secrets backend, billing export
  setup, or cloud resources are created.
- Provider billing, native recorded model amounts, usage estimates, and shared
  allocations are separate views. Synthetic usage and the connected ledger are
  also separate. Do not sum overlapping representations of the same expense.

## Next increments

1. AWS export collector with version-aware snapshot replacement, sanitized
   fixtures, raw-file provenance, and a shared adapter contract test suite.
2. Scheduled collection, verified/effective-dated provider prices, CloudWatch
   utilization, and Bedrock invoice reconciliation.
3. Production SSO, deployment/application-owner permission integration,
   effective-dated membership, and independently reconcilable allocation inputs.
4. Longer observed history, workload-model calibration, validated forecast
   uncertainty, and additional provider adapters.

## Release notes

### Unified interface and workflow additions

Restyled every connected page, the sign-in screen and the synthetic demo into one
light theme. Home cards and findings open filtered Cost Explorer views, and Cost
Explorer gained model comparison (cost, latency, unanswered requests). Optimizations
gained an owner/evidence review lifecycle through `verified`, and budgets show a
state-colored progress bar. Optional administrator-session catch-up collection
(`SEMOSS_COST_AUTOSYNC_DAYS`, off by default) was added. Nothing here adds provider
billing, scheduled unattended collection or a savings claim. Visual checks used the
test fake of SEMOSS, not a live instance.

### Optional RBAC-separated interfaces

Added a default-off `SEMOSS_COST_ENABLED` gate, a native-admin console and a
separate personal itemization page. Administrators manage exact native
application/user grants; personal line items and AI reports honor current
application access before aggregation and pagination. Expiring grant edits fail
closed rather than extending access. Added an opt-in native sidebar link in the
release-matched frontend, a read-only local deployment overlay, and runtime
configuration generated from the same flag. Enabled/disabled native navigation
and both role-specific sign-in paths are covered by live browser acceptance.

### Connected local-instance cost controls

Added native SEMOSS sign-in, real model/query metadata collection, cost traces,
versioned rate snapshots, shared allocations with persisted audits, scoped
in-app budgets/alerts, workload forecasts, and native saved AI report views.
The connected UI is separate from the synthetic demo. Local acceptance checks
exercise both administrator and ordinary-user permissions; no provider billing
or production-readiness claim is implied.

### Per-person proof of concept

Added trusted actor/application/activity attribution, scoped personal-read
credentials, separate application-owner aggregates, and synthetic Alice/Bob
demo sessions. Legacy events remain unattributed; no shared infrastructure
allocation or real SEMOSS login integration is implied.

### Interactive forecasting and metering proof of concept

Added an isolated browser demo, pure daily-mean forecasts with spend scenarios,
immutable synthetic usage events with persisted rate snapshots, and separate
estimated-spend summaries. All cloud access remains optional and unimplemented.

### Tagging proof of concept

Added normalized billing tags, deployment scope filters, connection-scoped
component tag selectors, conflict-safe attribution, and paginated manifest
previews. Untagged legacy manifests keep their original behavior.

### 0.1.0

Initial fixture-backed API, persistent ledger, explicit component membership,
currency-separated cost reports, and focused validation tests.
