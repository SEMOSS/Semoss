# App regression testing

Deploy `feat/app-regression-test-v2-testtb` from **Semoss**, **semoss-ui** and **Monolith**
together. Build/deploy sources, restart the backend and refresh the UI; pulling Git alone
does not update the running installation. Provision the Chromium revision matching the
backend Playwright dependency under the SEMOSS service account. No CI changes or manual
skill/toolbox upload is required.

The shipped `platform__app-regression-testing` project is a system skill, and
`platform__app-tests` is its system MCP toolbox. They are required runtime resources,
not sample apps. Agent-facing instructions live in the shipped
[SKILL.md](../project/platform__app-regression-testing/app_root/version/assets/public/SKILL.md).
The Test files and Test Configuration panels are collapsible; **Add test** starts recording
or uploads declarative test JSON. Test Configuration groups the optional H2 fixture and,
when permitted by the server, browser presentation settings.

## Try it

1. Publish an editable CODE app with unique `data-testid` attributes on the controls and
   results being tested. Open its normal App preview and the **Testing** tab next to Files
   and version control.
2. Click **+** → **Record workflow**. Perform the workflow inside the app iframe, including
   ordinary links, forms or SPA route changes between pages within that same app portal.
3. Click **Add check**, then select the app element whose text, value, checked state or visibility should be checked.
   The selection is recorded without activating that element. Stop recording.
4. Save with a name and a meaningful **description** explaining the workflow and expected
   result. A recording without an outcome check is not verified coverage.
5. Under **Test files**, click a filename to view its JSON.
   Use **Edit** for a form with test name, description, start page and individual steps,
   or **Delete** to confirm removal. Each step shows fields for its selected action,
   optional expected-page wait and nested iframe selectors. Steps can be added, removed
   and reordered. A description and at least one valid step are required. Recording id,
   version and last-edit timestamp are not editable; the backend updates the timestamp
   when saving. Failed writes keep the form open with its draft. View still shows the
   complete read-only JSON, and normal Files supports editing the underlying file.
   Definitions live at `app_root/version/assets/app-tests/tests/<id>.json`, visible
   through normal **Files** as `app-tests/tests`. Existing tests migrate from
   `app_root/app-tests/recordings` and `app_root/version/assets/app-tests/recordings` on first
   use; differing same-id copies stop migration rather than overwrite either file. Reports remain private at `app_root/app-tests/reports`.
   Legacy version-1 recordings missing descriptions receive generated descriptions when
   listed; review those descriptions for business accuracy. After edits through normal
   Files or chat, use **Refresh tests** in the Test files header.
6. Click **Run test** on the relevant file row, **Run all** beside **Refresh tests** for
   the whole saved suite, or ask the app's chat to run relevant saved tests. Polling and the
   report distinguish passes, assertion failures, missing targets, skipped workflows and runner
   errors. The **+** menu adds tests; replay actions live on file rows and in the list toolbar.
   The row play icon runs that file once. The UI defaults to a background headless browser.
   The API still supports an explicit repeat count when a caller needs a stability check.

Normal-mode recording/replay performs real app actions using the app's normal connections.
The initiating authenticated session is supplied to normal playback; a fresh browser context
does not reset server-side data. With an enabled H2 fixture, use the isolated preview described
below to record and replay against synthetic test data. Legacy experimental database-profile
recordings are rejected rather than silently using normal connections.

## Run history

Each accepted real run writes one compact JSON file at
`app_root/version/assets/app-tests/test-runs/<run-id>.json`. The backend records queued/running
state and updates results as selected tests finish, including runs started from chat when the
Testing tab is closed. Existing test UUIDs link results to definitions across edits/renames.
History starts with this feature; older private reports are not automatically imported.

The test-file table shows **Last run** and **Result**; detailed step counts remain in History. Click **History**
on a file to page through its runs, then **View result** for that test's counts, timestamps,
duration, failed step, classification and SHA-256 definition hash. Refresh tests refreshes
history too. The tab refreshes on initialization, explicit Refresh tests, saving/importing a test and local
run transitions. It polls a known active run, rather than refreshing idle definitions/history
on a timer or window focus. Definitions are not fetched merely to view history. A test's hash identifies the test content that ran, not the app source revision.

Step totals, attempted steps and successfully completed steps are separate. For example,
failure on step 6 of 8 normally means 6 attempted and 5 completed. Action-only tests remain
SKIPPED/NO_ASSERTIONS. Explicit repeated runs retain individual attempt summaries and aggregate
counts; the UI still defaults to one replay. Runner startup failures retain each selected
UUID with ERROR and zero executed steps.

The latest **100 finished runs per app**, plus active runs, are retained. Pending work without
a final result becomes INTERRUPTED on reads after its fixed execution deadline plus a
120-second shutdown/persistence allowance. Reads do not overwrite the unfinished file, so a
late worker's final result cannot be overwritten by a history viewer. History survives browser
reloads and backend restarts. It contains no screenshots, selectors, step values or captured
expected/actual page text. Detailed reports stay outside assets, private to the initiating
caller; their existing retention and caller-owned live-result API are unchanged.

`ListAppTestRuns(project, recordingId?, offset?, limit?)` returns paginated summaries and latest
results for current test files; an explicit recording UUID can also find retained results for
a deleted test. `GetAppTestRunHistory(project, runId, recordingId?)` reads one compact run/result.
Both require app edit access. The shipped toolbox/skill expose these tools. In clusters,
individual history files are copied to project storage; reads synchronize the history folder.
Initial local persistence failure prevents browser startup. Later local failures surface a history warning.
Cloud replication/retention failures preserve local results and report a separate warning;
cloud refresh protects terminal local results from stale unfinished replicas. Assets history is editable project data, not a tamper-proof audit log.

To check persistence: run a saved test, open its History, reload the editor and reopen History;
then ask chat to run that UUID and confirm it appears as another run. A Run all entry should
appear under each selected file. Edit/rename a definition and confirm its earlier entries
remain linked to the same UUID.

## Multiple pages

The recorder remains attached to the normal iframe and reattaches to a new document after
full navigation. Each action captures an optional app-relative `pagePath`, including query
and hash components. Before replaying that action, Playwright waits for the expected page
URL, preventing an element with the same selector on another page from being clicked early.
This also works for SPA routes that change without replacing the document.

Agent-authored tests can use explicit `NAVIGATE` steps and `pagePath` to synchronize page
boundaries. For example:

```json
{
  "name": "Orders detail",
  "description": "Open Orders, select an order, and verify its detail heading.",
  "startPath": "",
  "steps": [
    {"type":"CLICK","selector":"[data-testid=\"orders-link\"]","pagePath":""},
    {"type":"CLICK","selector":"[data-testid=\"first-order\"]","pagePath":"orders.html"},
    {"type":"ASSERT_TEXT","selector":"[data-testid=\"heading\"]","text":"Order details","exact":true,"pagePath":"details.html"}
  ]
}
```

Legacy recordings without `pagePath` still replay using their existing actions/assertions.
Normal published portals depend on the app/server serving their deep links. The isolated
preview supports extensionless SPA fallback to index.html; a BrowserRouter app must use
the portal base path (the pathname of document.baseURI). Missing JS/CSS assets remain errors. Cross-origin pages, navigation into another app, independent popup/tab flows and
browser-history navigation without a recorded reproducible trigger are outside the supported
recording flow. Same-origin nested iframe actions retain their frame selectors and top-level
page route. The iframe must be accessible to the SEMOSS UI for manual recording.

## Platform integration

App-scoped test and history reactors require explicit app targets, authorize editing where applicable,
store declarative JSON in non-public app assets (outside `assets/public`), and run bounded Playwright replays (headless by default). The initiating authenticated session is passed to a fresh browser context; no login
credentials are saved in test definitions. Each replay starts with fresh browser state, which
does not reset server-side data. The App Builder gets the shipped testing skill/toolbox via
normal system-project registration.


## Test discovery and selection

Deploy the updated backend, system toolbox/skill and UI together. The list contract is
now a summary, so older clients expecting steps in list responses must be updated.
`ListAppTestRecordings(project)` returns `{target, recordings: [{id, name, description}]}`.
`GetAppTestRecording(project, recordingId)` returns `{target, recording}` for exactly one UUID.
The Testing tab lists summaries, then loads the individual definition for View/Edit;
Delete needs no definition read. Errors leave the dialog recoverable, and it never shows
an empty editable file while a read is loading or has failed.

Run relevant recordings directly, without reading their bodies into chat first:

```text
RunAppTests(project=["<current app id>"], recordingIds=["<test UUID>"]);
RunAppTests(project=["<current app id>"], recordingIds=["<first UUID>", "<second UUID>"]);
RunAppTests(project=["<current app id>"], all=[true]);
RunAppTests(project=["<current app id>"], suite=["__platform_smoke__"]);
```

Choose exactly one of `recordingIds`, `suite`, or `all=true`. Missing/ambiguous selection
is rejected; `pages` alone is not a selection. The existing `suite` parameter remains a
single-UUID alias or the reserved smoke check; names are no longer accepted. Optional
`pages` filters exact recording names/start paths inside the explicit selection. Selected
UUIDs are loaded directly, so an invalid unrelated file does not block a targeted run.
An explicitly selected missing/invalid UUID fails without falling back to other tests.
Only `all=true` reads the complete saved suite for execution.

The system skill tells chat to discover summaries, select relevant tests, and read bodies
individually only when necessary. It discourages bulk reads through generic file tools.
Full runs are reserved for full-regression requests or justified broad shared changes;
unrelated successes do not establish coverage for a requested behavior. Project edit
access is still enforced. The project argument is explicit; this change does not add a
trusted server binding between a chat and its currently open app.


## Upload a test

Use **+** → **Upload test** to select one declarative test JSON file (non-empty, at most
256 KB). It can be an exported definition or a draft with `name`, a nonblank `description`
and 1–300 supported `steps`; omitted `startPath` defaults to app home. Version, if present,
must be 1. The platform assigns a fresh UUID and timestamp, so importing never replaces
an existing test just because the file contains the same id. Backend validation and edit
permissions apply. Unsupported fields, invalid JSON and failed writes display an error;
the import is not reported as successful. JavaScript/Playwright scripts are not supported.

The per-file Run test action passes exactly that UUID without reading its definition.
Run all explicitly sends `all=true` for the current app and is disabled for an empty list
or while recording, saving or running. Each test runs once. The page-visibility button was removed from Testing; the explicit platform smoke suite remains an API tool option.

## Hardened authoring and playback

The shipped Save tool exposes a nested recording JSON schema matching backend validation.
Validation identifies the step/field, allowed types, UUID requirements and nested-iframe semantics.
Discovery includes `invalid: [{file, code, reason}]` without hiding valid test summaries.
Explicit runs of valid UUIDs work independently; full-suite selection rejects invalid definitions
rather than claiming full coverage. The UI shows malformed files separately and confirms deletion.

Add check uses `ASSERT_VALUE` for single-select/input/textarea controls and `ASSERT_CHECKED`
for checkbox/radio controls. Reading all option labels is not a selected-value assertion.
The form editor supports these plus `ASSERT_COUNT`, `ASSERT_HIDDEN`, `ASSERT_ABSENT`,
`ASSERT_URL`, bounded `WAIT_FOR` and native DOM `DRAG` with a destination selector.
Native drag recording does not cover every custom pointer/canvas drag implementation.
Live results retain failed steps, safe route details, counts and test-ID hints; compact history
still excludes captured text/values/selectors. Ambiguous or malformed selectors are test failures,
not generic environment failures; no first-match fallback is used.

Routes default to `EXACT`. Optional recording `routeMatch: "PORTAL_ROOT"` aliases only the
portal directory and index.html plus empty/#/#/ root fragments; query parameters remain exact.
Use it only when those URLs represent the same app page. Full-page and hash navigation retain
the same app boundary and per-step route barriers. Each step's optional timeoutMs is bounded
100–30000 ms and includes its route barrier; the overall run deadline still applies.

Optional `useVariables: true` expands runId/testId/attemptId/uniqueId templates within step
strings; uniqueId differs per replay and is shared with that attempt's cleanupSteps. Up to
50 cleanup steps execute best effort with the remaining time, even after a main failure.
Cleanup results are separate; cleanup failure prevents an otherwise passing outcome. This
is not a database reset or rollback. Same-app runs are serialized by rejection on one backend
node, not by a cluster-wide lock. Browser freshness does not isolate persistent data.


## Isolated test database

This initial version adds an optional H2 fixture to existing app regression testing. Configure it in the Testing tab; no JVM properties, approval files, new database IDs in app code, or CI changes are required.

### Configure and try an H2 fixture

1. Build the app into `assets/portals/index.html`, with relative asset paths. Bundle dependencies, or use the platform-provided core SDK import map. Normal tests still use the published portal; isolated tests snapshot the current built portal files.
2. Open **Testing > Test Configuration > Test database**. Enable **Use Isolated H2 for Tests** and enter the H2 engine ID already used by the app, schema SQL and optional synthetic seed SQL. You need app edit and source engine view access. The source engine is checked through security metadata; no source rows are copied or changed.
3. Click **Save Test Database**. The server validates schema/seed by constructing and disposing a temporary database before saving settings.
4. Click **Open Test Preview**. The same app iframe now uses a disposable database. Record actions and checks normally. **Reset Test Preview** starts again from the seed without loading the normal app in between; **Return to Normal App** closes the preview and restores the original app.
5. Run a selected test, Run All, or ask the app agent to run relevant saved tests. Enabled fixtures are used automatically. Each test and repeated attempt gets a fresh database; changes made during manual recording are not replay prerequisites.
6. Confirm the result says **Isolated H2**. Results and counts use the normal persisted history under `assets/app-tests/test-runs/`.

Example fixture (adapt table/column names to the app):

```sql
-- Schema SQL
CREATE TABLE TASKS (ID VARCHAR(40) PRIMARY KEY, TITLE VARCHAR(200), LANE VARCHAR(40));
```

```sql
-- Synthetic seed SQL: one INSERT per row
INSERT INTO TASKS (ID, TITLE, LANE) VALUES ('t1', 'Test task', 'Ready');
INSERT INTO TASKS (ID, TITLE, LANE) VALUES ('t2', 'Another test task', 'Backlog');
```

The schema must reproduce the tables the app needs. This release does not extract or clone a source database automatically. The agent can prepare the fixture through `ManageAppTestDatabase` using the app's known schema and expected test data.

## Implementation

```mermaid
flowchart TD
    Settings[Testing tab / ManageAppTestDatabase] --> Fixture[assets/app-tests/database.json]
    Fixture --> Start[Create temporary H2 + load schema and seed]
    Portal[Snapshot built assets/portals] --> Preview[Test preview in app iframe or background Playwright]
    Start --> Preview
    Preview --> Scoped[Restricted SDK / Pixel context]
    Scoped -->|Original engine ID matches configured ID| TestDB[(Disposable H2)]
    Scoped -->|Other engine / unsupported operation| Deny[Explicit error]
    Preview --> History[Normal test results and persisted history]
    Normal[Normal app portal] --> RealDB[(Original database)]
```

- `AppTestEnvironment` owns fixture validation, immutable portal snapshots, expiring preview capabilities and H2 cleanup. Settings contain no runtime passwords or connection URLs.
- `AppTestPreviewServlet` serves manual previews and their restricted SDK endpoint. SDK imports use the same public URL as ordinary published portals. The servlet does not inspect frontend deployment directories, copy SDK files or cache their availability at startup. Its capability authorizes only that preview, never normal SEMOSS APIs. It requires the matching backend-core build but no new server properties.
- The preview injects SDK environment/bootstrap code at runtime; app files remain unchanged. `AppTestStaticAssets` permits selected GET resources under the existing frontend’s `libs/`, `packages/` and `assets/` URL paths on the same platform origin. Ordinary backend URLs, cross-origin resources, static-path writes and WebSockets remain blocked. The browser policy and runtime SDK request guard apply to manual previews too.
- Background playback intercepts all browser requests on the existing application origin. Portal files and supported SDK/SQL responses are fulfilled locally. Approved public assets are fetched through fresh request contexts with no user cookies/credentials, no redirect following, expected content-type checks and bounded size/time. Response cookies are not passed to the browser or the next download. Manual preview static resources follow normal browser behavior; its API still requires the scoped capability.
- `RegressionPixelAccess` parses supported requests and invokes the real Pixel interpreter. A scoped `SqlQueryReactor` hook uses the private JDBC connection before normal engine lookup. Other reactors are never dispatched from this endpoint.
- The H2 connection has a generated non-admin CRUD identity. The source engine ID acts as a permitted alias; no new managed engine is registered in the database catalog.
- Background playback uses the existing runner and history writer. Results include fixture and frozen built-portal/public-settings hashes, rather than claiming a Git commit was tested. Platform SDK/static resources are live deployment resources and are not covered by the portal hash.
- Manual previews expire after thirty minutes and are closed on Return/unmount; replay databases close after each attempt. A periodic cleanup task removes expired active previews.

## Initial limits

- Supported apps are trusted static builds using literal `SqlQuery` calls to one configured H2 database. Runtime SQL supports single-table SELECT/DISTINCT, aliases, ordinary double-quoted identifiers, PUBLIC schema qualification, comparisons, AND/OR/NOT, parentheses, IN, LIKE, BETWEEN and IS NULL. It supports GROUP BY/HAVING with COUNT/SUM/AVG/MIN/MAX, ORDER BY, LIMIT/OFFSET and OFFSET/FETCH pagination. INSERT accepts literal rows; UPDATE/DELETE require WHERE. Joins, subqueries, other functions, Python, custom backend reactors and external integrations remain unsupported and never fall back to the real engine. The grammar consumes the entire SQL statement; appended statements and unrecognized clauses are rejected.
- SQL results are capped at 100 rows and statements at five seconds. Schema supports basic table/index definitions; seed data uses literal INSERTs. Empty seed data is allowed.
- SDK configuration supplies a synthetic preview-local NATIVE identity, safe metadata defaults and no real account privileges or credentials. Init/LoadApp accept equivalent whitespace and current-app project arguments; SDK DropInsight is acknowledged locally. SqlQuery and read-only GetAppAssets accept scalar or single-value-list arguments. Public JSON settings are snapshotted without loading ordinary app reactors. Settings writes are blocked. This is not a complete replacement for every SEMOSS SDK/session API or a hostile-code sandbox.
- The platform-generated core SDK import map uses `ProjectPortalsHelper.resolveSdkEntryUrl()`, exactly as normal publishing does. A plain HTML portal without an import map receives the same mapping. Relative SDK chunks load from that public directory. Custom first-party mappings must stay within the permitted static paths/types; CDN/cross-origin mappings remain unavailable. The backend must be able to reach the existing application/SDK URL, and public assets must be served without a sign-in redirect. There is no IntelliJ/sibling-webapp filesystem assumption or new SDK path setting. Missing files, wrong content types and redirects produce explicit static-asset diagnostics.
- Multi-page HTML and hash routes work. Extensionless SPA routes fall back to index.html; React BrowserRouter must use the portal base path (the pathname of `document.baseURI`). Missing `.js`/`.css` assets remain errors. Popups and cross-origin frames are outside recorder scope.
- Manual preview state is node-local: use a single worker or existing sticky routing. Restart revokes capabilities; interrupted execution history remains detectable. Crash-proof removal of abandoned temporary files and distributed preview routing are deferred.
- Saving a disabled configuration restores ordinary testing behavior, which can change the app's real data. The UI identifies the mode; recording with an enabled fixture requires opening its test preview first.

Deploy the matching Semoss, semoss-ui and Monolith branches and the Chromium revision already required by app regression testing. No CI/CD or JVM configuration changes are introduced.

## Failure diagnostics

The first blocking event becomes the human-readable reason shown by the existing Testing UI and chat tools. Results and compact history also retain up to ten structured diagnostics: phase (STARTUP/WORKFLOW/CLEANUP), kind, code, method, sanitized path/resource type, Pixel operation and redacted SQL shape and SQL state when available. A startup failure with zero attempted actions is not assigned a failed workflow step. Missing assets, failed public static requests, blocked static redirects, blocked endpoints/CSP and SQL execution errors have separate codes; unsupported SQL and engine mappings retain the existing compatibility classification with a specific diagnostic code.

Paths omit preview capabilities, URL credentials/query/fragment values and long opaque IDs. SQL shapes omit identifiers and literal values; raw request bodies, authentication headers and raw driver errors are not retained. The first event is preserved when later failures cascade. Manual previews use the same SDK error envelope; their authenticated capability endpoint `GET api/test-diagnostics` exposes the bounded server-side diagnostics. Client-side policy violations are retained in the preview document and collected during background replay.

## Optional headed playback

Headless is always the default. **Show browser window** and **Keep final window open for up to 60 seconds** are hidden unless the instance explicitly sets `APP_TEST_ALLOW_HEADED` to `true` in `RDF_Map.prop` (missing, false or invalid values disable headed playback). Both apply to individual tests and Run All; the smoke tool remains available separately. Chromium opens on the backend machine desktop; for a laptop deployment this is a separate local window. No new JVM setting is required, but the backend needs a graphical session and the full Playwright Chromium browser installation. Remote users will not see a server desktop window.

To enable the controls on a backend desktop, add this property using the file's usual whitespace-separated format, reload the backend configuration (normally by restarting it), and refresh the UI:

```properties
APP_TEST_ALLOW_HEADED true
```

The existing server configuration endpoint exposes only `appTestAllowHeaded`, not the RDF settings themselves. UI requests stay headless unless this boolean is explicitly true. The backend also rejects headed arguments when disabled, so chat/tools cannot bypass the setting. Enabling it permits headed playback; it does not select headed mode by default or provide remote browser streaming.

The corresponding tool arguments are `headless=false` and optionally `keepOpen=true`. Headless is the default and cannot be combined with keepOpen. Only the final attempt of the final selected test is retained. Results and test duration are finalized before inspection; the run's live `browserOpen`/`browserClosesAt` indicate the bounded inspection period. Close the window to finish inspection sooner. A second run for the app waits until inspection closes. Cleanup steps still execute before inspection, so the displayed state may reflect cleanup. Interacting afterwards does not rerun assertions or change the published result. Normal-mode interactions can still affect real app data; isolated H2 interactions remain private. All temporary resources close at the end of inspection.

## Automatic tested app chat changes

App chat uses tested branches automatically, with `master` as the default base. There is no enable toggle or editable branch/build configuration in Testing; legacy disabled values no longer bypass the workflow. Start from a clean, committed app on its base branch. The coordinator discovers an existing build script in `assets` or `assets/client` and uses the project's declared package manager or lockfile (npm when neither selects pnpm/yarn). Install dependencies in the candidate via chat when needed. Builds are capped at two minutes; plain HTML needs no build. Advanced `baseBranch`/`buildCommand` overrides remain available through `ManageAppTestChanges(action="save")`; tested branches cannot be disabled.

A SEMOSS agent turn creates a private local clone/branch under `app_root/app-tests/changes/<change-id>/app_root/version`, before config/skill staging. The normal checkout and published app remain unchanged during editing and testing. File/asset/Git tools are routed by a server-owned scoped context, including parallel tool threads; publication is deferred. The normal agent commit hook yields to the coordinator. Candidate source changes are committed before building, so build failures remain available. Built portal/public JSON and test/fixture inputs are included in the tested commit even when generated outputs are ignored by the app.

The coordinator pins baseline test definitions, runs all candidate workflows against a frozen preview using the existing H2 fixture when enabled, and checks exact commit/build/definition/fixture evidence. Without a fixture, the restricted preview accepts no database aliases. A successful test must contain assertions and complete all workflow steps; skips, errors, missing tests and smoke-only results cannot authorize merging. Before a fast-forward-only merge it rechecks the candidate, base commit and clean working tree. No force checkout, conflict deletion or GitHub push occurs. The merged portal is marked for normal republishing. Cleanup steps run as usual.

The read-only **App changes** section shows status, branch, commit and test-run ID, with refresh/build-log/abandon actions; the actual gate outcome is appended to chat. Failed candidates remain private and resume for the same owner on the next turn. Owner-only build logs are bounded to 64 KB. Abandoning a stopped/failed change retains its branch/files and starts a new candidate next time. Completed private checkouts are removed; commit refs, metadata and build logs remain. Existing normal app test history stays in place; failed candidate evidence is private to its change. Successful merged runs are also published in normal app test history with their candidate commit; detailed evidence stays in the normal owner-only report folder. Compact candidate results persist outside the checkout, and ManageAppTestChanges(action="testResult") reads the last completed candidate run even after cleanup/restart; it may predate current edits and never authorizes a merge.

Initial scope: one active change per app on one SEMOSS server, the built-in SEMOSS harness and a single repository without symlinks/submodules, using the native file/build tools. Unknown external MCP tools and approval-required tools are denied inside a candidate; approvals are never bypassed. Legacy default MCP file providers are not candidate-aware in this version. The existing strict script source policy also blocks shell builds when enabled. A new app must have an initial commit. External harnesses, nested asset repositories, concurrent/distributed editing, arbitrary backend/Python test execution and automatic conflict rebasing are unsupported. This is coordination for trusted app coding, not a hostile-code sandbox. Settings and metadata live outside versioned/published assets. No new JVM properties or CI changes are required.

After MERGED, refresh the app preview and test file list to see the new build/tests. If a baseline expectation legitimately needs changing, preserve the failed candidate for review rather than weakening that expectation to pass the automatic gate.

The coordinator waits for a diagnostic test or retained headed window to finish before its final gate (WAITING_FOR_TESTS). Close a diagnostic window to continue sooner. Candidate-only diagnostic history is archived before successful checkout cleanup; it is not mislabeled as a run of the normal app.
