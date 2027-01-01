---
name: exports
description: Use when writing code in an app that generates downloadable documents or files - PDF reports, Word documents, Excel/CSV exports of query results - or that sends email, or that schedules a recurring job (nightly refresh, weekly emailed digest). Covers ToPdf(), ToDocx(), ToExcel(), ToCsv(), ToTsv(), ToTxt(), TableToXLSX(), PdfToImage(), EncryptPdf(), SendEmail(), and the scheduler pixels (ScheduleJob, ListAllJobs, ExecuteScheduledJob, PauseJobTrigger, ResumeJobTrigger, RemoveJobFromDB, SchedulerHistory) via @semoss/sdk's runPixel. Do not use for handing an existing file to the user (DownloadAsset, see app-bootstrap) or for saving files durably (see app-data).
---

# Exports, email, and scheduled jobs

Three capabilities that compose into the classic "generate a report, email it, every Monday" feature. All via `runPixel` from `@semoss/sdk`.

## The download-key pattern

Every document generator below returns a **download key** (`pixelReturn[0].output`, operationType includes `FILE_DOWNLOAD`). Turning that into a browser download is the same two-step flow app-bootstrap documents for `DownloadAsset`:

```typescript
import { runPixel, Env } from "@semoss/sdk";

const gen = await runPixel(`ToPdf(html=["<encode>${html}</encode>"], fileName=["report"]);`, insightId);
const fileKey = gen.pixelReturn[0].output as string;

// trigger the browser download
window.open(`${Env.MODULE}/api/engine/downloadFile?insightId=${insightId}&fileKey=${encodeURIComponent(fileKey)}`, "_blank");
```

The key is minted per insight and is not a stable/shareable URL - generate fresh per request.

## Documents from HTML or markdown

**`ToPdf`** - accepts `html` OR `markdown` (or `filePath`/`url` as the source), plus:

- `mustache=[true]` + `mustacheVars=[{...}]` - server-side templating: write the report once, fill in data per run
- `pdfPageNumbers=[true]`, `pdfPageNumbersIgnoreFirst`, `pdfStartPageNumbers` - pagination
- `pdfSignatureBlock=[true]`, `pdfSignatureLabel` - signature fields
- `fileName` - output name (key is still returned)

**`ToDocx`** - same core inputs (`html`/`markdown`/`filePath`/`url`, `mustache`, `mustacheVars`, `fileName`); produces a real .docx with tables, styling, and images.

```typescript
const pdf = await runPixel(
  `ToPdf(markdown=["<encode># Invoice {{number}}\n\n| Item | Cost |\n|---|---|\n{{#lines}}| {{item}} | {{cost}} |\n{{/lines}}</encode>"], mustache=[true], mustacheVars=[${JSON.stringify({ number: "1042", lines })}], pdfPageNumbers=[true], fileName=["invoice-1042"]);`,
  insightId,
);
```

Utilities: `PdfToImage(filePath, space)` rasterizes PDF pages to images; `EncryptPdf(filePath, password, allowPrint, allowCopy, allowModify, readOnly)` password-protects an existing PDF.

## Tabular exports from query results

The flat-file exporters consume the **task** produced by the previous step in a pipe chain:

```typescript
// query -> csv in one chain; returns the download key
const csv = await runPixel(
  `SqlQuery(database="${DATABASE_ID}", query="<encode>${sql}</encode>") | ToCsv(fileName=["export"]);`,
  insightId,
);
```

- `ToCsv` / `ToTsv` / `ToXml` - `task`, `fileName`, `filePath`, `appendTimestamp`
- `ToTxt` - adds `delimiter` for custom-delimited output
- `ToExcel` - `task`, `fileName`, `password` (optional password-protected .xlsx)
- `TableToXLSX` - `sheet`, `html`: renders an HTML `<table>` (styles included) into a styled sheet; returns a file location rather than a download key
- Frame data exports the same way: `Frame(frame=["f"]) | QueryAll() | ToCsv(fileName=["export"]);`

These exporters write into the insight space (they have no `space` argument). To keep a generated file durably, follow up with `SaveAppAssets`/`SaveAppAssetsBase64` (see app-data).

## Email

```typescript
await runPixel(
  `SendEmail(to=["person@example.com"], subject=["Weekly digest"], message=["<encode>${html}</encode>"], html=[true], attachments=["report.pdf"]);`,
  insightId,
);
// -> pixelReturn[0].output === true on success
```

- Recipients: `to`, `cc`, `bcc` (at least one required). `from` falls back to the server's configured SMTP sender; `smtpHost`/`smtpPort`/`username`/`password` are only needed to override server config.
- `html=[true]` sends an HTML body; `mustache=[true]` + `mustacheVars` template the message.
- `attachments` are file paths relative to the insight folder, so a `ToPdf` output in the same insight can be attached by name. To attach a file of a project or of the user, copy it into the insight first with `CopyAppAssetsToInsight` or `CopyUserAssetsToInsight`.
- The message body can also come from a file: `filePath` + `space` instead of `message`. `space` is only for this file.

Email depends on the server having SMTP configured - surface the pixel error to the user rather than assuming delivery.

## Scheduled recurring jobs

A scheduled job runs a **pixel recipe** on a Quartz cron schedule, server-side, no browser needed. The caller must be a project editor (or admin); scheduling may be disabled on some installs (the pixel errors if so).

```typescript
// every Monday 08:00 in the server default tz: refresh + email
const job = await runPixel(
  `ScheduleJob(jobName=["weekly-digest"], jobGroup=["${APP_ID}"], cronExpression=["0 0 8 ? * MON"], recipe=["<encode>SqlQuery(database="${DATABASE_ID}", query="...") | ToCsv(fileName=["digest"]); SendEmail(to=["team@example.com"], subject=["Digest"], message=["attached"], attachments=["digest.csv"]);</encode>"], triggerOnLoad=[false]);`,
  insightId,
);
// -> MAP with the job config including the server-generated jobId
```

Essentials:

- `jobGroup` **is the project id** - it scopes both permission checks and listing.
- The recipe is plain pixel inside the `<encode>` block: write its quotes as they are, since the block keeps its text exactly as written. The job stores and runs that text as it is, so nothing in it needs escaping.
- `cronExpression` is Quartz syntax (6-7 fields, `?` for the unused day field); `cronTz` overrides the timezone.
- `triggerNow=[true]` fires immediately in addition to scheduling; `triggerOnLoad=[true]` also runs it each time the platform starts, and only an admin can turn it on.
- `overlap` sets what a job does when a run is due while its last run is still going: `WAIT` (the default) runs it as soon as that run ends, `SKIP` drops a run that would start more than a minute late and keeps the schedule's times, and `ALLOW` starts it alongside. With `WAIT` and `SKIP` the job runs one at a time across every server, and a long run is followed by at most one catch-up run. The run times a `SKIP` job drops are kept in `SchedulerHistory` as a `SKIPPED` row.
- `maxWaitMinutes` gives a `WAIT` job a wait limit: the most minutes (1 to 10080) a scheduled run waits past its time for the last run to end. A run that would start later is skipped; when several run times pass while the job waits, the newest runs if it is within the limit and the older ones are skipped. Skipped times are kept in `SchedulerHistory` as a `SKIPPED` row. `0` or leaving it out means no limit, and a job with another `overlap` refuses a limit. Runs asked for and startup runs always run.
- `recipeParameters` supplies parameter values when the recipe is parameterized; `jobTags` labels jobs for filtering.

Managing jobs:

| Pixel | Params | Purpose |
| --- | --- | --- |
| `ListAllJobs` | `project`, `username` + `userType`, `jobTags` (all optional) | Job configs keyed by `jobGroup.jobId`: a project's jobs, the jobs of the login `username` (a user id) and `userType` (its login type, such as `NATIVE`; left out, the id matches under any login type) own, or both, with `lastRunAt`/`nextRunAt` as ISO instants, the job's `overlap` and `maxWaitMinutes` (null for no limit), and `triggerOnLoad` (whether it also runs each time the platform starts). `nextRunAt` is given while the schedule runs. A job's `jobGroup` is the id of the project it runs for, and `jobGroupName` is that project's name. A job that has run gives `lastRunResult` (`SUCCESS`, `FAILED` or `ENDPOINT_ERROR`), `lastRunDurationMs` and, when it did not succeed, `lastRunError`; a job with a run going gives `runningSince`; `triggerState` is its schedule's state (`PAUSED`, `ERROR`, ...) |
| `EditScheduledJob` | `jobId` + every ScheduleJob param (+ `curJobGroup`, the group it is in now, when `jobGroup` moves it) | Update a job; a paused job stays paused, and a job keeps its `cronTz`, `recipeParameters`, `overlap`, `maxWaitMinutes` and `triggerOnLoad` when the call leaves them out (an empty `recipeParameters` clears them, `maxWaitMinutes=[0]` clears the limit, and a job saved with an `overlap` other than `WAIT` has none); a call that leaves `jobTags` out leaves the job with none |
| `ExecuteScheduledJob` | `jobId`, `jobGroup` | Fire on demand; the run's history names the user who asked for it |
| `PauseJobTrigger` / `ResumeJobTrigger` | `jobId`, `jobGroup` | Suspend / resume |
| `RemoveJobFromDB` | `jobId`, `jobGroup` (parallel lists ok) | Delete: returns `success` and `failed` job ids. A job leaves the scheduler before its saved config goes, so a job reported `failed` is still listed; a run already going finishes, and the job's run history stays |
| `SchedulerHistory` | `limit`, `offset`, `filters`, `jobTags` | Run log, newest first. Per run: `EXECUTION_START`/`EXECUTION_END`, `EXECUTION_DELTA` (ms), `EXECUTION_RESULT` (`SUCCESS`, `FAILED`, `ENDPOINT_ERROR` or `SKIPPED`), `SUCCESS`, `SCHEDULER_OUTPUT`, `EXECUTION_DUE` (when it was due), `EXECUTION_TRIGGER` (`SCHEDULE`, `REQUEST` or `STARTUP`), `REQUESTED_BY`/`REQUESTED_BY_TYPE` (the user who asked for a `REQUEST` run), `STEP_COUNT`, `FAILED_STEP_COUNT` and `ERROR_MESSAGE`. One job's runs: `filters=[Filter(SMSS_AUDIT_TRAIL__JOB_ID == "<jobId>")]` |
| `PreviewJobSchedule` | `cronExpression`, `cronTz`, `limit` (default 5) | The next run times of a schedule as ISO instants (`nextRuns`), to check it before saving |

Surface `SchedulerHistory` in any scheduling UI, so users see how each run went. `EXECUTION_RESULT` says how a run ended:

- `SUCCESS` - every step of its pixel ran without an error. The `SUCCESS` column is true for these runs only.
- `FAILED` - a step failed: `FAILED_STEP_COUNT` says how many, and `ERROR_MESSAGE` gives the first error. The recipe is where to look.
- `ENDPOINT_ERROR` - the pixel did not run, because the server's scheduler endpoint is not set, could not be reached or answered without running it; `ERROR_MESSAGE` says which. An admin fixes this in the server's settings, and the recipe needs no change.
- `SKIPPED` - run times that never started, in one row: `EXECUTION_DUE` is the first of them, `EXECUTION_START` when they were dropped, `SKIPPED_COUNT` how many there were (counted up to 100,000) and `SKIP_REASON` why: `LAST_RUN_GOING` (an earlier run was still going), `SCHEDULE_PAUSED` or `SCHEDULER_UNAVAILABLE` (the scheduler was stopped or busy).

A run that started well after `EXECUTION_DUE` was held, such as behind an earlier run of a `WAIT` job.

The recipe runs headless as the scheduling user: it can use any pixel in these skills, but nothing that expects a browser (no download keys reach anyone - write outputs to project space or email them).
