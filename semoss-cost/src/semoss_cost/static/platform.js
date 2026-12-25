import { byId, through } from "./shared.js";
import { amount, applicationOptions, callPlatform, cards, defaultDays, option, readWindow, renderAlerts, renderUsage, setReportZone, table, when, withFeedback } from "./platform-ui.js";
import { mountWorkspace, usageQuery } from "./platform-workspace.js";

let principal = null;
let csrf = "";
let settings = null;
let busy = false;
let applicationOffset = null;
let userOffset = null;
let memberOffset = 0;
let memberTotal = 0;
let eventOffset = 0;
let nextEventOffset = null;
let workspace = null;
const currentScope = () => byId("scope").value;
const windowValue = readWindow;
const labelScope = scope => scope.kind === "deployment" ? "Deployment"
  : `${scope.kind}: ${scope.id}${scope.login_type ? ` / ${scope.login_type}` : ""}`;

async function api(path, method = "GET", body) {
  try {
    return await callPlatform(path, csrf, method, body);
  } catch (error) {
    if (error.status === 401 || error.status === 403 || error.code === "access_denied") {
      clearPrivateWorkspace();
      location.replace(through("/"));
    }
    throw error;
  }
}

function accessControls() {
  byId("workspace").hidden = !principal;
  byId("workspace").setAttribute("aria-busy", String(busy));
  byId("sign-in").hidden = !!principal;
  document.querySelectorAll("[data-admin]").forEach(node => {
    if (!principal?.is_admin || !node.hasAttribute("data-page")) node.hidden = !principal?.is_admin;
  });
  document.querySelectorAll("button,input,select,textarea").forEach(node => {
    node.disabled = busy || node.dataset.acknowledged === "true";
  });
  byId("scope").querySelector('[value="shared"]').disabled = !principal?.is_admin;
  byId("applications-next").disabled = busy || applicationOffset === null;
  byId("users-next").disabled = busy || userOffset === null;
  byId("members-previous").disabled = busy || memberOffset === 0;
  byId("members-next").disabled = busy || memberOffset + 25 >= memberTotal;
  byId("items-previous").disabled = busy || eventOffset === 0;
  byId("items-next").disabled = busy || nextEventOffset === null;
  byId("reprice-apply").disabled = busy || !repriceBody;
}

const act = action => withFeedback(action, value => { busy = value; accessControls(); })
  .finally(() => refreshSetup());

// Setup and access: per value, whether it works and what to change. Built by the add-on from what
// the syncs recorded, so a failed sync shows here at once.
const SETUP_STATES = { working: "Working", action: "Needs action", waiting: "Waiting", off: "Not turned on" };
const element = (tag, text, className) => Object.assign(document.createElement(tag), {
  textContent: text, ...(className ? { className } : {}) });
async function loadSetup() {
  const report = await api("setup");
  const { counts } = report;
  byId("setup-summary").textContent = `${counts.action} need action, ${counts.waiting} waiting for a first read, ${
    counts.working} working, ${counts.off} not turned on.`;
  const urgent = report.rows.filter(row => row.state === "action");
  byId("setup-actions").replaceChildren(...(urgent.length ? urgent.map(row => {
    const line = document.createElement("li");
    line.append(element("strong", `${row.group}: ${row.value}. `), row.why, ` ${row.fix[0] || ""}`);
    return line;
  }) : [element("li", "Nothing needs action.")]));
  const render = row => {
    const value = document.createElement("div");
    value.append(element("strong", row.value), element("div", row.group, "note"));
    const todo = document.createElement("div");
    if (row.fix.length) {
      const steps = document.createElement("ol");
      steps.append(...row.fix.map(step => element("li", step)));
      todo.append(steps);
    }
    if (row.needs.length) {
      const needs = document.createElement("ul");
      needs.append(...row.needs.map(need => element("li", need)));
      const details = document.createElement("details");
      details.append(element("summary", `Needs (${row.needs.length})`), needs);
      todo.append(details);
    }
    return [value, element("span", SETUP_STATES[row.state], `status-chip state-${row.state}`), row.why, todo];
  };
  const headings = ["Value", "State", "What is happening", "What to do"];
  const open = report.rows.filter(row => row.state !== "working");
  const fine = report.rows.filter(row => row.state === "working");
  table("setup-table", headings, open.map(render), "Every value is working.");
  table("setup-working", headings, fine.map(render));
  byId("setup-working-box").hidden = !fine.length;
  byId("setup-working-summary").textContent = `${fine.length} working value${fine.length === 1 ? "" : "s"}`;
}
async function refreshSetup() {
  if (principal?.is_admin) await loadSetup().catch(() => {});
}
// What the last preview asked for. Applying sends exactly this, against the same rate version.
let repriceBody = null;

function invalidate() {
  byId("totals").replaceChildren();
  byId("groups").replaceChildren();
  byId("events").replaceChildren();
  byId("shares").replaceChildren();
  byId("trace").hidden = true;
  byId("allocation-summary").textContent = "";
  byId("trace").textContent = "";
  byId("pagination").textContent = "";
  eventOffset = 0;
  nextEventOffset = null;
  byId("status").textContent = "Report settings changed. Run again to refresh the results.";
}

function clearPrivateWorkspace() {
  workspace?.clear();
  principal = null;
  csrf = "";
  settings = null;
  invalidate();
  for (const id of ["reprice-result", "reprice-unpriced", "reprice-notes", "reprice-runs", "functions-totals", "functions-lines", "functions-notes", "provider-totals", "provider-lines", "provider-notes", "provider-models", "provider-days", "provider-compare-notes", "bigquery-match-table", "bigquery-match-notes", "bigquery-totals", "bigquery-lines", "bigquery-notes", "snowflake-match-table", "snowflake-match-notes", "snowflake-totals", "snowflake-lines", "snowflake-notes", "databricks-match-table", "databricks-match-notes", "databricks-totals", "databricks-lines", "databricks-notes", "cloud-totals", "cloud-lines", "cloud-notes", "cloud-details", "series-forecast-table", "series-forecast-notes", "bedrock-models", "bedrock-days", "bedrock-notes", "bedrock-summary", "alerts", "delivery-channels", "rates-table", "pools-table", "budgets-table", "forecast-result",
    "forecast-rate", "forecast-pools", "resource-ids", "members", "grant-user",
    "grant-application"]) byId(id).replaceChildren();
  for (const name of ["cloud", "databricks", "snowflake", "bigquery", "providers", "functions"]) byId(`${name}-more`).hidden = true;
  byId("settings-json").value = "";
  byId("trace").textContent = "";
  byId("identity").textContent = "";
  byId("connection").textContent = "";
  byId("members-count").textContent = "";
  byId("application-access-note").textContent = "";
  accessControls();
}

// Every list of estimate lines is a page of the whole; a button reads the next page.
const linePages = { cloud: 0, databricks: 0, snowflake: 0, bigquery: 0, providers: 0, functions: 0 };
function showPageNote(name, result) {
  byId(`${name}-more`).hidden = !result.truncated;
  linePages[name] = result.next_offset ?? 0;
  return result.page_note ? [result.page_note] : [];
}
let cloudLabels = {};
async function loadCloud(refresh = false, offset = 0) {
  const clouds = await api("cloud");
  const panel = byId("cloud");
  if (!clouds.length) { panel.dataset.off = "true"; return; }
  if (panel.dataset.off === "true") {
    panel.dataset.off = "false";
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  }
  cloudLabels = Object.fromEntries(clouds.map(cloud => [cloud.id, cloud.label]));
  const infos = await Promise.all(clouds.map(cloud => api(`cloud/${cloud.id}/status`)));
  // the name of the cloud is shown only when there is more than one to tell apart
  const several = infos.length > 1;
  const named = (label, text) => several ? `${label}: ${text}` : text;
  const item = textContent => Object.assign(document.createElement("li"), { textContent });
  byId("cloud-status").replaceChildren(...infos.map(info => {
    const prices = info.prices
      ? `Prices: ${info.prices.entries} entries, retrieved ${when(info.prices.retrieved_at)}.`
      : "No price catalog loaded yet.";
    return item(named(info.label, `${info.summary ? `${info.summary} ` : ""}${prices} ${
      info.last_sync_at ? `Last sync ${when(info.last_sync_at)}.` : "Not synced yet."}`));
  }));
  byId("cloud-details").replaceChildren(...infos.flatMap(info =>
    (info.details || []).map(text => item(named(info.label, text)))));
  const aws = infos.find(info => info.cloud === "aws");
  byId("aws-extras").hidden = !aws;
  byId("bedrock-calls").hidden = !(aws && aws.bedrock_calls);
  if (!refresh) return;
  const result = await api("cloud/estimates", "POST", { ...windowValue(), offset });
  const service = (cloud, name) => several ? `${cloudLabels[cloud]} ${name}` : name;
  table("cloud-totals", ["Service", "Known estimate USD", "Lines without a price"],
    result.totals.map(row => [service(row.cloud, row.service), amount(row.known_usd), row.unpriced_lines]));
  table("cloud-lines", ["Day", "Service", "Resource", "Quantity", "Unit price", "Estimate USD", "How it was calculated"],
    result.lines.map(line => [line.day, `${service(line.cloud, line.service)}: ${line.component}`,
      line.resource_name ? `${line.resource_name} (${line.resource_id})` : line.resource_id,
      `${Number(line.quantity).toLocaleString(undefined, { maximumFractionDigits: 3 })} ${line.unit}`,
      amount(line.unit_usd), amount(line.amount_usd), line.note ? `${line.formula}. ${line.note}` : line.formula]));
  byId("cloud-lines-summary").textContent = `Estimate lines for the dates (${
    result.lines.length === result.total_lines ? result.total_lines : `${result.lines.length} of ${result.total_lines}`}); open to read them`;
  byId("cloud-notes").replaceChildren(...[...showPageNote("cloud", result), ...result.notes].map(note => item(note)));
  if (aws) await loadBedrock();
}
const count = value => value === null || value === undefined ? "Unknown"
  : Number(value).toLocaleString(undefined, { maximumFractionDigits: 0 });
const gapText = (gap, format) => {
  if (!gap || gap.check === "unknown") return "Unknown";
  const sign = Number(gap.amount) > 0 ? "+" : "";
  const percent = gap.percent === null ? "" : ` (${sign}${Number(gap.percent).toFixed(1)}%)`;
  return `${sign}${format(gap.amount)}${percent}${gap.check === "differs" ? " ⚠" : ""}`;
};
const verdictText = {
  agrees: "Agrees", differs: "Differs", incomplete: "Incomplete data", one_side_only: "Only one side has usage",
};
const tokensText = (side, name) => side
  ? `${count(side.input_tokens)} / ${count(side.output_tokens)}` : `No ${name} usage`;
const reconciliationRow = (item, withDay) => [
  ...(withDay ? [item.day] : []),
  item.label,
  item.status === "matched" ? "Matched" : item.status === "semoss_only" ? "SEMOSS only" : "Bedrock only",
  verdictText[item.verdict],
  tokensText(item.semoss, "SEMOSS"),
  tokensText(item.bedrock, "Bedrock"),
  item.input_tokens ? `in ${gapText(item.input_tokens, count)}; out ${gapText(item.output_tokens, count)}` : "n/a",
  item.semoss ? amount(item.semoss.recorded_usd) : "n/a",
  item.bedrock ? amount(item.bedrock.estimate_usd) : "n/a",
  item.usd ? gapText(item.usd, amount) : "n/a",
  item.flags.join(" "),
];
async function loadBedrock() {
  const notes = byId("bedrock-notes");
  const tolerance = Number(byId("bedrock-tolerance").value);
  let result;
  try {
    result = await api("aws/bedrock-reconciliation", "POST", {
      window: windowValue(), tolerance_percent: String(Number.isFinite(tolerance) ? tolerance : 5),
    });
  } catch (error) {
    byId("bedrock-summary").textContent = "";
    byId("bedrock-models").replaceChildren();
    byId("bedrock-days").replaceChildren();
    notes.replaceChildren(Object.assign(document.createElement("li"), { textContent: error.message }));
    return;
  }
  const headings = ["Model", "Match", "Result", "SEMOSS in / out tokens", "Bedrock in / out tokens",
    "Token gap (Bedrock minus SEMOSS)", "SEMOSS recorded USD", "Bedrock estimate USD", "USD gap", "Why"];
  table("bedrock-models", headings, result.models.map(item => reconciliationRow(item, false)));
  table("bedrock-days", ["Day", ...headings], result.days.map(item => reconciliationRow(item, true)));
  const c = result.counts;
  byId("bedrock-summary").textContent = `${c.agrees} agree, ${c.differs} differ, ${c.incomplete} incomplete, ${
    c.one_side_only} on one side only. Totals: SEMOSS recorded ${amount(result.semoss_recorded_usd)}, Bedrock estimate ${
    amount(result.bedrock_estimate_usd)}.`;
  notes.replaceChildren(...result.notes.map(note => Object.assign(document.createElement("li"), { textContent: note })));
}
byId("bedrock-refresh").addEventListener("click", () => act(loadBedrock));
const callResult = {
  matched: "Matched", tokens_differ: "Tokens differ", tokens_unknown: "SEMOSS tokens unknown",
  semoss_only: "SEMOSS only", bedrock_only: "Bedrock only", bedrock_failed: "Bedrock call failed",
};
const pairText = (input, output) => input === null && output === null ? "n/a" : `${count(input)} / ${count(output)}`;
async function loadCalls() {
  const notes = byId("calls-notes");
  const tolerance = Number(byId("calls-tolerance").value);
  let result;
  try {
    result = await api("aws/bedrock-calls", "POST", {
      window: windowValue(), tolerance_seconds: Number.isFinite(tolerance) ? Math.round(tolerance) : 120,
    });
  } catch (error) {
    byId("calls-summary").textContent = "";
    byId("calls-table").replaceChildren();
    notes.replaceChildren(Object.assign(document.createElement("li"), { textContent: error.message }));
    return;
  }
  table("calls-table", ["Time (UTC)", "Model", "Result", "SEMOSS in / out tokens", "Bedrock in / out tokens",
    "Seconds apart", "Bedrock request id", "Caller", "Detail"],
  result.calls.map(item => [when(item.occurred_at), item.label, callResult[item.status],
    pairText(item.semoss_input_tokens, item.semoss_output_tokens),
    pairText(item.bedrock_input_tokens, item.bedrock_output_tokens) + (item.bedrock_cache_tokens
      ? (item.cache_counted_as_input ? ` (includes ${item.bedrock_cache_tokens} cached)` : ` (+${item.bedrock_cache_tokens} cached)`) : ""),
    item.seconds_apart === null ? "n/a" : item.seconds_apart, item.request_id ?? "n/a", item.caller ?? "n/a",
    item.error_code ?? ""]));
  const c = result.counts;
  byId("calls-summary").textContent = `${result.semoss_calls} SEMOSS calls and ${result.bedrock_calls} Bedrock calls: ${
    c.matched} matched, ${c.tokens_differ} with different tokens, ${c.tokens_unknown} with SEMOSS tokens unknown, ${
    c.semoss_only} SEMOSS only, ${c.bedrock_only} Bedrock only, ${c.bedrock_failed} failed in Bedrock.${
    result.calls_total > result.calls.length ? ` Showing ${result.calls.length} of ${result.calls_total}.` : ""}`;
  notes.replaceChildren(...result.notes.map(note => Object.assign(document.createElement("li"), { textContent: note })));
}
byId("calls-refresh").addEventListener("click", () => act(loadCalls));
byId("cloud-sync").addEventListener("click", () => act(async () => {
  const result = await api("cloud/sync", "POST", {
    window: windowValue(), include_open_day: byId("open-day").checked,
  });
  await loadCloud(true);
  await workspace.refresh();
  byId("status").textContent = Object.entries(result.results).map(([id, item]) => {
    const label = cloudLabels[id] || id;
    if (!item.error && item.complete === false && item.lines === 0 && (item.not_reached || []).length) {
      // nothing was read, so "0 estimate lines" would look like an empty result
      return `${label}: nothing was read, so the stored estimates are unchanged.${
        item.notes.length ? ` ${item.notes.join(" ")}` : ""}`;
    }
    return item.error
      ? `${label}: not synced (${item.error})`
      : `${label}: ${item.lines} estimate lines, ${item.priced_lines} priced, ${
        item.unpriced_lines} without a price.${item.notes.length ? ` ${item.notes.join(" ")}` : ""}`;
  }).join(" ");
}));

async function loadDatabricks(refresh = false, offset = 0) {
  const info = await api("databricks/status");
  const panel = byId("databricks");
  if (!info.enabled) { panel.dataset.off = "true"; return; }
  if (panel.dataset.off === "true") {
    panel.dataset.off = "false";
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  }
  byId("databricks-status").textContent = `Workspace host: ${info.host}${
    info.workspace_filter.length ? `; only workspaces ${info.workspace_filter.join(", ")}` : ""}. ${
    info.last_sync_at ? `Last sync ${when(info.last_sync_at)}.` : "Not synced yet."}`;
  if (!refresh) return;
  const result = await api("databricks/estimates", "POST", { ...windowValue(), offset });
  table("databricks-totals", ["Product", "DBUs", "Known estimate USD", "Lines without a price"],
    Object.entries(result.totals).map(([product, item]) =>
      [product, Number(item.dbus).toLocaleString(undefined, { maximumFractionDigits: 3 }), amount(item.known_usd), item.unpriced_lines]));
  table("databricks-lines", ["Day", "Product", "Workspace", "Warehouse or endpoint", "SKU", "Quantity", "Estimate USD", "How it was calculated"],
    result.lines.map(line => [line.day, line.product, line.workspace_id, line.warehouse_id || line.endpoint_name || "",
      line.sku_name, `${Number(line.quantity).toLocaleString(undefined, { maximumFractionDigits: 3 })} ${line.unit}`,
      amount(line.amount_usd), line.note ? `${line.formula}. ${line.note}` : line.formula]));
  byId("databricks-notes").replaceChildren(...[...showPageNote("databricks", result), ...result.notes].map(note => Object.assign(document.createElement("li"), { textContent: note })));
}
byId("databricks-sync").addEventListener("click", () => act(async () => {
  const result = await api("databricks/sync", "POST", {
    window: windowValue(), include_open_day: byId("open-day").checked,
  });
  await loadDatabricks(true);
  byId("status").textContent = `Databricks: ${result.lines} usage lines, ${result.priced_lines} priced, ${
    result.unpriced_lines} without a price.${result.notes.length ? ` ${result.notes.join(" ")}` : ""}`;
}));

byId("databricks-match").addEventListener("click", () => act(async () => {
  const result = await api("databricks/queries", "POST", {
    window: windowValue(), tolerance_seconds: Number(byId("databricks-tolerance").value),
  });
  const labels = { matched: "matched", differs: "differs", semoss_only: "no Databricks statement",
    databricks_only: "no SEMOSS query", duplicate_tag: "tag on several statements" };
  byId("databricks-match-summary").textContent = Object.entries(result.summary)
    .map(([status, count]) => `${count} ${labels[status]}`).join("; ") || "No queries to compare.";
  table("databricks-match-table",
    ["Result", "SEMOSS query", "Database", "SEMOSS started", "Databricks statement", "Warehouse", "Start gap (s)", "Share of warehouse-day USD", "Detail"],
    result.rows.map(item => [labels[item.status], item.semoss_query_id || "", item.database_id || "",
      item.semoss_started_at ? when(item.semoss_started_at) : "", item.statement_id || "", item.warehouse_id || "",
      item.start_gap_seconds === null ? "" : Number(item.start_gap_seconds).toFixed(1),
      item.allocated_usd === null ? "Unavailable" : amount(item.allocated_usd), item.detail]));
  byId("databricks-match-notes").replaceChildren(...result.notes.map(note =>
    Object.assign(document.createElement("li"), { textContent: note })));
}));

async function loadSnowflake(refresh = false, offset = 0) {
  const info = await api("snowflake/status");
  const panel = byId("snowflake");
  if (!info.enabled) { panel.dataset.off = "true"; return; }
  if (panel.dataset.off === "true") {
    panel.dataset.off = "false";
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  }
  byId("snowflake-status").textContent = `Account host: ${info.host}. ${
    info.credit_price_set ? "A price per credit is set." : "No price per credit is set, so dollars are unavailable."} ${
    info.last_sync_at ? `Last sync ${when(info.last_sync_at)}.` : "Not synced yet."}`;
  if (!refresh) return;
  const result = await api("snowflake/estimates", "POST", { ...windowValue(), offset });
  table("snowflake-totals", ["Warehouse", "Credits", "Known estimate USD", "Hours metered"],
    Object.entries(result.totals).map(([name, item]) =>
      [name, Number(item.credits).toLocaleString(undefined, { maximumFractionDigits: 4 }),
        item.known_usd === null ? "Unavailable" : amount(item.known_usd), item.hours_metered]));
  table("snowflake-lines", ["Day", "Warehouse", "Compute credits", "Cloud services credits", "Estimate USD", "How it was calculated"],
    result.lines.map(line => [line.day, line.warehouse, line.credits_compute, line.credits_cloud_services,
      line.amount_usd === null ? "Unavailable" : amount(line.amount_usd), line.note ? `${line.formula}. ${line.note}` : line.formula]));
  byId("snowflake-notes").replaceChildren(...[...showPageNote("snowflake", result), ...result.notes].map(note => Object.assign(document.createElement("li"), { textContent: note })));
}
byId("snowflake-sync").addEventListener("click", () => act(async () => {
  const result = await api("snowflake/sync", "POST", {
    window: windowValue(), include_open_day: byId("open-day").checked,
  });
  await loadSnowflake(true);
  byId("status").textContent = `Snowflake: ${result.lines} usage lines, ${result.priced_lines} priced, ${
    result.unpriced_lines} without a price.${result.notes.length ? ` ${result.notes.join(" ")}` : ""}`;
}));

byId("snowflake-match").addEventListener("click", () => act(async () => {
  const result = await api("snowflake/queries", "POST", {
    window: windowValue(), tolerance_seconds: Number(byId("snowflake-tolerance").value),
  });
  const labels = { matched: "matched", differs: "differs", semoss_only: "no Snowflake statement",
    snowflake_only: "no SEMOSS query", duplicate_tag: "tag on several statements" };
  byId("snowflake-match-summary").textContent = Object.entries(result.summary)
    .map(([status, count]) => `${count} ${labels[status]}`).join("; ") || "No queries to compare.";
  table("snowflake-match-table",
    ["Result", "SEMOSS query", "Database", "SEMOSS started", "Snowflake query", "Warehouse", "Start gap (s)", "Credits (Snowflake's figure)", "USD at your price", "Detail"],
    result.rows.map(item => [labels[item.status], item.semoss_query_id || "", item.database_id || "",
      item.semoss_started_at ? when(item.semoss_started_at) : "", item.query_id || "", item.warehouse || "",
      item.start_gap_seconds === null ? "" : Number(item.start_gap_seconds).toFixed(1),
      item.credits === null ? "Not posted yet" : Number(item.credits).toLocaleString(undefined, { maximumFractionDigits: 6 }),
      item.amount_usd === null ? "Unavailable" : amount(item.amount_usd), item.detail]));
  byId("snowflake-match-notes").replaceChildren(...result.notes.map(note =>
    Object.assign(document.createElement("li"), { textContent: note })));
}));

async function loadBigQuery(refresh = false, offset = 0) {
  const info = await api("bigquery/status");
  const panel = byId("bigquery");
  if (!info.enabled) { panel.dataset.off = "true"; return; }
  if (panel.dataset.off === "true") {
    panel.dataset.off = "false";
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  }
  byId("bigquery-status").textContent = `Projects: ${info.projects.join(", ")} (${info.locations.join(", ")}). ${
    info.price_set ? "A price per TiB is set." : "No price per TiB is set, so dollars are unavailable."} ${
    info.last_sync_at ? `Last sync ${when(info.last_sync_at)}.` : "Not synced yet."}`;
  if (!refresh) return;
  const result = await api("bigquery/estimates", "POST", { ...windowValue(), offset });
  const gib = bytes => (Number(bytes) / 1024 ** 3).toLocaleString(undefined, { maximumFractionDigits: 3 });
  table("bigquery-totals", ["Project", "GiB billed", "Known estimate USD", "Queries"],
    Object.entries(result.totals).map(([name, item]) =>
      [name, gib(item.bytes_billed), item.known_usd === null ? "Unavailable" : amount(item.known_usd), item.jobs]));
  table("bigquery-lines", ["Day", "Project", "Location", "Queries", "GiB billed", "Estimate USD", "How it was calculated"],
    result.lines.map(line => [line.day, line.project, line.location, line.jobs, gib(line.bytes_billed),
      line.amount_usd === null ? "Unavailable" : amount(line.amount_usd), line.note ? `${line.formula}. ${line.note}` : line.formula]));
  byId("bigquery-notes").replaceChildren(...[...showPageNote("bigquery", result), ...result.notes].map(note => Object.assign(document.createElement("li"), { textContent: note })));
}
byId("bigquery-sync").addEventListener("click", () => act(async () => {
  const result = await api("bigquery/sync", "POST", {
    window: windowValue(), include_open_day: byId("open-day").checked,
  });
  await loadBigQuery(true);
  byId("status").textContent = `BigQuery: ${result.lines} usage lines, ${result.priced_lines} priced, ${
    result.unpriced_lines} without a price.${result.notes.length ? ` ${result.notes.join(" ")}` : ""}`;
}));

byId("bigquery-match").addEventListener("click", () => act(async () => {
  const result = await api("bigquery/queries", "POST", {
    window: windowValue(), tolerance_seconds: Number(byId("bigquery-tolerance").value),
  });
  const labels = { matched: "matched", differs: "differs", semoss_only: "no BigQuery job",
    bigquery_only: "no SEMOSS query", duplicate_tag: "label on several jobs" };
  byId("bigquery-match-summary").textContent = Object.entries(result.summary)
    .map(([status, count]) => `${count} ${labels[status]}`).join("; ") || "No queries to compare.";
  table("bigquery-match-table",
    ["Result", "SEMOSS query", "Database", "SEMOSS started", "BigQuery job", "Project", "Start gap (s)", "MB billed (Google's figure)", "USD at your price", "Detail"],
    result.rows.map(item => [labels[item.status], item.semoss_query_id || "", item.database_id || "",
      item.semoss_started_at ? when(item.semoss_started_at) : "", item.job_id || "", item.project || "",
      item.start_gap_seconds === null ? "" : Number(item.start_gap_seconds).toFixed(1),
      item.bytes_billed === null ? "Not available" : (Number(item.bytes_billed) / 1024 ** 2).toLocaleString(undefined, { maximumFractionDigits: 1 }),
      item.amount_usd === null ? "Unavailable" : amount(item.amount_usd), item.detail]));
  byId("bigquery-match-notes").replaceChildren(...result.notes.map(note =>
    Object.assign(document.createElement("li"), { textContent: note })));
}));

async function loadFunctions(refresh = false, offset = 0) {
  const info = await api("functions/status");
  const panel = byId("functions");
  if (!info.enabled) { panel.dataset.off = "true"; return; }
  if (panel.dataset.off === "true") {
    panel.dataset.off = "false";
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  }
  byId("functions-status").textContent = info.last_sync_at ? `Last sync ${when(info.last_sync_at)}.` : "Not synced yet.";
  if (!refresh) return;
  const result = await api("functions/estimates", "POST", { ...windowValue(), offset });
  table("functions-totals", ["Service", "Calls", "Failed", "Pages or audio", "Not priced", "Known estimate USD"],
    Object.entries(result.totals).map(([name, item]) => [name === "TEXTRACT" ? "Textract" : "Transcribe", item.calls,
      item.failed_calls, name === "TEXTRACT" ? `${count(item.pages)} pages` : `${count(item.audio_seconds)} seconds`,
      item.unpriced_calls, item.usd === null ? "Unavailable" : amount(item.usd)]));
  table("functions-lines", ["Day", "Service", "Engine", "Operation", "Region", "Calls", "Failed", "Estimate USD", "How it was calculated"],
    result.lines.map(line => [line.day, line.kind === "TEXTRACT" ? "Textract" : "Transcribe", line.engine_id,
      line.detail, line.region, line.calls, line.failed_calls,
      line.usd === null ? "Unavailable" : amount(line.usd), line.formula]));
  byId("functions-notes").replaceChildren(...[...showPageNote("functions", result), ...result.notes].map(note =>
    Object.assign(document.createElement("li"), { textContent: note })));
}
byId("functions-sync").addEventListener("click", () => act(async () => {
  const result = await api("functions/sync", "POST", {
    window: windowValue(), include_open_day: byId("open-day").checked,
  });
  await loadFunctions(true);
  byId("status").textContent = `Textract and Transcribe: ${result.calls} calls in ${result.lines} lines.${
    result.notes.length ? ` ${result.notes.join(" ")}` : ""}`;
}));

const providerPick = () => byId("provider-pick").value;
const providerSides = (side, name) => side
  ? `${count(side.input_tokens)} / ${count(side.output_tokens)}` : `No ${name} usage`;
const providerRow = (item, withDay, name) => [
  ...(withDay ? [item.day] : []),
  item.label,
  item.status === "matched" ? "Matched" : item.status === "semoss_only" ? "SEMOSS only" : `${name} only`,
  verdictText[item.verdict],
  providerSides(item.semoss, "SEMOSS"),
  providerSides(item.provider, name),
  item.input_tokens ? `in ${gapText(item.input_tokens, count)}; out ${gapText(item.output_tokens, count)}` : "n/a",
  item.semoss ? amount(item.semoss.recorded_usd) : "n/a",
  item.provider && item.provider.reported_usd !== null ? amount(item.provider.reported_usd) : "Not reported per model",
  item.usd ? gapText(item.usd, amount) : "n/a",
  item.flags.join(" "),
];
async function loadProviders(refresh = false, offset = 0) {
  const info = await api("providers/status");
  const panel = byId("providers");
  if (!info.enabled) { panel.dataset.off = "true"; return; }
  if (panel.dataset.off === "true") {
    panel.dataset.off = "false";
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  }
  const pick = byId("provider-pick");
  const kept = pick.value;
  pick.replaceChildren(...Object.entries(info.providers).map(([name, item]) =>
    Object.assign(document.createElement("option"), { value: name, textContent: item.label })));
  if (kept in info.providers) pick.value = kept;
  byId("providers-status").textContent = Object.values(info.providers).map(item =>
    `${item.label}: ${item.last_sync_at ? `last sync ${when(item.last_sync_at)}` : "not synced yet"}${
      item.scope_ids.length ? `, limited to ${item.scope_ids.length} project, workspace or cluster ids` : ""}.`).join(" ");
  const name = providerPick();
  const compares = Boolean(info.providers[name] && info.providers[name].compares_models);
  for (const id of ["provider-reconcile", "provider-tolerance-field"]) byId(id).hidden = !compares;
  if (!compares) {
    byId("provider-summary").textContent = "";
    for (const id of ["provider-models", "provider-days", "provider-compare-notes"]) byId(id).replaceChildren();
  }
  if (!refresh) return;
  const result = await api("providers/estimates", "POST", { ...windowValue(), offset, provider: name });
  if (compares) {
    table("provider-totals", ["Model", "Requests", "Input tokens", "Output tokens", "Cached input tokens", "Reported USD"],
      Object.entries(result.models).map(([model, item]) => [model, count(item.requests), count(item.input_tokens),
        count(item.output_tokens), count(item.cached_input_tokens),
        item.reported_usd === null ? "Not reported per model" : amount(item.reported_usd)]));
  } else {
    table("provider-totals", ["Cost type", "Reported USD"],
      Object.entries(result.items).map(([item, usd]) => [item || "Unlabelled", amount(usd)]));
  }
  table("provider-lines", ["Day", "Kind", "Model", "Item", "Project or workspace", "Reported USD", "What the report says"],
    result.lines.map(line => [line.day, line.kind === "cost" ? "Cost" : "Tokens", line.model || "", line.item || "",
      line.scope || "", line.amount_usd === null ? "" : amount(line.amount_usd), line.formula]));
  const totals = `Reported in total: ${result.reported_usd === null ? "no dollars" : amount(result.reported_usd)}${
    result.unattributed_usd === null || !compares ? "" : `, of which ${amount(result.unattributed_usd)} is not tied to a model`}.`;
  byId("provider-notes").replaceChildren(...[totals, ...showPageNote("providers", result), ...result.notes]
    .map(note => Object.assign(document.createElement("li"), { textContent: note })));
}
byId("provider-pick").addEventListener("change", () => act(() => loadProviders(true)));
byId("provider-sync").addEventListener("click", () => act(async () => {
  const result = await api("providers/sync", "POST", {
    provider: providerPick(), window: windowValue(), include_open_day: byId("open-day").checked,
  });
  await loadProviders(true);
  byId("status").textContent = `${byId("provider-pick").selectedOptions[0].textContent}: ${result.token_lines} usage lines and ${
    result.cost_lines} cost lines.${result.notes.length ? ` ${result.notes.join(" ")}` : ""}`;
}));
byId("provider-reconcile").addEventListener("click", () => act(async () => {
  const name = providerPick();
  const tolerance = Number(byId("provider-tolerance").value);
  let result;
  try {
    result = await api("providers/reconciliation", "POST", {
      provider: name, window: windowValue(), tolerance_percent: String(Number.isFinite(tolerance) ? tolerance : 5),
    });
  } catch (error) {
    byId("provider-summary").textContent = "";
    byId("provider-models").replaceChildren();
    byId("provider-days").replaceChildren();
    byId("provider-compare-notes").replaceChildren(Object.assign(document.createElement("li"), { textContent: error.message }));
    return;
  }
  const label = byId("provider-pick").selectedOptions[0].textContent;
  const headings = ["Model", "Match", "Result", "SEMOSS in / out tokens", `${label} in / out tokens`,
    `Token gap (${label} minus SEMOSS)`, "SEMOSS recorded USD", `${label} reported USD`, "USD gap", "Why"];
  table("provider-models", headings, result.models.map(item => providerRow(item, false, label)));
  table("provider-days", ["Day", ...headings], result.days.map(item => providerRow(item, true, label)));
  const c = result.counts;
  byId("provider-summary").textContent = `${c.agrees} agree, ${c.differs} differ, ${c.incomplete} incomplete, ${
    c.one_side_only} on one side only. SEMOSS recorded ${amount(result.semoss_recorded_usd)}; ${label} reported ${
    amount(result.provider_reported_usd)}${result.unattributed_usd === null ? "" : ` (${amount(result.unattributed_usd)} not tied to a model)`}.`;
  byId("provider-compare-notes").replaceChildren(...result.notes.map(note =>
    Object.assign(document.createElement("li"), { textContent: note })));
}));

async function loadStatus() {
  const source = await api("status");
  byId("connection").textContent = `SEMOSS connection: ${source.connection}. ${
    Object.entries(source.syncs).map(([kind, info]) => `${kind}: last sync ${when(info.last_sync_at)}`).join(" / ")
    .replace(/(.)$/, "$1.") || "No successful imports yet."
  } Coverage remains unknown.`;
}

async function report() {
  const result = await api(`usage?scope=${currentScope()}`, "POST", {
    ...usageQuery(), offset: eventOffset,
  });
  const totals = result.totals;
  renderUsage(result, event => act(async () => {
    const trace = await api(`trace/${event.kind}/${encodeURIComponent(event.event_id)}`);
    byId("trace").textContent = JSON.stringify(trace, null, 2);
    byId("trace").hidden = false;
    byId("trace").scrollIntoView({ block: "nearest" });
  }), true);
  nextEventOffset = result.next_offset;
  byId("pagination").textContent = `${eventOffset + (result.events.length ? 1 : 0)}-${
    eventOffset + result.events.length} of ${result.total_events} authorized items. Totals cover all items.`;
  byId("resource-ids").replaceChildren(...[...new Set(result.events.map(row => row.event.resource_id))]
    .map(id => option(id, result.names?.[id] ?? id)));
  byId("status").textContent = `Report updated: ${totals.events} operations; ${result.total_groups} groups.
    ${totals.unassigned_applications} operations lack application attribution;
    ${totals.missing_query_durations} queries lack elapsed time. At most 100 groups shown; line items are paginated.`;
}

function renderSettings() {
  const definition = settings.definition;
  byId("version").textContent = `(v${settings.version})`;
  byId("settings-json").value = JSON.stringify(definition, null, 2);
  table("rates-table", ["Resource", "Type", "Unit", "Input / unit USD", "Output USD", "Assumption"],
    definition.rates.map(rate => [rate.resource_id, rate.kind, rate.unit, rate.price,
      rate.output_price ?? "Not applicable", rate.note]));
  table("pools-table", ["Pool", "Monthly USD", "Method", "Dimension", "Filter"],
    definition.pools.map(pool => [pool.name, amount(pool.monthly_usd), pool.method, pool.group_by,
      labelScope(pool.scope)]));
  table("budgets-table", ["Budget", "Scope", "Limit USD", "Basis", "Period"],
    definition.budgets.map(budget => [budget.name, labelScope(budget.scope), amount(budget.amount_usd),
      budget.basis, `${budget.window.start} to ${budget.window.end} (exclusive)`]));
  byId("forecast-rate").replaceChildren(...definition.rates.map((rate, index) =>
    option(String(index), `${rate.kind}: ${rate.resource_id} (${rate.unit})`)));
  byId("forecast-pools").replaceChildren(...definition.pools.map(pool => option(pool.id, pool.name)));
}

async function loadControls() {
  settings = await api("controls");
  renderSettings();
  await workspace?.refresh();
}

async function saveControls(definition) {
  settings = await api(`controls?expected_version=${settings.version}`, "PUT", definition);
  renderSettings();
  forgetReprice();
  byId("forecast-result").replaceChildren();
  byId("shares").replaceChildren();
  byId("allocation-summary").textContent = "Controls changed. Recalculate allocations.";
  byId("status").textContent = `Saved control settings v${settings.version}. Historical rate snapshots remain unchanged.`;
  await workspace?.refresh();
}

async function updateList(key, value, matches) {
  const definition = structuredClone(settings.definition);
  const index = definition[key].findIndex(matches);
  if (index === -1) definition[key].push(value);
  else definition[key][index] = value;
  definition.change_note = `Updated ${key} through the connected management page`;
  await saveControls(definition);
}

async function removeItem(key, id) {
  const definition = structuredClone(settings.definition);
  definition[key] = definition[key].filter(item => item.id !== id);
  definition.change_note = `Removed ${key} declaration through the connected workspace`;
  await saveControls(definition);
}

async function loadAlerts() {
  renderAlerts(await api(`alerts?scope=${currentScope()}`), id => act(async () => {
    await api(`alerts/${encodeURIComponent(id)}/acknowledge`, "POST");
    await loadAlerts();
  }), Object.fromEntries((settings?.definition?.budgets ?? []).map(budget => [budget.id, budget.name])));
}

async function loadDelivery() {
  const info = await api("alerts/delivery");
  const channels = byId("delivery-channels");
  byId("delivery-test").hidden = !info.channels.length;
  if (!info.channels.length) {
    byId("delivery-summary").textContent =
      "Not configured: alerts appear on this page only. A deployment administrator can set a webhook or email destination (see the plugin guide).";
    channels.replaceChildren();
    return;
  }
  byId("delivery-summary").textContent =
    `New threshold, over-budget and projected-overrun alerts are sent once after a sync or evaluation${
      info.includes_users ? ", with user names" : ", without user names"}. A failed send is retried at the next check.`;
  channels.replaceChildren(...info.channels.map(item => {
    const line = document.createElement("p");
    line.className = "note";
    const last = item.last
      ? `last attempt ${when(item.last.attempted_at)}: ${item.last.ok ? "delivered" : "failed"} (${item.last.detail})`
      : "no attempt yet";
    line.textContent = `${item.channel === "email" ? "Email" : "Webhook"} to ${item.destination}; ${last}.`;
    return line;
  }));
}

async function loadApplications(append = false) {
  const params = new URLSearchParams({ scope: "shared", search: byId("application-search").value,
    limit: "25", offset: String(append ? applicationOffset : 0) });
  const result = await api(`applications?${params}`);
  if (!append) byId("grant-application").replaceChildren();
  const existing = new Set([...byId("grant-application").options].map(item => item.value));
  const fresh = result.applications.filter(item => !existing.has(item.id));
  applicationOptions(fresh).forEach((entry, index) => {
    entry.dataset.public = String(fresh[index].global_access);
    byId("grant-application").append(entry);
  });
  applicationOffset = result.next_offset;
  memberOffset = 0;
  await loadMembers();
}

async function loadUsers(append = false) {
  const params = new URLSearchParams({ search: byId("user-search").value,
    limit: "25", offset: String(append ? userOffset : 0) });
  const result = await api(`users?${params}`);
  if (!append) byId("grant-user").replaceChildren();
  const existing = new Set([...byId("grant-user").options].map(item => item.value));
  for (const item of result.users) {
    const value = JSON.stringify(item.identity);
    if (!existing.has(value)) byId("grant-user").append(
      option(value, `${item.name ?? item.identity.user_id} / ${item.identity.login_type} (${item.identity.user_id})`));
  }
  userOffset = result.next_offset;
}

async function loadMembers() {
  byId("grant-confirm").checked = false;
  const selected = byId("grant-application").selectedOptions[0];
  if (!selected) {
    byId("members").replaceChildren();
    byId("members-count").textContent = "No matching applications.";
    memberTotal = 0;
    return;
  }
  byId("application-access-note").textContent = selected.dataset.public === "true"
    ? "Public application: removing a direct grant does not remove public read access."
    : "Private application: effective access may also come from native SEMOSS groups.";
  const result = await api(`applications/${encodeURIComponent(selected.value)}/members?limit=25&offset=${memberOffset}`);
  memberTotal = result.total_members;
  table("members", ["User ID", "Login type", "Direct role", "Grant end", "Select"], result.members.map(item => {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = "Select grant";
    button.addEventListener("click", () => {
      const identity = JSON.stringify(item.identity);
      if (![...byId("grant-user").options].some(entry => entry.value === identity)) {
        byId("grant-user").append(option(identity, `${item.identity.user_id} / ${item.identity.login_type}`));
      }
      byId("grant-user").value = identity;
      byId("grant-action").value = "edit";
      byId("grant-permission").value = item.permission;
      byId("grant-confirm").checked = false;
    });
    return [item.identity.user_id, item.identity.login_type, item.permission, item.expires_at ?? "No expiry", button];
  }));
  byId("members-count").textContent = `${memberTotal} direct grants; group and public access are managed by SEMOSS.`;
}

async function enter(session) {
  if (!session.is_admin) { location.replace(through("/my-costs")); return; }
  principal = session;
  csrf = session.csrf;
  setReportZone(session.timezone);
  const days = defaultDays();
  byId("start").value = days.monthStart;
  byId("end").value = days.tomorrow;
  showRepriceWindow();
  byId("budget-start").value = days.monthStart;
  byId("budget-end").value = days.nextMonth;
  byId("forecast-start").value = days.today;
  byId("identity").textContent = `${session.identity.user_id} / ${session.identity.login_type} - ${
    session.is_admin ? "SEMOSS administrator" : "personal usage only"}`;
  byId("budget-subject").value = session.identity.user_id;
  byId("scope").value = "shared";
  accessControls();
  await loadStatus();
  await refreshSetup();
  await loadCloud(true).catch(() => { byId("cloud").dataset.off = "true"; });
  await loadDatabricks(true).catch(() => { byId("databricks").dataset.off = "true"; });
  await loadSnowflake(true).catch(() => { byId("snowflake").dataset.off = "true"; });
  await loadBigQuery(true).catch(() => { byId("bigquery").dataset.off = "true"; });
  await loadFunctions(true).catch(() => { byId("functions").dataset.off = "true"; });
  await loadProviders(true).catch(() => { byId("providers").dataset.off = "true"; });
  if (session.is_admin) {
    await loadControls();
    await loadRepriceRuns().catch(() => {});
  }
  await loadApplications();
  await loadUsers();
  await loadAlerts();
  await loadDelivery().catch(() => { byId("delivery-summary").textContent = "Delivery status is unavailable."; });
  workspace = mountWorkspace(session, {
    api, act, saveItem: updateList, removeItem,
    report: async () => { eventOffset = 0; await report(); },
  });
  const summary = await workspace.refresh();
  if (summary?.usage) await report();
  byId("status").textContent = "Connected. Explore authorized costs, review data gaps and manage your assumptions.";
}

byId("application-search-form").addEventListener("submit", event => {
  event.preventDefault(); act(() => loadApplications());
});
byId("user-search-form").addEventListener("submit", event => {
  event.preventDefault(); act(() => loadUsers());
});
byId("applications-next").addEventListener("click", () => act(() => loadApplications(true)));
byId("users-next").addEventListener("click", () => act(() => loadUsers(true)));
byId("grant-application").addEventListener("change", () => {
  memberOffset = 0; act(loadMembers);
});
byId("members-next").addEventListener("click", () => { memberOffset += 25; act(loadMembers); });
byId("members-previous").addEventListener("click", () => { memberOffset = Math.max(0, memberOffset - 25); act(loadMembers); });
byId("grant-form").addEventListener("change", event => {
  if (event.target !== byId("grant-confirm")) byId("grant-confirm").checked = false;
});
byId("grant-form").addEventListener("submit", event => {
  event.preventDefault();
  const application = byId("grant-application").value;
  const identity = byId("grant-user").value;
  const action = byId("grant-action").value;
  act(async () => {
    if (!application || !identity) throw new Error("Choose an application and exact SEMOSS account.");
    const subject = JSON.parse(identity);
    await api(`applications/${encodeURIComponent(application)}/members`,
      { add: "POST", edit: "PUT", remove: "DELETE" }[action],
      action === "remove" ? subject : { identity: subject, permission: byId("grant-permission").value });
    byId("grant-confirm").checked = false;
    memberOffset = 0;
    await loadMembers();
    byId("status").textContent = "SEMOSS confirmed the permission change. Native group/public access may still apply.";
  });
});
byId("items-next").addEventListener("click", () => {
  if (nextEventOffset !== null) { eventOffset = nextEventOffset; act(report); }
});
byId("items-previous").addEventListener("click", () => { eventOffset = Math.max(0, eventOffset - 100); act(report); });
byId("usage-form").addEventListener("submit", event => {
  event.preventDefault();
  eventOffset = 0;
  act(async () => { await report(); await workspace.refresh(); await loadAlerts(); });
});
byId("setup-refresh").addEventListener("click", () => act(loadSetup));
byId("usage-form").addEventListener("change", invalidate);
byId("scope").addEventListener("change", () => {
  byId("alerts").replaceChildren();
});
byId("resource-filter").addEventListener("input", invalidate);
for (const kind of ["model", "database"]) byId(`sync-${kind}`).addEventListener("click", () => act(async () => {
  const result = await api(`sync/${kind}`, "POST", {
    window: windowValue(), include_open_day: byId("open-day").checked,
  });
  await loadStatus();
  await report();
  await workspace.refresh();
  if (byId("cloud").dataset.off === "false") await loadCloud(true);
  if (byId("databricks").dataset.off === "false") await loadDatabricks(true);
  if (byId("snowflake").dataset.off === "false") await loadSnowflake(true);
  if (byId("bigquery").dataset.off === "false") await loadBigQuery(true);
  if (byId("functions").dataset.off === "false") await loadFunctions(true);
  if (byId("providers").dataset.off === "false") await loadProviders(true);
  const read = result.log_rows === undefined ? "" : ` (${result.log_rows} log rows read)`;
  const dst = result.dst_adjusted
    ? ` ${result.dst_adjusted} log row${result.dst_adjusted === 1 ? "" : "s"} (a call has an input and a response row) fell in a daylight-saving change and ${
      result.dst_adjusted === 1 ? "was" : "were"} read as the earlier time.` : "";
  byId("status").textContent = `${kind}: ${result.inserted} events inserted, ${result.updated} corrected, ${
    result.unchanged} unchanged${read}.${dst} Current-day data and source completeness remain provisional.`;
}));
byId("rate-kind").addEventListener("change", () => {
  const model = byId("rate-kind").value === "model";
  byId("rate-unit").replaceChildren(option("request", "Per logged operation"),
    option(model ? "tokens" : "query_second", model ? "Per million tokens" : "Per elapsed query second"));
  byId("output-price-field").hidden = true;
  byId("rate-output").required = false;
});
byId("rate-unit").addEventListener("change", () => {
  const tokens = byId("rate-unit").value === "tokens";
  byId("output-price-field").hidden = !tokens;
  byId("rate-output").required = tokens;
});
byId("rate-form").addEventListener("submit", event => {
  event.preventDefault();
  act(async () => {
    const value = {
      resource_id: byId("rate-resource").value, kind: byId("rate-kind").value,
      unit: byId("rate-unit").value, price: byId("rate-price").value,
      output_price: byId("rate-unit").value === "tokens" ? byId("rate-output").value : null,
      note: byId("rate-note").value,
    };
    await updateList("rates", value, row => row.resource_id === value.resource_id && row.kind === value.kind);
  });
});
// Price past usage again: preview first, apply only what was previewed.
// The dates are the page's Start and End dates, so say which ones will be used.
function showRepriceWindow() {
  const start = byId("start").value;
  const end = byId("end").value;
  const note = byId("reprice-window");
  if (!start || !end) {
    note.textContent = "Choose a start date and an end date above first.";
    return;
  }
  const days = Math.round((Date.parse(end) - Date.parse(start)) / 86400000);
  note.textContent = days >= 1 && days <= 31
    ? `Dates used: ${start} up to, not including, ${end} (${days} ${days === 1 ? "day" : "days"}). Change them with Start and End above.`
    : `The dates ${start} to ${end} are not 1 to 31 days. Choose a shorter range with Start and End above.`;
}

function forgetReprice() {
  showRepriceWindow();
  repriceBody = null;
  byId("reprice-status").textContent = "";
  for (const id of ["reprice-result", "reprice-unpriced", "reprice-notes"]) byId(id).replaceChildren();
  accessControls();
}

function renderReprice(result) {
  const count = value => Number(value).toLocaleString();
  table("reprice-result", ["Measure", "Value"], [
    ["Operations in the dates", count(result.events_in_window)],
    [result.applied ? "Operations changed" : "Operations that would change", count(result.events_changed)],
    ["Newly priced", count(result.newly_priced)],
    ["Price refreshed", count(result.repriced)],
    ["Kept their price (no rate in the saved rates)", count(result.kept_without_rate)],
    ["Still without a rate", count(result.still_unpriced)],
    ["Estimated USD in these dates, before", amount(result.estimated_usd_before)],
    ["Estimated USD in these dates, after", amount(result.estimated_usd_after)],
  ]);
  table("reprice-unpriced", ["Type", "Resource", "Operations"],
    result.still_unpriced_resources.map(item => [item.kind, item.resource_id, count(item.events)]),
    "Every resource in these dates has a rate.");
  byId("reprice-notes").replaceChildren(...result.notes.map(note =>
    Object.assign(document.createElement("li"), { textContent: note })));
}

async function loadRepriceRuns() {
  const runs = await api("reprice/runs");
  table("reprice-runs", ["When", "Rates version", "Dates", "Which operations", "Changed", "By"],
    runs.map(run => [run.run_at.replace("T", " ").slice(0, 16), `v${run.controls_version}`,
      `${run.window.start} to ${run.window.end} (exclusive)`,
      `${run.mode === "all" ? "All estimated" : "Only unpriced"}${run.kind ? `, ${run.kind}s` : ""}`,
      run.result.events_changed, run.run_by]),
    "No repricing has been applied yet.");
}

byId("reprice-form").addEventListener("submit", event => {
  event.preventDefault();
  act(async () => {
    const body = { window: windowValue(), kind: byId("reprice-kind").value || null, mode: byId("reprice-mode").value };
    const result = await api("reprice", "POST", body);
    renderReprice(result);
    repriceBody = { ...body, apply: true, controls_version: result.controls_version };
    if (!result.events_changed) repriceBody = null;
    byId("reprice-status").textContent = result.events_changed
      ? "Preview only. Nothing has been changed. Apply it if these numbers look right."
      : "Preview only. Nothing would change.";
  });
});
byId("reprice-apply").addEventListener("click", () => {
  act(async () => {
    if (!repriceBody) return; // the button is disabled until a preview found something to change
    const result = await api("reprice", "POST", repriceBody);
    renderReprice(result);
    repriceBody = null;
    byId("reprice-status").textContent =
      `Applied. ${Number(result.events_changed).toLocaleString()} operations were priced again (run ${result.run_id}).`;
    await loadRepriceRuns();
    await workspace?.refresh();
  });
});
for (const id of ["reprice-mode", "reprice-kind", "start", "end"]) byId(id).addEventListener("change", forgetReprice);
showRepriceWindow();
byId("pool-method").addEventListener("change", () => {
  byId("weights-field").hidden = byId("pool-method").value !== "fixed";
});
byId("pool-form").addEventListener("submit", event => {
  event.preventDefault();
  act(async () => {
    const filter = byId("pool-resource").value.trim();
    const value = {
      id: byId("pool-id").value, name: byId("pool-name").value,
      monthly_usd: byId("pool-amount").value, method: byId("pool-method").value,
      group_by: byId("pool-group").value,
      scope: filter ? { kind: "resource", id: filter } : { kind: "deployment" },
      weights: byId("pool-method").value === "fixed" ? JSON.parse(byId("pool-weights").value) : [],
    };
    await updateList("pools", value, row => row.id === value.id);
  });
});
byId("allocate").addEventListener("click", () => act(async () => {
  const result = await api(`allocations?scope=${currentScope()}`, "POST", windowValue());
  table("shares", ["Pool", "Subject", "Allocated USD", "Method", "Controls version"],
    result.shares.map(row => [row.pool_id, labelScope(row.scope), amount(row.amount_usd), row.method, row.controls_version]));
  byId("allocation-summary").textContent = [
    result.note,
    result.pool_total_usd === undefined ? "" : `Pool total: ${amount(result.pool_total_usd)}; unallocated: ${amount(result.unallocated_usd)}.`,
    ...(result.warnings ?? []), result.run_id ? `Audit run: ${result.run_id}` : "",
  ].join(" ");
  if (result.run_id) {
    const link = document.createElement("a");
    link.href = through(`/platform/allocation-runs/${encodeURIComponent(result.run_id)}`);
    link.textContent = " Open immutable allocation audit";
    link.target = "_blank";
    link.rel = "noopener";
    byId("allocation-summary").append(link);
  }
}));
byId("budget-scope").addEventListener("change", () => {
  byId("budget-subject").required = byId("budget-scope").value !== "deployment";
});
byId("budget-form").addEventListener("submit", event => {
  event.preventDefault();
  act(async () => {
    const kind = byId("budget-scope").value;
    const value = {
      id: byId("budget-id").value, name: byId("budget-name").value,
      scope: { kind, id: kind === "deployment" ? null : byId("budget-subject").value,
        login_type: kind === "user" ? byId("budget-login").value : null },
      window: { start: byId("budget-start").value, end: byId("budget-end").value },
      amount_usd: byId("budget-amount").value, basis: byId("budget-basis").value,
      threshold_percent: byId("budget-threshold").value,
    };
    await updateList("budgets", value, row => row.id === value.id);
  });
});
byId("evaluate").addEventListener("click", () => act(async () => {
  await api("budgets/evaluate", "POST");
  await loadAlerts();
  await loadDelivery();
  await workspace.refresh();
  byId("status").textContent = "Budgets evaluated; alerts persisted without duplicate notifications.";
}));
byId("refresh-alerts").addEventListener("click", () => act(loadAlerts));
byId("delivery-test").addEventListener("click", () => act(async () => {
  const outcome = await api("alerts/delivery/test", "POST");
  await loadDelivery();
  byId("status").textContent = `Test message: ${outcome.results.map(item =>
    `${item.channel} ${item.ok ? "delivered" : "failed"} (${item.detail})`).join("; ")}.`;
}));
byId("series-forecast-form").addEventListener("submit", event => {
  event.preventDefault();
  act(async () => {
    const result = await api("forecast/series", "POST", { horizon_days: Number(byId("series-forecast-days").value) });
    const rows = result.series.map(item => {
      const f = item.forecast;
      if (f.status !== "available") return [item.label, item.basis_text, "Not enough history", "", "", "", f.notes.join(" ")];
      const accuracy = f.backtest && f.backtest.status === "available"
        ? `${amount(f.backtest.mean_absolute_error_usd)} typical error over ${f.backtest.origins} tests`
        : "No backtest: too little history";
      // The long range explanation is the same for every series, so it is a footnote under the table and a
      // tooltip here; the Notes cell keeps only what is particular to this series.
      // a series built from the priced part only is a floor: say so beside the number, not only in the notes
      const floor = f.priced_part_only;
      const range = Object.assign(document.createElement("span"), {
        textContent: f.low_usd === null ? "No range" : `${amount(f.low_usd)} to ${amount(f.high_usd)}${floor ? " (of the priced part)" : ""}`,
        title: f.range_basis || "",
      });
      const notes = [...(f.beyond_test_window ? ["The horizon is longer than the test window, so the range is less certain."] : []), ...f.notes];
      return [item.label, item.basis_text, `${f.method_text} (${f.history_days} days of history)`,
        floor ? `at least ${amount(f.total_usd)}` : amount(f.total_usd), range, accuracy, notes.join(" ")];
    });
    table("series-forecast-table",
      ["Series", "What the number is", "Method", `Next ${result.horizon_days} days USD`, "Range USD", "Backtest", "Notes"], rows);
    byId("series-forecast-notes").replaceChildren(...result.notes.map(note =>
      Object.assign(document.createElement("li"), { textContent: note })));
    byId("status").textContent = "Forecast calculated for each series. Ranges are what past tests saw, not guarantees.";
  });
});
byId("forecast-form").addEventListener("input", () => byId("forecast-result").replaceChildren());
byId("forecast-form").addEventListener("submit", event => {
  event.preventDefault();
  act(async () => {
    const rate = settings.definition.rates[Number(byId("forecast-rate").value)];
    if (!rate) throw new Error("Configure an explicit resource rate before forecasting.");
    const result = await api("forecast", "POST", {
      start: byId("forecast-start").value, days: Number(byId("forecast-days").value),
      users: Number(byId("forecast-users").value), future_users: Number(byId("forecast-future-users").value),
      usage_growth_percent: byId("forecast-growth").value, token_growth_percent: byId("forecast-token-growth").value,
      pool_ids: [...byId("forecast-pools").selectedOptions].map(row => row.value),
      lines: [{
        kind: rate.kind, resource_id: rate.resource_id,
        requests_per_user_day: byId("forecast-requests").value,
        input_tokens_per_request: Number(byId("forecast-input").value),
        output_tokens_per_request: Number(byId("forecast-output").value),
        query_seconds_per_request: byId("forecast-seconds").value,
      }],
    });
    const projection = result.projection;
    cards(byId("forecast-result"), [
      ["Fixed infrastructure assumption", amount(projection.fixed_usd)],
      ["Baseline variable costs", amount(projection.baseline_variable_usd)],
      ["Scenario variable costs", amount(projection.scenario_variable_usd)],
      ["Scenario total (non-overlapping inputs)", amount(projection.scenario_total_usd)],
      ["Historical baseline backtest", result.backtest.status.replaceAll("_", " ")],
      ["Measured baseline daily MAE", amount(result.backtest.mean_absolute_error_usd)],
    ]);
    const notes = document.createElement("p");
    notes.className = "note";
    notes.textContent = `${projection.assumptions.join(" ")} ${result.backtest.note}`;
    byId("forecast-result").append(notes);
    byId("status").textContent = "What-if scenario calculated. This is not a validated prediction interval.";
  });
});
byId("reload-controls").addEventListener("click", () => act(loadControls));
byId("save-settings").addEventListener("click", () => act(async () => {
  await saveControls(JSON.parse(byId("settings-json").value));
}));

accessControls();
act(async () => {
  await enter(await api("session"));
});

for (const [name, load] of [["cloud", loadCloud], ["databricks", loadDatabricks], ["snowflake", loadSnowflake], ["bigquery", loadBigQuery], ["providers", loadProviders], ["functions", loadFunctions]])
  byId(`${name}-more`).addEventListener("click", () => act(() => load(true, linePages[name])));
