import { byId, fetchJSON, money, route, through } from "./shared.js";

let options;
let views = [];
let selected = null;
let admin = false;
let busy = false;
let csrf = "";
let reportContext = null;
let clearNativeContext = null;
const connected = route() === "/native-reports";
const api = connected ? "/platform" : "/demo";
const form = byId("report-form");
const request = (method, body) => ({
  method, headers: { "Content-Type": "application/json", ...(connected ? { "X-Cost-CSRF": csrf } : {}) },
  ...(body === undefined ? {} : { body: JSON.stringify(body) }),
});
const scope = () => byId("access").value;
const selectedValues = (id) => [...byId(id).selectedOptions].map(option => option.value);
const checkedMetrics = () => [...byId("metrics").querySelectorAll("input:checked")].map(input => input.value);

function choices(id, entries, values = []) {
  byId(id).replaceChildren(...entries.map(([value, label]) => {
    const option = document.createElement("option");
    option.value = value;
    option.textContent = label;
    option.selected = values.includes(value);
    return option;
  }));
}

function controls() {
  document.querySelectorAll("input,select,button").forEach(control => { control.disabled = busy; });
  byId("admin").disabled = busy || admin;
  byId("leave-admin").disabled = busy || !admin;
  byId("save-shared").disabled = busy || !admin;
  byId("delete-view").disabled = busy || !selected || (selected.visibility === "shared" && !admin);
}

function invalidate() {
  byId("results").replaceChildren();
  byId("result-summary").textContent = "";
  byId("coverage").textContent = "";
  byId("result-title").textContent = "Settings changed. Run report to refresh results.";
}

function sortChoices(value = byId("sort").value) {
  const metrics = checkedMetrics();
  choices("sort", metrics.map(metric => [metric, options.metrics[metric]]), [value]);
}

function filterChoices(id, available, selectedValues) {
  const entries = available.map(value => {
    if (connected && id === "users") {
      const identity = JSON.parse(value);
      return [value, `${identity.user_id} / ${identity.login_type}`];
    }
    return [value, options.names?.[value] ?? value];
  });
  for (const value of selectedValues) {
    if (!available.includes(value)) entries.push([value, `${options.names?.[value] ?? value} (not in current scope)`]);
  }
  choices(id, entries, selectedValues);
}

function populate(definition) {
  byId("name").value = definition.name;
  byId("source").value = definition.source_id;
  byId("start").value = definition.window.start;
  byId("end").value = definition.window.end;
  byId("preset").value = "custom";
  choices("group", Object.entries(options.groups), [definition.group_by]);
  filterChoices("applications", options.applications, definition.application_ids);
  filterChoices("models", options.models, definition.model_ids);
  filterChoices("users", options.users, definition.identities.map(identity =>
    connected ? JSON.stringify(identity) : identity.user_id));
  byId("metrics").replaceChildren(...Object.entries(options.metrics).map(([metric, text]) => {
    const label = document.createElement("label");
    const input = document.createElement("input");
    input.type = "checkbox";
    input.value = metric;
    input.checked = definition.metrics.includes(metric);
    label.append(input, document.createTextNode(text));
    return label;
  }));
  sortChoices(definition.sort_by);
  byId("direction").value = definition.descending ? "desc" : "asc";
  byId("limit").value = definition.limit;
  invalidate();
}

function definition() {
  return {
    name: byId("name").value, source_id: byId("source").value,
    window: { start: byId("start").value, end: byId("end").value },
    application_ids: selectedValues("applications"), model_ids: selectedValues("models"),
    identities: selectedValues("users").map(value =>
      connected ? JSON.parse(value) : ({ user_id: value, login_type: "SYNTHETIC" })),
    group_by: byId("group").value, metrics: checkedMetrics(), sort_by: byId("sort").value,
    descending: byId("direction").value === "desc", limit: Number(byId("limit").value),
  };
}

async function loadViews() {
  views = await fetchJSON(`${api}/report-views`);
  choices("views", [["", "New custom view"], ...views.map(view =>
    [`${view.visibility}/${view.id}`, `${view.definition.name} (${view.visibility}, v${view.version})`])],
  selected ? [`${selected.visibility}/${selected.id}`] : [""]);
}

async function loadWorkspace() {
  selected = null;
  invalidate();
  options = await fetchJSON(`${api}/report-options?scope=${scope()}`);
  byId("source-status").textContent = `${options.source_status}${
    connected ? " Saved reports use model metadata only; database operations remain in Cost Explorer." : ""}`;
  const initial = structuredClone(options.default);
  if (reportContext) {
    if (reportContext.start && reportContext.end) {
      initial.window = { start: reportContext.start, end: reportContext.end };
    }
    if (reportContext.kind === "database") {
      byId("source-status").append(" Database-only Explorer filters are not applied here; only dates carry over.");
    } else if (reportContext["filter-kind"] === "resource" && reportContext["resource-filter"]) {
      initial.model_ids = [reportContext["resource-filter"]];
    } else if (reportContext["filter-kind"] === "application") {
      const application = reportContext.application || reportContext["resource-filter"];
      if (application) initial.application_ids = [application];
    }
  }
  populate(initial);
  await loadViews();
  byId("status").textContent = "Choose filters and columns, then run or save your view.";
}

async function act(action) {
  busy = true;
  controls();
  byId("error").hidden = true;
  try {
    await action();
  } catch (error) {
    if (connected && (error.status === 401 || error.code === "access_denied")) {
      clearNativeContext?.();
      invalidate();
      form.hidden = true;
      byId("views").replaceChildren();
      location.replace(through("/"));
    }
    byId("error").textContent = error instanceof Error ? error.message : "Unexpected workspace error";
    byId("error").hidden = false;
    byId("status").textContent = "Operation failed. No successful result is implied; reload stale views before saving.";
  } finally {
    busy = false;
    controls();
  }
}

function render(result) {
  const columns = result.definition.metrics;
  const display = (metric, value) => value === null ? "Unavailable"
    : metric === "recorded_cost_usd" ? money(value, 6) : String(value);
  const table = byId("results");
  table.replaceChildren();
  const caption = document.createElement("caption");
  caption.textContent = `${result.definition.name} - ${result.synthetic ? "synthetic sample" : "native usage"}`;
  table.append(caption);
  const appendRow = (parent, cells, heading = false) => {
    const row = document.createElement("tr");
    for (const text of cells) {
      const cell = document.createElement(heading ? "th" : "td");
      cell.textContent = text;
      row.append(cell);
    }
    parent.append(row);
  };
  const head = document.createElement("thead");
  appendRow(head, [options.groups[result.definition.group_by], ...columns.map(key => options.metrics[key])], true);
  table.append(head);
  const body = document.createElement("tbody");
  for (const group of result.groups) appendRow(body, [group.label, ...columns.map(key => display(key, group.values[key]))]);
  table.append(body);
  const foot = document.createElement("tfoot");
  appendRow(foot, ["All matching groups", ...columns.map(key => display(key, result.totals[key]))]);
  table.append(foot);
  byId("result-title").textContent = result.definition.name;
  byId("result-summary").textContent = `${result.matched_rows} message rows / ${result.groups.length} of ${result.total_groups} groups shown / ${document.body.dataset.zone || "UTC"} window`;
  const coverage = result.coverage;
  byId("coverage").textContent = `${coverage.unpriced_response_rows} unpriced responses / ${coverage.unattributed_rows} rows without full identity / completeness unknown. Missing token counts: input ${coverage.missing_input_token_rows}, output ${coverage.missing_output_token_rows}, cache read ${coverage.missing_cache_read_input_rows}, cache write ${coverage.missing_cache_creation_input_rows}, thinking ${coverage.missing_thinking_output_rows}.`;
  byId("status").textContent = "Report updated. Totals cover all matching groups, not only the displayed rows.";
}

async function save(visibility) {
  const existing = selected?.visibility === visibility ? selected : null;
  const id = existing?.id ?? crypto.randomUUID();
  selected = await fetchJSON(`${api}/report-views/${visibility}/${id}?expected_version=${existing?.version ?? 0}`,
    request("PUT", definition()));
  await loadViews();
  byId("status").textContent = `Saved ${visibility} view, version ${selected.version}.`;
}

form.addEventListener("input", invalidate);
form.addEventListener("change", invalidate);
byId("metrics").addEventListener("change", () => sortChoices());
form.addEventListener("submit", event => {
  event.preventDefault();
  act(async () => render(await fetchJSON(`${api}/reports/run?scope=${scope()}`, request("POST", definition()))));
});
for (const visibility of ["personal", "shared"]) {
  byId(`save-${visibility}`).addEventListener("click", () => {
    if (form.reportValidity()) act(() => save(visibility));
  });
}
byId("views").addEventListener("change", () => {
  selected = views.find(view => `${view.visibility}/${view.id}` === byId("views").value) ?? null;
  populate(selected?.definition ?? options.default);
  controls();
});
byId("new-view").addEventListener("click", () => {
  selected = null;
  byId("views").value = "";
  populate(options.default);
  controls();
});
byId("delete-view").addEventListener("click", () => act(async () => {
  await fetchJSON(`${api}/report-views/${selected.visibility}/${selected.id}?expected_version=${selected.version}`, request("DELETE"));
  selected = null;
  await loadViews();
  byId("status").textContent = "Saved view deleted. Report data was not deleted.";
}));
byId("person").addEventListener("change", () => act(async () => {
  invalidate();
  await fetchJSON(`/demo/persona/${byId("person").value}`, { method: "POST" });
  await loadWorkspace();
}));
byId("access").addEventListener("change", () => act(loadWorkspace));
byId("admin").addEventListener("click", () => act(async () => {
  await fetchJSON("/demo/pricing/session", { method: "POST" });
  admin = true;
  await loadWorkspace();
}));
byId("leave-admin").addEventListener("click", () => act(async () => {
  await fetchJSON("/demo/pricing/session", { method: "DELETE" });
  admin = false;
  byId("access").value = "personal";
  await loadWorkspace();
}));
byId("preset").addEventListener("change", () => {
  if (byId("preset").value === "custom") return;
  const end = options.default.window.end;
  const start = new Date(`${end}T00:00:00Z`);
  start.setUTCDate(start.getUTCDate() - 7);
  byId("end").value = end;
  byId("start").value = byId("preset").value === "week" ? start.toISOString().slice(0, 10) : options.default.window.start;
  invalidate();
});
for (const id of ["start", "end"]) byId(id).addEventListener("change", () => { byId("preset").value = "custom"; });
act(async () => {
  if (connected) {
    byId("workspace-badge").textContent = "CONNECTED SEMOSS METADATA / NOT A CLOUD INVOICE";
    byId("person").parentElement.hidden = true;
    byId("admin").hidden = true;
    byId("leave-admin").hidden = true;
    byId("access-note").textContent = "Your SEMOSS login controls access. Personal reports cannot expose another user's data.";
    byId("publishing-note").textContent = "Shared presets require SEMOSS admin and never widen a reader's permissions. Dates stay fixed until edited.";
    const stylesheet = document.createElement("link");
    stylesheet.rel = "stylesheet";
    stylesheet.href = through("/platform.css");
    document.head.append(stylesheet);
    choices("source", [["local", "Connected SEMOSS model metadata"]]);
    byId("preset").querySelector('[value="sample"]').textContent = "Current month";
    byId("preset").querySelector('[value="week"]').textContent = "Last 7 days";
    byId("access").querySelector('[value="shared"]').textContent = "All users (SEMOSS admin)";
    const session = await fetchJSON("/platform/session");
    csrf = session.csrf;
    admin = session.is_admin;
    const { mountShell, readContext, clearContext } = await import("./platform-workspace.js");
    reportContext = readContext(session);
    clearNativeContext = () => clearContext(session);
    if (admin && reportContext.scope === "shared") byId("access").value = "shared";
    document.querySelector("main > nav").remove();
    mountShell(session, { reports: true, logout: () => act(async () => {
      try { await fetchJSON("/platform/session", request("DELETE")); }
      finally {
        invalidate();
        form.hidden = true;
        byId("views").replaceChildren();
        clearNativeContext();
      }
      location.replace(through("/"));
    }) });
    byId("access").querySelector('[value="shared"]').disabled = !admin;
  } else {
    byId("workspace-badge").textContent = "SYNTHETIC WORKSPACE / NO REAL PLATFORM OR CLOUD CALLS";
    await fetchJSON("/demo/persona/alice", { method: "POST" });
  }
  await loadWorkspace();
});
