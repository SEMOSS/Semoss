import { byId, fetchJSON, money } from "./shared.js";

export const ms = value => value === null || value === undefined ? "Unavailable" : String(Math.round(Number(value) * 100) / 100);
// Reports count calendar days in the SEMOSS timezone; the server says which one at sign-in.
let reportZone = "UTC";
export const setReportZone = value => {
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: value });
    reportZone = value || "UTC";
  } catch { reportZone = "UTC"; }
  document.body.dataset.zone = reportZone;
};
export const zoneName = () => reportZone;
export const when = value => {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? String(value)
    : `${new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeStyle: "short", timeZone: reportZone }).format(date)} ${reportZone}`;
};
// Today, and the usual date ranges, as calendar days in the report timezone ("YYYY-MM-DD").
export function defaultDays() {
  const [year, month, day] = new Intl.DateTimeFormat("en-CA", {
    timeZone: reportZone, year: "numeric", month: "2-digit", day: "2-digit",
  }).format(new Date()).split("-").map(Number);
  const iso = (y, m, d) => new Date(Date.UTC(y, m - 1, d)).toISOString().slice(0, 10);
  return {
    today: iso(year, month, day), monthStart: iso(year, month, 1),
    tomorrow: iso(year, month, day + 1), nextMonth: iso(year, month + 1, 1),
  };
}
export const amount = value => value === null || value === undefined ? "Unavailable" : money(value, 6);
// A headline figure: cents from a dollar up, four places below it so a small cost is not shown as $0.00.
// Tables keep the exact six places.
export const headline = value => value === null || value === undefined ? "Unavailable"
  : money(value, Math.abs(Number(value)) >= 1 ? 2 : 4);
// Show a SEMOSS name when one is known, keeping the raw ID as hover text.
export function named(names, id, none = "Unassigned (not inferred)") {
  if (!id) return none;
  const label = names?.[id];
  if (!label) return id;
  const span = document.createElement("span");
  span.textContent = label;
  span.title = `ID: ${id}`;
  return span;
}

// Application dropdown text: the SEMOSS name, with a short ID only where two names collide.
export function applicationOptions(items) {
  const counts = new Map();
  for (const item of items) counts.set(item.name, (counts.get(item.name) ?? 0) + 1);
  return items.map(item => {
    const entry = Object.assign(document.createElement("option"), {
      value: item.id,
      textContent: counts.get(item.name) > 1 ? `${item.name} (…${item.id.slice(-6)})` : item.name,
    });
    entry.title = `ID: ${item.id}`;
    return entry;
  });
}

export const option = (value, label) => Object.assign(document.createElement("option"), { value, textContent: label });

export const callPlatform = (path, csrf, method = "GET", body) => fetchJSON(`/platform/${path}`, {
  method, headers: { "Content-Type": "application/json", "X-Cost-CSRF": csrf },
  ...(body === undefined ? {} : { body: JSON.stringify(body) }),
});

// A mistake in what the user typed or left empty: nothing reached the server, so the status line
// must not suggest an operation failed.
export class InputError extends Error {}

// The Start and End dates every sync and report needs. Say so plainly when one is empty,
// rather than sending the request and showing a generic failure.
export function readWindow() {
  const start = byId("start").value;
  const end = byId("end").value;
  if (!start || !end) throw new InputError("Choose a start date and an end date first.");
  return { start, end };
}

export async function withFeedback(action, setBusy) {
  setBusy(true);
  byId("error").hidden = true;
  try {
    await action();
  } catch (error) {
    byId("error").textContent = error instanceof Error ? error.message : "Operation failed";
    byId("error").hidden = false;
    byId("status").textContent = error instanceof InputError
      ? "Nothing was sent."
      : "Operation failed. No success or zero cost is implied.";
  } finally {
    setBusy(false);
  }
}

export function table(id, headings, rows, empty = "No matching records. Financial amounts are not assumed to be zero.") {
  const target = byId(id);
  target.replaceChildren();
  const head = target.createTHead().insertRow();
  headings.forEach(text => {
    const cell = document.createElement("th");
    cell.textContent = text;
    head.append(cell);
  });
  const body = target.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    for (const value of values) {
      const cell = row.insertCell();
      if (value instanceof Node) cell.append(value);
      else cell.textContent = String(value);
    }
  }
  if (!rows.length) {
    const cell = body.insertRow().insertCell();
    cell.colSpan = headings.length;
    cell.textContent = empty;
  }
}

export function cards(target, values) {
  target.replaceChildren(...values.map(([label, value, open]) => {
    const card = document.createElement("div");
    card.className = "cost-card";
    const heading = document.createElement("span");
    heading.textContent = label;
    const text = document.createElement("strong");
    text.textContent = value;
    card.append(heading, text);
    if (open) {
      card.classList.add("actionable");
      card.tabIndex = 0;
      card.setAttribute("role", "link");
      card.setAttribute("aria-label", `${label}: ${value}. Open matching items in Cost Explorer.`);
      const hint = document.createElement("small");
      hint.textContent = "Open in Explorer";
      card.append(hint);
      card.addEventListener("click", open);
      card.addEventListener("keydown", event => {
        if (event.key === "Enter" || event.key === " ") { event.preventDefault(); open(); }
      });
    }
    return card;
  }));
}

function groupLabel(row) {
  const ids = (row.key ?? []).filter(Boolean);
  if (!ids.length || ids.join(" / ") === row.label) return row.label;
  const span = document.createElement("span");
  span.textContent = row.label;
  span.title = `ID: ${ids.join(" / ")}`;
  return span;
}

export function renderUsage(result, explain, showUser = false) {
  const totals = result.totals;
  cards(byId("totals"), [
    ["Known recorded model costs", amount(totals.recorded_usd)],
    ["Known usage estimates", amount(totals.estimated_usd)],
    ["Logged operations", String(totals.events)],
    ["Unpriced operations", String(totals.unpriced_events)],
  ]);
  table("groups", ["Group", "Operations", "Recorded USD", "Estimated USD", "Query ms", "Failures", "Unpriced"],
    result.groups.map(row => [groupLabel(row), row.totals.events, amount(row.totals.recorded_usd),
      amount(row.totals.estimated_usd), ms(row.totals.query_ms),
      row.totals.failures, row.totals.unpriced_events]));
  table("events", [`Time (${reportZone})`, ...(showUser ? ["User / login type"] : []),
    "Application", "Type / resource", "Input tokens", "Output tokens", "Elapsed ms",
    "Status", "Cost basis", "Known USD", "Trace"], result.events.map(row => {
    const event = row.event;
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = "Explain cost";
    button.addEventListener("click", () => explain(event));
    const resource = document.createElement("span");
    resource.append(`${event.kind}: `, named(result.names, event.resource_id, "Unavailable"));
    return [event.occurred_at,
      ...(showUser ? [`${event.user_id ?? "Unassigned"} / ${event.login_type ?? "Unavailable"}`] : []),
      named(result.names, event.application_id), resource,
      event.kind === "model" ? event.input_tokens ?? "Unavailable" : "Not applicable",
      event.kind === "model" ? event.output_tokens ?? "Unavailable" : "Not applicable",
      ms(event.duration_ms),
      event.failed === null ? "Unavailable" : event.failed ? "Failed" : "Succeeded",
      row.valuation.basis, amount(row.valuation.amount_usd), button];
  }));
}

const DRIVER_LABELS = { resource: "Biggest resources", application: "Biggest applications", user: "Biggest users" };

// The largest known contributors to a budget; unpriced operations are not counted as zero.
export function renderDrivers(drivers) {
  const box = document.createElement("div");
  box.className = "drivers";
  for (const dimension of ["resource", "application", "user"]) {
    const items = drivers.filter(driver => driver.dimension === dimension);
    if (!items.length) continue;
    const row = document.createElement("p");
    row.className = "driver-row";
    const label = document.createElement("strong");
    label.textContent = `${DRIVER_LABELS[dimension]}: `;
    // an application SEMOSS no longer lists has no name to show: say so instead of a bare id
    const named = item => item.name ?? (item.id == null ? "Not attributed"
      : dimension === "application" ? `an application SEMOSS no longer lists (${String(item.id).slice(0, 8)})` : item.id);
    row.append(label, items.map(item =>
      `${named(item)} ${amount(item.amount_usd)} (${item.share_percent}%)`).join("; "));
    box.append(row);
  }
  return box;
}

// One plain sentence about where a budget is heading, or why that is not known yet.
export function paceText(budget) {
  if (budget.pace === "over_budget") return "Known spend has reached the limit.";
  if (budget.pace === "will_run_out") {
    const early = budget.days_early >= 1
      ? `${budget.days_early} day${budget.days_early === 1 ? "" : "s"} before the window ends`
      : "on the last day of the window";
    return `At this pace the budget runs out on ${budget.runs_out_on} (${reportZone}), ${early}.`;
  }
  if (budget.pace === "on_pace") return `On pace to finish at about ${amount(budget.projected_usd)} of ${amount(budget.limit_usd)}.`;
  return "Pace is not available yet: it needs at least a day of fully priced usage.";
}

const ALERT_KINDS = {
  threshold: "Threshold reached", over_budget: "Over budget", projected_overrun: "Projected overrun",
  missing_price: "Unpriced usage", insufficient_data: "Not enough data",
};

// ``budgetNames`` maps a budget id to its name; without one the id is shown.
export function renderAlerts(alerts, acknowledge, budgetNames = {}) {
  // An alert that is resolved is history. The same budget and kind recur once per version of the
  // controls, so only the latest of each is kept, and all of them sit in a closed section.
  const active = alerts.filter(alert => !alert.resolved);
  const latest = new Map();
  for (const alert of alerts.filter(item => item.resolved)) {
    const key = `${alert.budget_id}/${alert.kind}`;
    const seen = latest.get(key);
    if (!seen || String(alert.evaluated_at) > String(seen.evaluated_at)) latest.set(key, alert);
  }
  const history = [...latest.values()];
  const draw = alert => {
    const box = document.createElement("article");
    box.className = "alert-card";
    const heading = document.createElement("strong");
    heading.textContent = `${ALERT_KINDS[alert.kind] ?? alert.kind.replaceAll("_", " ")}: ${budgetNames[alert.budget_id] ?? alert.budget_id}`;
    heading.title = `Budget ${alert.budget_id}, controls version ${alert.controls_version}`;
    const text = document.createElement("p");
    text.textContent = `${alert.resolved ? "Resolved / historical. " : "Active. "}${alert.message} Known: ${amount(alert.observed_usd)}. Projected: ${amount(alert.projected_usd)}.`;
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = alert.acknowledged ? "Acknowledged" : "Acknowledge";
    button.dataset.acknowledged = String(alert.acknowledged);
    button.disabled = alert.acknowledged;
    button.addEventListener("click", () => acknowledge(alert.id));
    box.append(heading, text);
    if (alert.drivers?.length) box.append(renderDrivers(alert.drivers));
    box.append(button);
    return box;
  };
  const shown = active.map(draw);
  if (history.length) {
    const closed = document.createElement("details");
    const summary = document.createElement("summary");
    summary.textContent = `Resolved or historical alerts (${history.length}, the latest of each kind per budget)`;
    closed.append(summary, ...history.map(draw));
    shown.push(closed);
  }
  byId("alerts").replaceChildren(...shown);
  if (!alerts.length) byId("alerts").textContent =
    "No authorized saved alerts. This does not prove usage is within budget; an administrator must evaluate current data.";
}
