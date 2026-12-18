import { byId } from "./shared.js";
import { amount, callPlatform, option, renderAlerts, renderUsage, table, withFeedback } from "./platform-ui.js";
import { mountWorkspace, usageQuery } from "./platform-workspace.js";

let csrf = "";
let offset = 0;
let nextOffset = null;
let applicationOffset = null;
let workspace = null;
const limit = 50;
const windowValue = () => ({ start: byId("start").value, end: byId("end").value });
const controls = busy => {
  byId("workspace").setAttribute("aria-busy", String(busy));
  document.querySelectorAll("button,input,select").forEach(control => {
    control.disabled = busy || control.dataset.acknowledged === "true";
  });
  byId("previous").disabled = busy || offset === 0;
  byId("next").disabled = busy || nextOffset === null;
  byId("applications-next").disabled = busy || applicationOffset === null;
};
const act = action => withFeedback(action, controls);

function invalidate() {
  for (const id of ["totals", "groups", "events", "trace", "shares"]) byId(id).replaceChildren();
  byId("trace").hidden = true;
  byId("pagination").textContent = "";
  offset = 0;
  nextOffset = null;
  controls(false);
}
function clearPrivate() {
  workspace?.clear();
  invalidate();
  byId("workspace").hidden = true;
  byId("alerts").replaceChildren();
  byId("identity").textContent = "";
  byId("application").replaceChildren();
  csrf = "";
}
async function api(path, method = "GET", body) {
  try {
    return await callPlatform(path, csrf, method, body);
  } catch (error) {
    if (error.status === 401 || error.code === "access_denied") {
      clearPrivate();
      location.replace("/");
    }
    throw error;
  }
}
async function applications(append = false) {
  const params = new URLSearchParams({ search: byId("application-search").value,
    offset: String(append ? applicationOffset : 0), limit: "25" });
  const result = await api(`applications?${params}`);
  if (!append) byId("application").replaceChildren(option("", "All my authorized usage"));
  const existing = new Set([...byId("application").options].map(item => item.value));
  for (const item of result.applications) {
    if (!existing.has(item.id)) byId("application").append(option(item.id, `${item.name} (${item.id})`));
  }
  applicationOffset = result.next_offset;
}
async function alerts() {
  renderAlerts(await api("alerts"), id => act(async () => {
    await api(`alerts/${encodeURIComponent(id)}/acknowledge`, "POST");
    await alerts();
  }));
}
async function report() {
  const result = await api("usage", "POST", {
    ...usageQuery(), limit, offset,
  });
  renderUsage(result, event => act(async () => {
    byId("trace").textContent = JSON.stringify(
      await api(`trace/${event.kind}/${encodeURIComponent(event.event_id)}`), null, 2);
    byId("trace").hidden = false;
  }));
  nextOffset = result.next_offset;
  byId("pagination").textContent = `${offset + (result.events.length ? 1 : 0)}-${
    offset + result.events.length} of ${result.total_events} authorized items. Totals cover all items.`;
  byId("status").textContent = `Report updated: ${result.total_events} authorized operations. ${
    result.totals.unassigned_applications} lack application attribution. Source coverage remains unknown.`;
}

byId("usage-form").addEventListener("submit", event => {
  event.preventDefault();
  invalidate();
  act(async () => { await report(); await workspace.refresh(); });
});
byId("usage-form").addEventListener("change", invalidate);
byId("resource-filter").addEventListener("input", invalidate);
byId("application-search-form").addEventListener("submit", event => {
  event.preventDefault();
  invalidate();
  act(async () => { await applications(); workspace?.invalidate(); });
});
byId("applications-next").addEventListener("click", () => act(() => applications(true)));
byId("next").addEventListener("click", () => {
  if (nextOffset !== null) { offset = nextOffset; act(report); }
});
byId("previous").addEventListener("click", () => { offset = Math.max(0, offset - limit); act(report); });
byId("refresh-alerts").addEventListener("click", () => act(alerts));
byId("allocate").addEventListener("click", () => act(async () => {
  const result = await api("allocations", "POST", windowValue());
  table("shares", ["Pool", "Allocated USD", "Method", "Controls version"],
    result.shares.map(row => [row.pool_id, amount(row.amount_usd), row.method, row.controls_version]));
}));
byId("logout").addEventListener("click", () => act(async () => {
  try { await api("session", "DELETE"); }
  finally { clearPrivate(); }
  location.replace("/");
}));
const today = new Date();
byId("start").value = new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), 1)).toISOString().slice(0, 10);
byId("end").value = new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate() + 1)).toISOString().slice(0, 10);
act(async () => {
  const session = await api("session");
  csrf = session.csrf;
  byId("identity").textContent = `${session.identity.user_id} / ${session.identity.login_type}`;
  byId("admin-link").hidden = !session.is_admin;
  await applications();
  await alerts();
  workspace = mountWorkspace(session, {
    api, act, report: async () => { offset = 0; await report(); },
  });
  const summary = await workspace.refresh();
  if (summary?.usage) await report();
  byId("workspace").hidden = false;
  byId("status").textContent = "Connected. Your personal report uses current SEMOSS application permissions.";
});
