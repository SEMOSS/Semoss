import { byId, fetchJSON, HTTPError, through } from "./shared.js";
import {
  amount, callPlatform, cards, defaultDays, named, readWindow, setReportZone, withFeedback, zoneName,
} from "./platform-ui.js";

const state = { session: null };
const text = (tag, value, className = "") => Object.assign(document.createElement(tag), { textContent: value, className });
const busy = on => document.querySelectorAll("input,button,select").forEach(control => { control.disabled = on; });
const act = action => withFeedback(action, busy);

function showSignIn(message) {
  state.session = null;
  byId("view").hidden = true;
  byId("sign-in").hidden = false;
  byId("status").textContent = message;
  byId("password").value = "";
}

// A 401 anywhere means the 15 minute session ended; ask for the password again in place.
const guarded = async call => {
  try { return await call(); } catch (error) {
    if (error instanceof HTTPError && error.status === 401) { showSignIn("Your session ended. Sign in again."); return null; }
    throw error;
  }
};

const dash = value => value === null || value === undefined ? "Unavailable" : String(value);
const larger = totals => Math.max(Number(totals.recorded_usd ?? 0), Number(totals.estimated_usd ?? 0));

function metrics(totals) {
  return [amount(totals.recorded_usd), amount(totals.estimated_usd), String(totals.events),
    String(totals.unpriced_events), String(totals.failures)];
}
const METRIC_HEADS = ["Recorded USD", "Estimated USD", "Operations", "Unpriced", "Failures"];

function userTable(application) {
  const box = document.createElement("div");
  const grid = document.createElement("table");
  grid.append(Object.assign(document.createElement("caption"), { textContent: `Users in ${application.label}` }));
  const head = grid.createTHead().insertRow();
  for (const heading of ["User", "Login type", ...METRIC_HEADS, "Share of application"]) head.append(text("th", heading));
  const body = grid.createTBody();
  const whole = larger(application.totals);
  for (const user of application.users) {
    const row = body.insertRow();
    row.insertCell().textContent = user.user_id ?? "Unattributed";
    row.insertCell().textContent = user.login_type ?? "Unavailable";
    for (const value of metrics(user.totals)) row.insertCell().textContent = value;
    row.insertCell().textContent = whole > 0 ? `${((larger(user.totals) / whole) * 100).toFixed(1)}%` : "Unavailable";
  }
  box.append(grid);
  if (application.total_users > application.users.length) {
    box.append(text("p", `Showing the ${application.users.length} biggest of ${application.total_users} users.`, "note"));
  }
  return box;
}

function render(result, admin) {
  cards(byId("totals"), [
    ["Known recorded model costs", amount(result.totals.recorded_usd)],
    ["Known usage estimates", amount(result.totals.estimated_usd)],
    ["Logged operations", String(result.totals.events)],
    ["Applications", String(result.total_applications)],
    [admin ? "Users" : "Your login", admin ? String(result.total_users) : "1"],
    ["Failures", String(result.totals.failures)],
  ]);
  const grid = byId("applications");
  grid.replaceChildren();
  grid.append(Object.assign(document.createElement("caption"), {
    textContent: admin ? "Usage by application, with every user behind it" : "Your usage by application",
  }));
  const head = grid.createTHead().insertRow();
  for (const heading of ["Application", ...METRIC_HEADS, "Users"]) head.append(text("th", heading));
  if (!result.applications.length) {
    const cell = grid.createTBody().insertRow().insertCell();
    cell.colSpan = METRIC_HEADS.length + 2;
    cell.textContent = "No usage in these dates. Costs are not assumed to be zero; an administrator may need to import data.";
  }
  result.applications.forEach((application, index) => {
    const body = grid.createTBody();
    const row = body.insertRow();
    const detail = body.insertRow();
    detail.hidden = true;
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "link-button";
    toggle.setAttribute("aria-expanded", "false");
    toggle.setAttribute("aria-controls", `users-${index}`);
    const label = application.application_id === null ? "[unassigned]"
      : named(result.names, application.application_id, application.label);
    toggle.append("\u25B8 ", label);
    toggle.addEventListener("click", () => {
      const open = toggle.getAttribute("aria-expanded") !== "true";
      toggle.setAttribute("aria-expanded", String(open));
      toggle.firstChild.textContent = open ? "\u25BE " : "\u25B8 ";
      detail.hidden = !open;
    });
    row.insertCell().append(toggle);
    for (const value of metrics(application.totals)) row.insertCell().textContent = value;
    row.insertCell().textContent = String(application.total_users);
    const cell = detail.insertCell();
    detail.id = `users-${index}`;
    cell.colSpan = METRIC_HEADS.length + 2;
    cell.append(userTable(application));
  });
  byId("notes").replaceChildren(...result.notes.map(note => text("li", note)));
  const shown = result.applications.length;
  byId("status").textContent = shown < result.total_applications
    ? `Showing the ${shown} biggest of ${result.total_applications} applications. Dates are ${zoneName()} calendar days.`
    : `${result.total_applications} application${result.total_applications === 1 ? "" : "s"}. Dates are ${zoneName()} calendar days.`;
}

async function load() {
  const { start, end } = readWindow();
  const session = state.session;
  const admin = session.is_admin;
  const kind = byId("kind").value || null;
  const result = await guarded(() => callPlatform(
    `usage/applications?scope=${admin ? "shared" : "personal"}`, session.csrf, "POST",
    { window: { start, end }, kind },
  ).catch(error => {
    if (!(error instanceof HTTPError) || error.status !== 409) throw error;
    return { unsynced: true };
  }));
  if (result?.unsynced) {
    byId("applications").replaceChildren();
    byId("notes").replaceChildren();
    byId("status").textContent = admin
      ? "No usage has been read from SEMOSS yet. Open the full cost center to run the first sync."
      : "No usage has been read from SEMOSS yet. Ask an administrator to run the first sync.";
  } else if (result) render(result, admin);
}

function enter(session) {
  state.session = session;
  byId("logout").hidden = session.shared_login === true;
  setReportZone(session.timezone);
  byId("sign-in").hidden = true;
  byId("view").hidden = false;
  byId("view-title").textContent = session.is_admin ? "Cost by application and user" : "Your cost by application";
  byId("view-scope").textContent = session.is_admin
    ? "As a SEMOSS administrator you see every application and every user."
    : "You see your own usage, in the applications you can open.";
  byId("full-link").href = through(session.is_admin ? "/admin" : "/my-costs");
  if (!byId("start").value) {
    const days = defaultDays();
    byId("start").value = days.monthStart;
    byId("end").value = days.tomorrow;
  }
  return load();
}

byId("login-form").addEventListener("submit", event => {
  event.preventDefault();
  const credentials = { username: byId("username").value, password: byId("password").value };
  byId("password").value = "";
  act(async () => enter(await fetchJSON("/platform/login", {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(credentials),
  })));
});
byId("filters").addEventListener("submit", event => { event.preventDefault(); act(load); });
byId("logout").addEventListener("click", () => act(async () => {
  await callPlatform("session", state.session.csrf, "DELETE");
  showSignIn("Signed out.");
}));

act(async () => {
  const response = await fetch(through("/platform/session"));
  if (response.status === 401) {
    await response.text();
    return showSignIn("Sign in with your SEMOSS account to see costs.");
  }
  if (!response.ok) throw new Error(`SEMOSS session could not be verified (${response.status}); sign in again.`);
  await enter(await response.json());
});
