import { byId } from "./shared.js";
import { amount, cards, option, paceText, readWindow, renderDrivers, setReportZone, table, when, zoneName } from "./platform-ui.js";

const shownName = (names, id) => names?.[id] ?? id;

const pages = [
  ["home", "Home", "A clear view of your usage, cost evidence and next steps.", "M3 10 12 3l9 7v11h-6v-7H9v7H3Z"],
  ["explorer", "Cost Explorer", "Follow a cost from its daily trend to the operation that produced it.", "M4 20V10m8 10V4m8 16v-7"],
  ["reports", "Reports", "Build and save model-usage views without changing anyone's permissions.", "M5 3h10l4 4v14H5Zm4 6h6m-6 4h6m-6 4h6"],
  ["integrations", "Integrations", "See what is connected, what was imported and what is not available.", "M8 3v5m8-5v5M5 8h14v4a7 7 0 0 1-14 0Zm7 11v3"],
  ["budgets", "Budgets", "Track known costs against a declared limit. Alerts are not spending caps.", "M3 6h18v14H3Zm0 4h18m-6 5h3"],
  ["commitments", "Commitments", "Track declared obligations and their terms, separately from usage costs.", "M7 3h10v4H7Zm-2 2H3v17h18V5h-2M7 12h10M7 17h7"],
  ["optimizations", "Optimizations", "Turn observed pricing, reliability and attribution gaps into reviewable actions.", "M13 2 4 14h7l-1 8 10-13h-7Z"],
  ["secure", "Secure", "Understand access and collection boundaries. Configuration is not certification.", "M12 2 3 6v6c0 5 9 10 9 10s9-5 9-10V6Zm-4 10 3 3 5-6"],
];
const aliases = { usage: "explorer", items: "explorer", allocation: "explorer", forecast: "explorer", rates: "integrations", access: "secure" };
const contextIds = ["start", "end", "scope", "group", "kind", "filter-kind", "resource-filter", "application", "issue", "chart-basis"];
const contextKey = session => `semoss-cost-context:${JSON.stringify(session.identity)}:${
  location.pathname === "/admin" || (location.pathname === "/native-reports" && session.is_admin) ? "admin" : "personal"}`;
const text = (tag, value, className = "") => Object.assign(document.createElement(tag), { textContent: value, className });
const displayState = value => value.replaceAll("_", " ").replace(/^\w/, letter => letter.toUpperCase());
const dollars = value => new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(Number(value));
const providerLabel = { aws: "AWS", azure: "Azure", gcp: "GCP", local: "Local", other: "Other" };
const twoLines = (main, sub) => {
  const cell = document.createElement("div");
  cell.append(text("strong", main), document.createElement("br"), text("small", sub, "cell-sub"));
  return cell;
};
const link = (label, href) => Object.assign(document.createElement("a"), { textContent: label, href });

function storageNotice(message) {
  const notice = byId("filter-notice") ?? byId("status");
  notice.textContent = message;
}

export function readContext(session) {
  try {
    const saved = JSON.parse(sessionStorage.getItem(contextKey(session)) ?? "{}");
    if (!saved || typeof saved !== "object" || Object.values(saved).some(value => typeof value !== "string")) {
      throw new SyntaxError("Invalid saved context");
    }
    return saved;
  } catch (error) {
    if (!(error instanceof SyntaxError || error instanceof DOMException)) throw error;
    storageNotice("Saved filters could not be restored. Choose your report settings again.");
    return {};
  }
}

export function clearContext(session) {
  try {
    for (const role of ["admin", "personal"]) {
      sessionStorage.removeItem(`semoss-cost-context:${JSON.stringify(session.identity)}:${role}`);
    }
  } catch (error) {
    if (!(error instanceof DOMException)) throw error;
    storageNotice("Browser storage could not be cleared. Close this tab after signing out.");
  }
}

const insightIssue = { pricing: "unpriced", reliability: "failed", attribution: "unassigned_application" };

export function usageQuery() {
  const filterKind = byId("filter-kind").value;
  const value = filterKind === "application" && byId("application")
    ? byId("application").value : byId("resource-filter").value.trim();
  return {
    window: { start: byId("start").value, end: byId("end").value },
    group_by: byId("group").value,
    kind: byId("kind").value || null,
    issue: byId("issue").value || null,
    filter: value ? { kind: filterKind, id: value } : { kind: "deployment" },
  };
}

export function mountShell(session, { reports = false, logout } = {}) {
  setReportZone(session.timezone);
  document.documentElement.classList.add("connected-theme");
  document.body.classList.add("cost-workspace");
  const admin = session.is_admin && (reports || location.pathname === "/admin");
  const base = admin ? "/admin" : "/my-costs";
  const available = pages.filter(([id]) => id !== "commitments" || admin);
  const sidebar = document.createElement("aside");
  sidebar.className = "workspace-sidebar";
  const brand = link("", `${base}#home`);
  brand.className = "workspace-brand";
  brand.append(text("span", "S", "brand-mark"), text("strong", "SEMOSS"),
    text("span", "Cost workspace", "brand-caption"));
  const nav = document.createElement("nav");
  nav.setAttribute("aria-label", "Cost workspace");
  for (const [id, label, , path] of available) {
    const anchor = link("", id === "reports" ? "/native-reports" : `${base}#${id}`);
    anchor.dataset.nav = id;
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("aria-hidden", "true");
    const icon = document.createElementNS(svg.namespaceURI, "path");
    icon.setAttribute("d", path);
    svg.append(icon);
    anchor.append(svg, text("span", label));
    nav.append(anchor);
  }
  const foot = document.createElement("div");
  foot.className = "sidebar-foot";
  foot.append(text("span", admin ? "Administrator workspace" : "Personal workspace", "role-label"));
  const legacyNav = byId("workspace-nav");
  if (legacyNav) {
    foot.append(...legacyNav.childNodes);
    legacyNav.remove();
  } else if (logout && !session.shared_login) {
    const button = text("button", "Sign out");
    button.id = "logout";
    button.type = "button";
    button.addEventListener("click", logout);
    foot.append(button);
  }
  foot.append(text("p", "Metadata, not a cloud bill.", "note"));
  sidebar.append(brand, nav, foot);
  // The user signed in to SEMOSS, not to this add-on, so SEMOSS owns the sign-out.
  if (session.shared_login) foot.querySelector("#logout")?.remove();
  document.querySelector("main").before(sidebar);
  const heading = document.querySelector("header h1");
  heading.id = "page-title";
  heading.tabIndex = -1;
  const description = document.querySelector("header .muted");
  document.querySelector("header .eyebrow").textContent = "SEMOSS / COST WORKSPACE";
  const badge = document.querySelector("header .demo-badge");
  badge.replaceChildren(text("strong", "CONNECTED SEMOSS METADATA"), text("span", "Not a provider invoice"));
  const active = () => {
    const fragment = location.hash.slice(1);
    const id = reports ? "reports" : aliases[fragment] ?? fragment;
    const page = available.find(item => item[0] === id) ?? available[0];
    heading.textContent = page[1];
    description.textContent = page[2];
    document.title = `SEMOSS Cost | ${page[1]}`;
    nav.querySelectorAll("a").forEach(anchor => {
      if (anchor.dataset.nav === page[0]) anchor.setAttribute("aria-current", "page");
      else anchor.removeAttribute("aria-current");
    });
    document.querySelectorAll("[data-page]").forEach(section => {
      section.hidden = section.dataset.off === "true" || !section.dataset.page.split(" ").includes(page[0]);
    });
    const filters = byId("context-details");
    if (filters) filters.open = page[0] === "explorer" || page[0] === "integrations";
    if (aliases[fragment]) byId(fragment)?.scrollIntoView({ block: "start" });
    return page[0];
  };
  window.addEventListener("hashchange", () => { active(); heading.focus({ preventScroll: true }); });
  active();
  return { active, admin };
}

function panel(page, markup, className = "") {
  const section = document.createElement("section");
  section.dataset.page = page;
  section.className = `panel pricing-section ${className}`;
  section.innerHTML = markup;
  return section;
}

export function mountWorkspace(session, { api, act, saveItem, removeItem, report }) {
  const admin = location.pathname === "/admin";
  const container = byId("workspace");
  const home = panel("home", `
    <div class="section-heading"><div><p class="eyebrow">YOUR COST PICTURE</p>
      <h2>Understand first. Act with confidence.</h2></div><a href="#explorer">Explore usage</a></div>
    <p id="home-coverage" class="note"></p>
    <div id="home-metrics" class="cost-cards"></div>
    <p class="note">Recorded amounts and usage estimates are separate, potentially partial views.
      <a href="#allocation">Calculate infrastructure shares</a> separately; never add overlapping expenses.</p>
    <div class="next-steps"><a href="#optimizations"><strong>Review data gaps</strong><span>Evidence-backed next steps</span></a>
      <a href="#budgets"><strong>Check your budgets</strong><span>Known costs against declared limits</span></a>
      <a href="#secure"><strong>Understand access</strong><span>Permissions and collection boundaries</span></a></div>`);
  container.prepend(home);
  const dailyPanel = panel("home explorer", `
    <div class="section-heading"><h2>Daily activity</h2><label>Chart measure<select id="chart-basis">
      <option value="events">Logged operations</option><option value="recorded_usd">Recorded model USD</option>
      <option value="estimated_usd">Usage estimate USD</option></select></label></div>
    <div id="home-chart"></div>
    <p class="note">Only observed days are plotted. Missing days and amounts are unavailable, not zero.
      Select an observed day to open its itemized costs.</p>
    <details><summary>Daily values</summary><div class="report-table"><table id="timeline-table"></table></div></details>`);
  home.after(dailyPanel);
  dailyPanel.after(panel("explorer", `
    <div class="section-heading"><h2>Compare models</h2><label>Sort by<select id="model-sort">
      <option value="model_id">Model name</option><option value="responses">Responses</option>
      <option value="recorded">Recorded cost per response</option><option value="latency">Median latency</option>
      <option value="unanswered">Unanswered share</option></select></label></div>
    <p class="note">Cost, latency and unanswered requests for each model in the report context above.
      This is descriptive usage metadata: it does not rank models or measure answer quality, and applications
      may use models for different tasks. Unanswered requests are not proven failures.</p>
    <div class="report-table"><table id="model-compare"></table></div>
    <ul id="model-compare-notes" class="note"></ul>`));
  const integrations = panel("integrations", `
    <div class="section-heading"><h2>Connections &amp; source health</h2><span class="status-chip">Manual sync</span></div>
    <p class="note">A successful connection is not proof of complete billing data. Imports use the report dates above.</p>
    <div id="connection-cards" class="connection-grid"></div>
    <div id="sync-actions" class="toolbar"></div>
    <p class="note">AWS, Azure and GCP billing collectors are not implemented. Provider names above are capability
      boundaries, not active accounts. Local hardware costs require declared rates or infrastructure pools.</p>`);
  container.prepend(integrations);
  if (admin) {
    for (const id of ["sync-model", "sync-database"]) byId("sync-actions").append(byId(id));
    byId("sync-actions").append(byId("open-day").closest("label"));
    byId("sync-actions").append(byId("connection"));
  } else {
    byId("sync-actions").replaceWith(text("p", "Only SEMOSS administrators can sync metadata or manage connections.", "note"));
  }
  container.prepend(panel("secure", `
    <h2>Access &amp; collection readiness</h2>
    <p class="note">These checks describe this plugin's configuration, not an external audit, risk score or compliance certification.</p>
    <div id="governance-checks" class="check-list"></div>`));
  container.prepend(panel("optimizations", `
    <div class="section-heading"><h2>Evidence to action</h2><label>Review status<select id="insight-status">
      <option value="">All statuses</option><option value="open">Open</option><option value="reviewing">Reviewing</option>
      <option value="planned">Planned</option><option value="approved">Approved</option><option value="implemented">Implemented</option>
      <option value="verified">Verified</option><option value="dismissed">Dismissed</option></select></label></div>
    <p class="note">These findings identify data quality and reliability work, not verified savings.
      No purchases, resource changes or automatic remediation are performed.
      Approved, implemented and verified steps need an owner; verified also needs written evidence, not a savings claim.
      Reviews are scoped to reporting access, filters, resource/type and dates.</p>
    <div id="insights" class="insight-list"></div>`));
  const progress = panel("budgets", `
    <h2>Budget progress</h2><p class="note">Each budget uses its own dates and cost basis, independently of Explorer filters.
      Known costs can be partial. Account-level budgets can include earlier usage for applications no longer accessible.</p>
    <div id="budget-progress" class="budget-grid"></div>`);
  container.prepend(progress);
  if (admin) {
    container.prepend(panel("commitments", `
      <h2>Declared obligations</h2>
      <p class="note">Manual planning records, not provider reservations or purchases. The window amount is calendar-prorated;
        do not add it to overlapping usage, allocations or invoices. Savings and utilization are not measured.</p>
      <div class="report-table"><table id="commitments-table"></table></div>
      <details id="commitment-editor"><summary>Add or edit a declaration</summary>
        <form id="commitment-form"><div class="form-grid">
          <label>Declaration ID<input id="commitment-id" required pattern="[A-Za-z0-9][A-Za-z0-9_-]{0,99}"></label>
          <label>Declaration name<input id="commitment-name" required maxlength="512"></label>
          <label>Provider<select id="commitment-provider"><option value="local">Locally hosted</option>
            <option value="aws">AWS</option><option value="azure">Azure</option><option value="gcp">GCP</option>
            <option value="other">Other</option></select></label>
          <label>Monthly obligation (USD)<input id="commitment-amount" type="number" min="0" max="1000000000" step="0.000001" required></label>
          <label>Term start<input id="commitment-start" type="date" required></label>
          <label>Term end (exclusive)<input id="commitment-end" type="date" required></label>
          <label>Resource ID (optional)<input id="commitment-resource" maxlength="512"></label>
          <label>Evidence / assumption<input id="commitment-note" maxlength="512" required></label>
        </div><div class="toolbar"><button type="submit">Save commitment</button>
          <button type="reset">Clear declaration form</button></div></form></details>
      <p class="note">Deleting a current declaration does not erase the versioned control history.</p>`));
  }
  const filters = panel("home explorer integrations optimizations", `
    <div class="section-heading"><h2>Report context</h2><span id="context-scope" class="status-chip"></span></div>
    <p id="context-summary" class="note"></p>
    <details id="context-details"><summary>Edit dates &amp; filters</summary>
      <p id="filter-notice" class="note">Dates and filters are kept in this tab for this account, and cleared on sign-out.</p>
    </details>`, "context-panel");
  filters.querySelector("details").append(byId("usage-form"));
  container.prepend(filters);
  const explorerTools = document.createElement("nav");
  explorerTools.className = "explorer-tools";
  explorerTools.dataset.page = "explorer";
  explorerTools.setAttribute("aria-label", "Explorer sections");
  explorerTools.append(link("Usage breakdown", "#usage"), link("Itemized operations", "#items"),
    link("Infrastructure shares", "#allocation"));
  if (admin) explorerTools.append(link("What-if forecasts", "#forecast"));
  filters.after(explorerTools);
  const shell = mountShell(session);
  let latest = null;
  let contextRevision = 0;
  let comparison = null;
  let requestRevision = 0;

  function remember() {
    try {
      sessionStorage.setItem(contextKey(session), JSON.stringify(Object.fromEntries(
        contextIds.filter(id => byId(id)).map(id => [id, byId(id).value]))));
    } catch (error) {
      if (!(error instanceof DOMException)) throw error;
      storageNotice("Browser storage is unavailable; filters will not survive a reload.");
    }
  }
  const stored = readContext(session);
  for (const id of contextIds) {
    const element = byId(id);
    if (!element || stored[id] === undefined) continue;
    // A saved empty date would replace the default window and make the first request fail.
    if ((id === "start" || id === "end") && !stored[id]) continue;
    if (element instanceof HTMLSelectElement && ![...element.options].some(item => item.value === stored[id])) {
      if (id !== "application") continue;
      element.append(option(stored[id], `${stored[id]} (access rechecked)`));
    }
    const fallback = element.value;
    element.value = stored[id];
    // A browser clears a date input given a value it cannot read; keep the default then.
    if (!element.value && fallback) element.value = fallback;
  }
  const filterName = filter => {
    if (filter.kind === "application") {
      const chosen = byId("application")?.selectedOptions[0];
      return chosen && chosen.value === filter.id ? chosen.textContent : filter.id;
    }
    return shownName({ ...comparison?.names, ...latest?.names }, filter.id);
  };
  const updateContext = () => {
    byId("context-scope").textContent = byId("scope")?.value === "shared" ? "All users / administrator" : "My usage only";
    const query = usageQuery();
    byId("context-summary").textContent = `${query.window.start} to ${query.window.end} (exclusive, ${zoneName()}) / ${
      byId("kind").selectedOptions[0].textContent}${
      byId("issue").value ? ` / ${byId("issue").selectedOptions[0].textContent}` : ""} / ${
      query.filter.kind === "deployment" ? "All authorized resources" : `${query.filter.kind}: ${filterName(query.filter)}`}`;
    const resource = byId("filter-kind").value === "resource";
    if (byId("application")) {
      byId("application").closest("label").hidden = resource;
      byId("resource-filter").closest("label").hidden = !resource;
    }
  };
  updateContext();

  function renderChart() {
    const target = byId("home-chart");
    target.replaceChildren();
    const timeline = latest?.usage?.timeline ?? [];
    if (!timeline.length) {
      target.append(text("p", "No observed daily activity for these filters. No zero-spend claim is implied.", "empty-state"));
      return;
    }
    const metric = byId("chart-basis").value;
    const monetary = metric !== "events";
    const title = byId("chart-basis").selectedOptions[0].textContent;
    const points = new Map(timeline.map(point => [point.day, point.totals]));
    const window = latest.usage.window;
    const days = [];
    for (const day = new Date(`${window.start}T00:00:00Z`); day < new Date(`${window.end}T00:00:00Z`); day.setUTCDate(day.getUTCDate() + 1)) {
      const date = day.toISOString().slice(0, 10);
      days.push({ day: date, value: points.get(date)?.[metric] ?? null });
    }
    const known = days.filter(point => point.value !== null);
    if (!known.length) {
      target.append(text("p", `${title} is unavailable for these observations. Select a different measure.`, "empty-state"));
      return;
    }
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 920 240");
    svg.setAttribute("role", "group");
    svg.setAttribute("aria-label", `${title} by ${zoneName()} day. Missing days are unavailable. Daily values are also in the table.`);
    const max = Math.max(...known.map(point => Number(point.value))) || 1;
    const step = 820 / days.length;
    const svgNode = (tag, attributes, value) => {
      const node = document.createElementNS(svg.namespaceURI, tag);
      Object.entries(attributes).forEach(([key, item]) => node.setAttribute(key, item));
      if (value !== undefined) node.textContent = value;
      return node;
    };
    for (let index = 0; index < 3; index++) {
      const y = 28 + index * 75;
      svg.append(svgNode("line", { x1: 76, x2: 900, y1: y, y2: y, class: "chart-grid" }),
        svgNode("text", { x: 65, y: y + 4, "text-anchor": "end", class: "chart-axis" },
          (max * (1 - index / 2)).toLocaleString(undefined, { maximumFractionDigits: monetary ? 4 : 1 })));
    }
    days.forEach((point, index) => {
      const x = 78 + index * step;
      if (point.value === null) {
        svg.append(svgNode("text", { x: x + step / 2, y: 195, "text-anchor": "middle", class: "chart-axis" }, "?"));
      } else {
        const height = Number(point.value) / max * 150;
        const group = svgNode("g", { role: "button", tabindex: "0", class: "chart-point",
          "aria-label": `${point.day}: ${monetary ? amount(point.value) : point.value} ${title}. Explore this day.` });
        group.append(svgNode("title", {}, `${point.day}: ${monetary ? amount(point.value) : point.value}`),
          svgNode("rect", { x: x + 2, y: 178 - Math.max(height, 2), width: Math.max(step - 5, 3),
            height: Math.max(height, 2), rx: 4, class: "chart-bar" }));
        const explore = () => {
          if (byId("workspace").getAttribute("aria-busy") === "true") return;
          byId("start").value = point.day;
          const end = new Date(`${point.day}T00:00:00Z`);
          end.setUTCDate(end.getUTCDate() + 1);
          byId("end").value = end.toISOString().slice(0, 10);
          byId("usage-form").dispatchEvent(new Event("change", { bubbles: true }));
          location.hash = "explorer";
          act(async () => { await report(); await refresh(); });
        };
        group.addEventListener("click", explore);
        group.addEventListener("keydown", event => {
          if (event.key === "Enter" || event.key === " ") { event.preventDefault(); explore(); }
        });
        svg.append(group);
      }
      if (days.length < 10 || index % Math.ceil(days.length / 8) === 0 || index === days.length - 1) {
        svg.append(svgNode("text", { x: x + step / 2, y: 225, "text-anchor": "middle", class: "chart-axis" }, point.day.slice(5)));
      }
    });
    target.append(svg);
  }

  // Carry a card's context into Cost Explorer, replacing only the fields it names.
  function openExplorer({ kind, resource, issue }) {
    if (byId("workspace").getAttribute("aria-busy") === "true") return;
    if (kind !== undefined) byId("kind").value = kind;
    if (resource !== undefined) {
      byId("filter-kind").value = "resource";
      byId("resource-filter").value = resource;
    }
    byId("issue").value = issue ?? "";
    byId("usage-form").dispatchEvent(new Event("change", { bubbles: true }));
    location.hash = "explorer";
    act(async () => { await report(); await refresh(); });
  }

  function renderComparison() {
    const notes = byId("model-compare-notes");
    if (!comparison) {
      table("model-compare", ["Model"], []);
      notes.replaceChildren(text("li", "Model comparison is unavailable until a report with imported model usage loads."));
      return;
    }
    const sorts = {
      model_id: (a, b) => shownName(comparison.names, a.model_id).localeCompare(shownName(comparison.names, b.model_id)),
      responses: (a, b) => b.responses - a.responses,
      recorded: (a, b) => Number(b.avg_recorded_usd ?? -1) - Number(a.avg_recorded_usd ?? -1),
      latency: (a, b) => Number(b.latency.median_ms ?? -1) - Number(a.latency.median_ms ?? -1),
      unanswered: (a, b) => Number(b.unanswered_share ?? -1) - Number(a.unanswered_share ?? -1),
    };
    const ms = value => value === null ? "Unavailable" : `${Math.round(Number(value)).toLocaleString()} ms`;
    const stacked = (main, sub) => {
      const cell = document.createElement("div");
      cell.append(text("strong", main), document.createElement("br"), text("small", sub, "cell-sub"));
      return cell;
    };
    const percent = value => value === null ? "Unavailable" : `${(Number(value) * 100).toFixed(1)}%`;
    const rows = [...comparison.models].sort(sorts[byId("model-sort").value]).map(item => {
      const name = text("button", shownName(comparison.names, item.model_id));
      name.type = "button";
      name.className = "link-button";
      name.title = `Open this model's operations in Explorer (ID: ${item.model_id})`;
      name.addEventListener("click", () => openExplorer({ kind: "model", resource: item.model_id }));
      return [name,
        stacked(String(item.responses), item.sample === "small" ? "small sample" : "adequate sample"),
        stacked(amount(item.recorded_usd), item.recorded_responses ? `avg ${amount(item.avg_recorded_usd)} over ${item.recorded_responses}` : "no known amounts"),
        stacked(amount(item.estimated_usd), item.estimated_responses ? `avg ${amount(item.avg_estimated_usd)} over ${item.estimated_responses}` : "no known amounts"),
        item.unpriced_responses,
        stacked(ms(item.latency.median_ms), `p95 ${ms(item.latency.p95_ms)}; ${item.latency.known_responses} known, ${item.latency.missing_responses} missing`),
        stacked(String(item.unanswered_requests), `${percent(item.unanswered_share)} of requests`)];
    });
    table("model-compare", ["Model", "Responses", "Recorded USD", "Estimated USD", "Unpriced",
      "Latency median / p95", "Unanswered requests"], rows);
    notes.replaceChildren(...comparison.notes.map(note => text("li", note)));
  }

  function renderInsights() {
    const filter = byId("insight-status").value;
    const items = (latest?.usage?.insights ?? []).filter(item => !filter || (item.review?.status ?? "open") === filter);
    byId("insights").replaceChildren(...items.map(item => {
      const card = document.createElement("article");
      card.className = "insight-card";
      card.dataset.insightId = item.id;
      card.append(text("span", displayState(item.category), "status-chip"), text("h3", item.title),
        text("p", `${item.kind} / ${shownName(latest?.names, item.resource_id)}`, "resource-label"),
        text("p", item.evidence), text("p", item.next_step, "note"));
      const open = text("button", "Open matching operations in Explorer");
      open.type = "button";
      open.className = "link-button";
      open.addEventListener("click", () => openExplorer({
        kind: item.kind, resource: item.resource_id, issue: insightIssue[item.category] }));
      card.append(open);
      if (admin) {
        const form = document.createElement("form");
        form.className = "review-form";
        const label = text("label", "Review status");
        const select = document.createElement("select");
        for (const status of ["open", "reviewing", "planned", "approved", "implemented", "verified", "dismissed"]) select.append(option(status, displayState(status)));
        select.value = item.review?.status ?? "open";
        label.append(select);
        const noteLabel = text("label", "Review note");
        const note = document.createElement("input");
        note.maxLength = 512;
        note.required = true;
        note.value = item.review?.note ?? "";
        noteLabel.append(note);
        const ownerLabel = text("label", "Owner (required once approved)");
        const owner = document.createElement("input");
        owner.maxLength = 512;
        owner.value = item.review?.owner ?? "";
        ownerLabel.append(owner);
        const proofLabel = text("label", "Verification evidence (verified only)");
        const proof = document.createElement("input");
        proof.maxLength = 512;
        proof.value = item.review?.verification ?? "";
        proofLabel.append(proof);
        const save = text("button", "Save review");
        save.type = "submit";
        form.append(label, noteLabel, ownerLabel, proofLabel, save);
        form.addEventListener("submit", event => {
          event.preventDefault();
          act(() => saveItem("reviews", {
            id: item.id, status: select.value, note: note.value,
            owner: owner.value.trim() || null,
            verification: select.value === "verified" ? proof.value.trim() || null : null,
          }, row => row.id === item.id));
        });
        card.append(form);
      } else {
        card.append(text("p", `Review status: ${displayState(item.review?.status ?? "open")}${item.review?.owner ? `, owner ${item.review.owner}` : ""}. Ask an administrator to review source coverage.`, "note"));
      }
      return card;
    }));
    if (!items.length) byId("insights").append(text("p",
      "No matching findings in the authorized observations. This is not proof of optimized spend or complete data.", "empty-state"));
  }

  function renderBudgets() {
    byId("budget-progress").replaceChildren(...latest.budgets.map(budget => {
      const card = document.createElement("article");
      card.className = "budget-card";
      card.dataset.state = budget.state;
      card.append(text("span", displayState(budget.state), `status-chip state-${budget.state}`), text("h3", budget.name),
        text("p", `${amount(budget.known_usd)} known / ${amount(budget.limit_usd)} limit`, "budget-amount"));
      if (budget.used_percent !== null) {
        const percent = Number(budget.used_percent);
        const bar = document.createElement("div");
        bar.className = "budget-bar";
        bar.setAttribute("role", "meter");
        bar.setAttribute("aria-valuemin", "0");
        bar.setAttribute("aria-valuemax", "100");
        bar.setAttribute("aria-valuenow", String(Math.min(100, Math.max(0, Math.round(percent)))));
        bar.setAttribute("aria-label", `${budget.name}: ${percent.toFixed(1)}% of limit from known costs`);
        const fill = document.createElement("span");
        fill.style.width = `${Math.min(100, Math.max(0, percent))}%`;
        bar.append(fill);
        card.append(bar, text("p", `${Number(budget.used_percent).toFixed(1)}% of limit from known costs; ${amount(budget.remaining_usd)} remaining before unknown costs.`));
      }
      if (budget.state !== "not_started") {
        const pace = text("p", paceText(budget), "budget-pace");
        pace.dataset.pace = budget.pace;
        card.append(pace);
        if (budget.drivers.length) card.append(renderDrivers(budget.drivers));
      }
      card.append(text("p", `${displayState(budget.basis)} / ${budget.window.start} to ${budget.window.end} (exclusive)`, "note"),
        text("p", budget.basis === "allocated_infrastructure"
          ? "Allocation coverage is not measured; undeclared or unallocated expenses are excluded."
          : `${budget.unknown_events} unpriced observed operations. Source coverage remains unknown.`, "note"));
      return card;
    }));
    if (!latest.budgets.length) byId("budget-progress").append(text("p",
      admin ? "No budgets are configured. Add a scoped budget below to get started."
        : "No personal budget is configured for this exact SEMOSS account. Ask an administrator to create one.", "empty-state"));
  }

  function renderCommitments() {
    if (!admin) return;
    table("commitments-table", ["Declaration", "Provider", "Term", "Monthly USD", "Window USD", "State today", "Evidence", "Actions"],
      latest.commitments.map(item => {
        const declaration = item.declaration;
        const actions = document.createElement("div");
        actions.className = "row-actions";
        const edit = text("button", "Edit", "row-edit");
        edit.type = "button";
        edit.setAttribute("aria-label", `Edit declaration ${declaration.name}`);
        edit.addEventListener("click", () => {
          for (const [id, value] of Object.entries({
            id: declaration.id, name: declaration.name, provider: declaration.provider,
            amount: declaration.monthly_usd, start: declaration.start, end: declaration.end,
            resource: declaration.resource_id ?? "", note: declaration.note,
          })) byId(`commitment-${id}`).value = value;
          byId("commitment-editor").open = true;
          byId("commitment-id").focus();
        });
        const remove = document.createElement("details");
        remove.className = "row-remove";
        remove.append(text("summary", "Remove"));
        const confirm = text("button", "Confirm remove declaration", "danger");
        confirm.type = "button";
        confirm.addEventListener("click", () => act(() => removeItem("commitments", declaration.id)));
        remove.append(text("p", "Remove the current declaration? Version history is retained.", "note"), confirm);
        actions.append(edit, remove);
        const exact = (value, label) => {
          const cell = text("span", dollars(value), "money-cell");
          cell.title = `${label}: ${amount(value)}`;
          return cell;
        };
        const state = text("span", displayState(item.state), `status-chip commitment-${item.state}`);
        return [twoLines(declaration.name, declaration.resource_id ? `Resource ${declaration.resource_id}` : declaration.id),
          text("span", providerLabel[declaration.provider] ?? declaration.provider, "provider-tag"),
          twoLines(declaration.start, `to ${declaration.end}`),
          exact(declaration.monthly_usd, "Monthly obligation"), exact(item.period_usd, "Prorated for the selected window"),
          state, declaration.note, actions];
      }));
  }

  function renderConnections() {
    const syncs = latest.source.syncs;
    const imported = [
      ["SEMOSS model metadata", syncs.model, "Logged model responses, quantities and source-recorded cost when supplied."],
      ["SEMOSS query metadata", syncs.database, "Database operations and elapsed time; not CPU/I/O or exact query cost."],
    ].map(([name, sync, description]) => ({
      name, description, tone: sync ? "imported" : "not-synced", state: sync ? "Imported" : "Not synced",
      detail: sync ? ["Last successful sync", when(sync.last_sync_at), sync.last_sync_at] : ["", "An administrator must import this source.", ""],
    }));
    const declared = [
      ["AWS / Bedrock billing", "No live AWS billing connector or invoice reconciliation is enabled."],
      ["Azure billing", "No live Azure Cost Management collector is implemented."],
      ["GCP billing", "No live Cloud Billing export collector is implemented."],
    ].map(([name, description]) => ({ name, description, tone: "not-implemented", state: "Not implemented", detail: null }));
    const local = { name: "Local infrastructure", tone: "declared", state: "Declared estimates", detail: null,
      description: "Use managed resource rates and shared-cost pools; no automatic hardware metering." };
    byId("connection-cards").replaceChildren(...[...imported, ...declared, local].map(item => {
      const card = document.createElement("article");
      card.className = "connection-card";
      card.dataset.tone = item.tone;
      card.append(text("span", item.state, `status-chip connection-${item.tone}`), text("h3", item.name),
        text("p", item.description, "note"));
      if (item.detail) {
        const [label, value, exact] = item.detail;
        const meta = document.createElement("p");
        meta.className = "connection-meta";
        if (label) meta.append(text("span", label, "meta-label"));
        const time = text("strong", value);
        if (exact) time.title = exact;
        meta.append(time);
        card.append(meta);
      }
      return card;
    }));
  }

  function invalidate() {
    contextRevision++;
    latest = null;
    remember();
    updateContext();
    for (const id of ["home-metrics", "home-chart", "timeline-table", "insights", "model-compare",
      "model-compare-notes"]) byId(id).replaceChildren();
    comparison = null;
    byId("budget-progress").replaceChildren(text("p", "Run the usage report to refresh authorized budget progress.", "note"));
    byId("home-coverage").textContent = "Filters changed. Run the usage report to refresh this view.";
  }

  async function refresh() {
    readWindow();
    const revision = contextRevision;
    const request = ++requestRevision;
    latest = null;
    for (const id of ["home-metrics", "home-chart", "timeline-table", "insights", "budget-progress",
      "model-compare", "model-compare-notes", "governance-checks", "connection-cards", ...(admin ? ["commitments-table"] : [])]) byId(id).replaceChildren();
    byId("home-coverage").textContent = "Loading authorized observations...";
    const result = await api(`workspace?scope=${byId("scope")?.value ?? "personal"}`, "POST", usageQuery());
    if (revision !== contextRevision || request !== requestRevision) return;
    latest = result;
    comparison = null;
    if (result.usage) {
      try {
        const loaded = await api(`model-comparison?scope=${byId("scope")?.value ?? "personal"}`, "POST", usageQuery());
        if (revision === contextRevision && request === requestRevision) comparison = loaded;
      } catch { comparison = null; }
    }
    const totals = result.usage?.totals;
    byId("home-coverage").textContent = totals
      ? `${byId("start").value} to ${byId("end").value} (exclusive, ${zoneName()}). Imported metadata; source completeness unknown. Not a provider invoice.`
      : "No successful metadata sync yet. An administrator can import data in Integrations. Costs are unavailable, not zero.";
    if (totals && result.hidden_by_access) {
      byId("home-coverage").textContent += ` ${result.hidden_by_access} of your logged operations are in applications you can no longer open; they are not shown or counted.`;
    }
    cards(byId("home-metrics"), [
      ["Recorded model costs", amount(totals?.recorded_usd), totals && (() => openExplorer({ kind: "model" }))],
      ["Usage estimates", amount(totals?.estimated_usd), totals && (() => openExplorer({}))],
      ["Logged operations", totals ? String(totals.events) : "Unavailable", totals && (() => openExplorer({}))],
      ["Unpriced operations", totals ? String(totals.unpriced_events) : "Unavailable",
        totals?.unpriced_events && (() => openExplorer({ issue: "unpriced" }))],
    ]);
    table("timeline-table", [`${zoneName()} day`, "Operations", "Recorded USD", "Estimated USD", "Unpriced"],
      (result.usage?.timeline ?? []).map(point => [point.day, point.totals.events,
        amount(point.totals.recorded_usd), amount(point.totals.estimated_usd), point.totals.unpriced_events]));
    renderChart();
    renderComparison();
    renderInsights();
    renderBudgets();
    renderConnections();
    renderCommitments();
    byId("governance-checks").replaceChildren(...result.security.map(check => {
      const row = document.createElement("article");
      row.className = "governance-check";
      row.dataset.state = check.state;
      row.append(text("span", displayState(check.state), `status-chip governance-${check.state}`), text("h3", check.title), text("p", check.evidence, "note"));
      return row;
    }));
    remember();
    return result;
  }

  byId("usage-form").addEventListener("change", invalidate);
  byId("resource-filter").addEventListener("input", invalidate);
  byId("chart-basis").addEventListener("change", () => { remember(); renderChart(); });
  byId("insight-status").addEventListener("change", renderInsights);
  byId("model-sort").addEventListener("change", renderComparison);
  if (admin) {
    byId("commitment-form").addEventListener("submit", event => {
      event.preventDefault();
      act(() => saveItem("commitments", {
        id: byId("commitment-id").value, name: byId("commitment-name").value,
        provider: byId("commitment-provider").value, monthly_usd: byId("commitment-amount").value,
        start: byId("commitment-start").value, end: byId("commitment-end").value,
        resource_id: byId("commitment-resource").value.trim() || null, note: byId("commitment-note").value,
      }, row => row.id === byId("commitment-id").value));
    });
  }
  shell.active();
  return { refresh, invalidate, clear: () => { invalidate(); clearContext(session); } };
}
