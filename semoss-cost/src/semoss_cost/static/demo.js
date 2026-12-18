import { byId, fetchJSON, money, moneyTotals } from "./shared.js";

const controls = ["scope", "growth", "refresh", "simulate", "person", "application", "activity", "model"].map(byId);

function rows(target, entries) {
  target.replaceChildren();
  for (const [label, value] of entries) {
    const row = document.createElement("tr");
    for (const text of [label, value]) {
      const cell = document.createElement("td");
      cell.textContent = text;
      row.append(cell);
    }
    target.append(row);
  }
}

function chart(history) {
  const svg = byId("chart");
  svg.replaceChildren();
  const max = Math.max(...history.map((item) => Number(item.amount)), 1);
  const width = 520 / history.length;
  const element = (name, attributes, text) => {
    const node = document.createElementNS("http://www.w3.org/2000/svg", name);
    Object.entries(attributes).forEach(([key, value]) => node.setAttribute(key, String(value)));
    if (text !== undefined) node.textContent = text;
    svg.append(node);
  };
  history.forEach((item, index) => {
    const height = Math.max(0, Number(item.amount)) / max * 110;
    const x = 20 + index * width;
    element("rect", { x, y: 130 - height, width: width - 8, height, rx: 3, class: "chart-bar" });
    element("text", { x, y: 150, class: "chart-label" }, String(index + 1));
  });
  element("text", { x: 20, y: 168, class: "chart-label" }, "December 2026 · daily billing fixtures");
}

function render(state) {
  const bill = state.history.currencies[0];
  const projection = state.forecast.currencies[0];
  byId("billed").textContent = money(bill.selected_connection_total);
  byId("included").textContent = `${state.history.record_count} in-scope records · completeness unknown`;
  byId("estimated").textContent = moneyTotals(state.usage.currency_totals);
  const count = state.usage.event_count;
  byId("event-count").textContent = `${count} simulated request${count === 1 ? "" : "s"} · December 15`;
  byId("forecast").textContent = money(projection.scenario_total);
  byId("baseline").textContent = `Unchanged-spend baseline: ${money(projection.baseline_total)}`;
  byId("excluded").textContent = `${state.history.excluded_record_count} excluded`;
  byId("scope-description").textContent = state.scope === "semoss"
    ? "application = semoss AND environment = production. Unrelated workloads stay out."
    : "No deployment tag filter. Includes unrelated connection charges for comparison.";
  rows(byId("components"), [
    ["Application", money(bill.components.application)],
    ["Model inference", money(bill.components.inference)],
    ["Unallocated in-scope", money(bill.unmatched_connection_cost)],
    ["Total", money(bill.selected_connection_total)],
  ]);
  rows(byId("days"), projection.history.map((item) => [item.day, money(item.amount)]));
  byId("daily").textContent = `14-day mean: ${money(projection.daily_average, 4)} / day. Forecast: December 15 – January 13.`;
  byId("assumptions").replaceChildren(...state.forecast.assumptions.map((text) => {
    const item = document.createElement("li");
    item.textContent = text;
    return item;
  }));
  chart(projection.history);
  if (state.usage.recent_events.length) {
    const latest = state.usage.recent_events[0];
    byId("last-event").textContent = `Recent synthetic event: ${latest.event.model} · ${money(latest.estimated_cost, 6, latest.event.currency)} · stored separately from billing.`;
  }
  const selectedModel = byId("model").value;
  byId("model").replaceChildren(...state.pricing.definition.model_rates.map((rate) => {
    const option = document.createElement("option");
    option.value = rate.model;
    option.textContent = `${rate.model} (${state.pricing.definition.currency} ${rate.input_per_million} / ${rate.output_per_million} per million)`;
    option.selected = rate.model === selectedModel;
    return option;
  }));
  byId("pricing-version").textContent = `Pricing version ${state.pricing.version} · ${state.pricing.definition.hosting.provider.toUpperCase()} configuration only. Rates apply to new requests.`;
  byId("status").textContent = `Local data loaded · history through December 14 · ${state.history.provisional_record_count} provisional fixture records`;
}

async function refresh() {
  const params = new URLSearchParams({ scope: byId("scope").value, growth: byId("growth").value });
  const [state, personal] = await Promise.all([
    fetchJSON(`/demo/state?${params}`),
    fetchJSON("/me/deployments/synthetic-demo/estimates?start=2026-12-15&end=2026-12-16"),
  ]);
  render(state);
  renderPersonal(personal);
}

function renderPersonal(report) {
  byId("personal-title").textContent = `My costs: ${report.person_id === "alice" ? "Alice" : "Bob"}`;
  byId("my-cost").textContent = moneyTotals(report.my_usage.currency_totals);
  const count = report.my_usage.event_count;
  byId("my-count").textContent = `${count} attributed request${count === 1 ? "" : "s"} · estimates, not invoices`;
  rows(byId("my-activities"), [
    ["Development / testing", moneyTotals(report.by_activity.development.currency_totals)],
    ["Application use", moneyTotals(report.by_activity.application_use.currency_totals)],
  ]);
  rows(byId("my-applications"), Object.entries(report.owned_applications).map(([id, summary]) => [
    id === "playground" ? "Playground" : "Assistant", moneyTotals(summary.currency_totals),
  ]));
}

async function switchPerson() {
  byId("personal-title").textContent = "Loading personal report...";
  byId("my-cost").textContent = "--";
  byId("my-count").textContent = "No personal report loaded";
  byId("my-activities").replaceChildren();
  byId("my-applications").replaceChildren();
  await fetchJSON(`/demo/persona/${byId("person").value}`, {
    method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
  });
  await refresh();
}

async function act(action) {
  controls.forEach((control) => { control.disabled = true; });
  byId("error").hidden = true;
  byId("status").textContent = "Updating from the local API...";
  try {
    await action();
  } catch (error) {
    byId("error").textContent = error instanceof Error ? error.message : "Unexpected demo error";
    byId("error").hidden = false;
    byId("status").textContent = "Update failed. Displayed values may be stale.";
  } finally {
    controls.forEach((control) => { control.disabled = false; });
  }
}

byId("scope").addEventListener("change", () => act(refresh));
byId("growth").addEventListener("change", () => act(refresh));
byId("refresh").addEventListener("click", () => act(refresh));
byId("person").addEventListener("change", () => act(switchPerson));
byId("simulate").addEventListener("click", () => act(async () => {
  await fetchJSON("/demo/simulate", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ application_id: byId("application").value, activity: byId("activity").value,
      model: byId("model").value }),
  });
  await refresh();
}));
act(switchPerson);
