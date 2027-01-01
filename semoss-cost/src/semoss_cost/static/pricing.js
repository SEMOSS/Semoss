import { byId, fetchJSON, money } from "./shared.js";

let current;
let managing = false;
let busy = false;
let previewed = null;
const form = byId("pricing-form");

function updateControls() {
  byId("pricing-fields").disabled = busy || !managing || !current;
  byId("enter-admin").disabled = busy || managing || !current;
  byId("leave-admin").disabled = busy || !managing;
  byId("reload").disabled = busy;
  byId("save").disabled = busy || !previewed;
  const count = byId("model-rates").children.length;
  byId("add-model").disabled = count >= 50;
  for (const button of byId("model-rates").querySelectorAll("button")) button.disabled = count === 1;
}

function markDirty() {
  previewed = null;
  byId("preview-result").replaceChildren();
  updateControls();
}

function hostingFields() {
  const local = byId("provider").value === "local";
  byId("cloud-fields").hidden = local;
  byId("cloud-fields").disabled = local;
  byId("local-fields").hidden = !local;
  byId("local-fields").disabled = !local;
}

function addModel(rate = { model: "", input_per_million: "0", output_per_million: "0" }) {
  const row = byId("model-template").content.firstElementChild.cloneNode(true);
  for (const input of row.querySelectorAll("input")) input.value = rate[input.name];
  row.querySelector("button").addEventListener("click", () => {
    row.remove();
    markDirty();
  });
  byId("model-rates").append(row);
  markDirty();
}

function populate(profile) {
  current = profile;
  const definition = profile.definition;
  byId("profile-name").value = definition.name;
  byId("currency").value = definition.currency;
  byId("provider").value = definition.hosting.provider;
  byId("change-note").value = definition.change_note;
  const hosting = definition.hosting;
  const fields = hosting.provider === "local"
    ? { location: "location", cpu: "cpu_cores", memory: "memory_gib", gpus: "gpu_count",
      operations: "monthly_operating_cost", hardware: "monthly_hardware_amortization" }
    : { "scope-id": "scope_id", region: "region", "billing-export": "billing_export" };
  for (const [id, field] of Object.entries(fields)) byId(id).value = hosting[field] ?? "";
  byId("model-rates").replaceChildren();
  definition.model_rates.forEach(addModel);
  hostingFields();
  byId("status").textContent = `Saved version ${profile.version} · ${profile.saved_at} · configuration only`;
}

function definition() {
  const value = (id) => byId(id).value;
  const provider = value("provider");
  const hosting = provider === "local"
    ? { provider, location: value("location"), cpu_cores: Number(value("cpu")),
      memory_gib: Number(value("memory")), gpu_count: Number(value("gpus")),
      monthly_operating_cost: value("operations"), monthly_hardware_amortization: value("hardware") }
    : { provider, scope_id: value("scope-id"), region: value("region"),
      billing_export: value("billing-export").trim() || null };
  return {
    name: value("profile-name"), connection_id: current.definition.connection_id,
    currency: value("currency"), hosting, change_note: value("change-note"),
    model_rates: [...byId("model-rates").children].map((row) => Object.fromEntries(
      [...row.querySelectorAll("input")].map((input) => [input.name, input.value]),
    )),
  };
}

async function act(action) {
  busy = true;
  updateControls();
  byId("error").hidden = true;
  try {
    await action();
  } catch (error) {
    byId("error").textContent = error instanceof Error ? error.message : "Unexpected pricing error";
    byId("error").hidden = false;
    byId("status").textContent = "Operation failed. Reload saved configuration before retrying a conflict.";
  } finally {
    busy = false;
    updateControls();
  }
}

const jsonOptions = (method, body) => ({
  method, headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
});

byId("enter-admin").addEventListener("click", () => act(async () => {
  await fetchJSON("/demo/pricing/session", { method: "POST" });
  managing = true;
  byId("status").textContent = `Synthetic pricing admin enabled · editing saved version ${current.version}`;
}));
byId("leave-admin").addEventListener("click", () => act(async () => {
  await fetchJSON("/demo/pricing/session", { method: "DELETE" });
  managing = false;
  markDirty();
  byId("status").textContent = "Pricing management locked. Saved configuration is unchanged.";
}));
byId("reload").addEventListener("click", () => act(async () => {
  populate(await fetchJSON("/demo/pricing"));
}));
byId("provider").addEventListener("change", hostingFields);
form.addEventListener("input", markDirty);
form.addEventListener("change", markDirty);
byId("add-model").addEventListener("click", () => addModel());
form.addEventListener("submit", (event) => {
  event.preventDefault();
  if (!form.reportValidity()) return;
  const payload = definition();
  act(async () => {
    const result = await fetchJSON("/demo/pricing/preview", jsonOptions("POST", payload));
    previewed = JSON.stringify(payload);
    const lines = [
      result.monthly_infrastructure_budget === null
        ? "Cloud infrastructure costs: not connected. Provider labels do not supply billing."
        : `Monthly infrastructure budget: ${money(result.monthly_infrastructure_budget, 2, result.currency)}. Unallocated; not added to token estimates.`,
      `Sample request: ${result.input_tokens} input + ${result.output_tokens} output tokens.`,
      ...Object.entries(result.sample_estimates).map(([model, amount]) =>
        `${model}: ${money(amount, 6, result.currency)} (estimate)`),
      "Preview only. Nothing has been saved.",
    ];
    byId("preview-result").replaceChildren(...lines.map((text) => {
      const line = document.createElement("p");
      line.textContent = text;
      return line;
    }));
  });
});
byId("save").addEventListener("click", () => {
  if (!form.reportValidity()) return;
  const payload = definition();
  if (JSON.stringify(payload) !== previewed) {
    markDirty();
    byId("status").textContent = "Preview the edited configuration before saving.";
    return;
  }
  act(async () => {
    const saved = await fetchJSON(`/demo/pricing?expected_version=${current.version}`,
      jsonOptions("PUT", payload));
    populate(saved);
    byId("status").textContent = `Saved version ${saved.version}. New requests use these rates; previous events are unchanged.`;
  });
});
act(async () => populate(await fetchJSON("/demo/pricing")));
