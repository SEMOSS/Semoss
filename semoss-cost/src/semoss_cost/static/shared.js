export const byId = (id) => document.getElementById(id);

// When a proxy serves the add-on under a path (SEMOSS_COST_BASE_PATH), the server says so in a
// meta tag. Paths that start at the root are sent through it; with no tag nothing changes.
export const BASE = document.querySelector('meta[name="cost-base"]')?.content ?? "";
export const through = (path) => (path.startsWith("/") ? BASE + path : path);
// The page's own path with that prefix taken off, so "/admin" means the admin page either way.
export const route = () => (location.pathname.startsWith(BASE) ? location.pathname.slice(BASE.length) : location.pathname);

export const money = (value, digits = 2, currency = "USD") => new Intl.NumberFormat("en-US", {
  style: "currency", currency, minimumFractionDigits: digits, maximumFractionDigits: digits,
}).format(Number(value));

export const moneyTotals = (totals) => Object.entries(totals).map(
  ([currency, value]) => money(value, 6, currency),
).join(" / ") || "No recorded estimates";

export class HTTPError extends Error {
  constructor(message, status, code) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export async function fetchJSON(url, options) {
  const response = await fetch(through(url), options);
  if (!response.ok) {
    const body = await response.json();
    const detail = Array.isArray(body.detail)
      ? body.detail.map((item) => `${item.loc.join(".")}: ${item.msg}`).join("; ")
      : body.detail;
    // an answer that knows the usual cure carries it as `fix`; show it with the problem
    const cure = Array.isArray(body.fix) && body.fix.length ? ` To fix: ${body.fix.join(" ")}` : "";
    throw new HTTPError(`${typeof detail === "string" ? detail : `Request failed (${response.status})`}${cure}`, response.status, body.code);
  }
  return response.json();
}
