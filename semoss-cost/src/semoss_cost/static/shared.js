export const byId = (id) => document.getElementById(id);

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
  const response = await fetch(url, options);
  if (!response.ok) {
    const body = await response.json();
    const detail = Array.isArray(body.detail)
      ? body.detail.map((item) => `${item.loc.join(".")}: ${item.msg}`).join("; ")
      : body.detail;
    throw new HTTPError(typeof detail === "string" ? detail : `Request failed (${response.status})`, response.status, body.code);
  }
  return response.json();
}
