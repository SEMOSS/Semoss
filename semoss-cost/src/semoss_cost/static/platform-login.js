import { byId, fetchJSON, through } from "./shared.js";
import { withFeedback } from "./platform-ui.js";

const enter = session => location.replace(through(session.is_admin ? "/admin" : "/my-costs"));
const act = action => withFeedback(action, busy => {
  document.querySelectorAll("input,button").forEach(control => { control.disabled = busy; });
});

byId("login-form").addEventListener("submit", event => {
  event.preventDefault();
  const credentials = { username: byId("username").value, password: byId("password").value };
  byId("password").value = "";
  act(async () => enter(await fetchJSON("/platform/login", {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(credentials),
  })));
});
act(async () => {
  const response = await fetch(through("/platform/session"));
  if (response.status === 401) return;
  if (!response.ok) throw new Error(`SEMOSS session could not be verified (${response.status}); sign in again.`);
  enter(await response.json());
});
