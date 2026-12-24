import { byId, fetchJSON, through } from "./shared.js";
import { withFeedback } from "./platform-ui.js";

const enter = session => location.replace(through(session.is_admin ? "/admin" : "/my-costs"));

// There is no sign-in here. A visitor with a SEMOSS session goes straight in; anyone else is
// told to sign in to SEMOSS, which is where credentials are entered.
withFeedback(async () => {
  const response = await fetch(through("/platform/session"));
  if (response.status === 401) {
    await response.text();
    byId("status").textContent = "You are not signed in to SEMOSS.";
    byId("sign-in").hidden = false;
    const help = await fetchJSON("/platform/signin").catch(() => ({}));
    if (help.login_url) {
      const link = byId("semoss-link");
      link.href = help.login_url;
      link.hidden = false;
    }
    return;
  }
  if (!response.ok) throw new Error(`SEMOSS session could not be verified (${response.status}); reload to try again.`);
  enter(await response.json());
}, () => {});
