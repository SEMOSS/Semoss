"""Sign in to SEMOSS itself for the local acceptance scripts.

The cost add-on has no sign-in of its own; it acts as the SEMOSS login a browser already holds.
These scripts therefore play the browser: they sign in to SEMOSS with a private test account,
then give the add-on the SEMOSS session cookie, exactly as a browser on the same address would.
"""

from pathlib import Path

import httpx

SEMOSS = "https://localhost:8443/Monolith"
COOKIE_NAME = "monolith"


class SemossLogin:
    def __init__(
        self,
        username: str,
        password: str,
        *,
        ca_file: Path | None = None,
        base_url: str = SEMOSS,
        cookie_name: str = COOKIE_NAME,
    ) -> None:
        self.cookie_name = cookie_name
        self.http = httpx.Client(
            base_url=base_url,
            verify=str(ca_file) if ca_file else True,
            trust_env=False,
            follow_redirects=False,
            timeout=60,
        )
        self._refresh_csrf()
        reply = self.http.post(
            "/api/auth/login",
            data={"username": username, "password": password, "disableRedirect": "true"},
        )
        reply.raise_for_status()
        if reply.json().get("success") not in (True, "true"):
            raise RuntimeError("SEMOSS did not accept the test account")
        self._refresh_csrf()
        values = {c.value for c in self.http.cookies.jar if c.name == cookie_name and c.value}
        if len(values) != 1:
            raise RuntimeError(f"Expected one SEMOSS session cookie named {cookie_name}")
        self.cookie = values.pop()

    def _refresh_csrf(self) -> None:
        self.http.headers.pop("X-CSRF-Token", None)
        reply = self.http.get("/api/config/fetchCsrf", headers={"X-CSRF-Token": "Fetch"})
        reply.raise_for_status()
        self.http.headers["X-CSRF-Token"] = reply.headers["X-CSRF-Token"]

    def give_to(self, add_on: httpx.Client, host: str = "127.0.0.1") -> dict[str, str]:
        """Hold the SEMOSS cookie for the add-on, then read the token a page sends with changes."""
        add_on.cookies.set(self.cookie_name, self.cookie, domain=host, path="/")
        session = add_on.get("/platform/session")
        session.raise_for_status()
        return {"X-Cost-CSRF": session.json()["csrf"], "Origin": str(add_on.base_url).rstrip("/")}

    def sign_out(self) -> None:
        """End the SEMOSS login, which ends the add-on's access at its next request."""
        self.http.get("/api/auth/logout/ALL?disableRedirect=true").raise_for_status()
        self.http.close()
