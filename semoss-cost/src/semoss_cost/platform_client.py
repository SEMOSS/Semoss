import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Literal, Self
from urllib.parse import urlencode, urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
from pydantic import ConfigDict, Field, SecretStr, ValidationError, model_validator

from semoss_cost.costing import Scope, stable_id
from semoss_cost.models import Model
from semoss_cost.platform_access import (
    Application,
    ApplicationGrant,
    DirectoryUser,
    MemberPage,
    application_role,
    directory_identity,
    metadata_rows,
)
from semoss_cost.semoss_connector import (
    ConnectorError,
    SemossSource,
    pixel_output,
    request_json,
    tls_verification,
)
from semoss_cost.semoss_usage import SemossIdentity

CATALOG_PAGE_SIZE = 100
CATALOG_MAX_PAGES = 20


class PlatformSettings(Model):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    base_url: str
    public_url: str = "http://127.0.0.1:8767"
    ca_file: Path | None = Field(default=None, exclude=True)
    timezone: str = "UTC"
    session_cookie_name: str = Field(default="monolith", pattern=r"^[A-Za-z0-9_-]{1,100}$")
    use_semoss_session: bool = True

    @model_validator(mode="after")
    def safe_urls(self) -> Self:
        self.base_url = self.base_url.rstrip("/")
        self.public_url = self.public_url.rstrip("/")
        for url in (self.base_url, self.public_url):
            parsed = urlsplit(url)
            if (
                parsed.scheme not in ("https", "http")
                or not parsed.hostname
                or parsed.username is not None
                or parsed.password is not None
                or parsed.query
                or parsed.fragment
                or any(ord(c) <= 32 for c in url)
                or (parsed.scheme == "http" and parsed.hostname not in ("127.0.0.1", "::1"))
            ):
                raise ValueError("Use HTTPS URLs, or literal loopback HTTP, without credentials")
        if urlsplit(self.public_url).path:
            raise ValueError("The public URL must be an origin without a path")
        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("A valid IANA source timezone is required") from exc
        return self

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Self:
        """The SEMOSS connection from SEMOSS_COST_PLATFORM_* and SEMOSS_COST_PUBLIC_URL."""
        values = os.environ if env is None else env
        base = values.get("SEMOSS_COST_PLATFORM_URL", "").strip()
        if not base:
            raise ValueError(
                "Set SEMOSS_COST_PLATFORM_URL to the address SEMOSS answers on, "
                "for example https://semoss.example.com/Monolith"
            )
        ca = values.get("SEMOSS_COST_PLATFORM_CA", "").strip()
        return cls(
            base_url=base,
            public_url=values.get("SEMOSS_COST_PUBLIC_URL", "http://127.0.0.1:8767"),
            ca_file=Path(ca) if ca else None,
            timezone=values.get("SEMOSS_COST_PLATFORM_TIMEZONE", "UTC"),
            session_cookie_name=values.get("SEMOSS_COST_PLATFORM_COOKIE_NAME", "monolith"),
            use_semoss_session=values.get("SEMOSS_COST_USE_SEMOSS_SESSION", "true").lower()
            not in ("0", "false", "no", "off"),
        )

    @property
    def pixel_url(self) -> str:
        return self.base_url + "/api/engine/runPixel"


class PlatformPrincipal(Model):
    identity: SemossIdentity
    is_admin: bool

    @property
    def scope(self) -> Scope:
        return Scope(kind="user", id=self.identity.user_id, login_type=self.identity.login_type)

    @property
    def owner(self) -> str:
        return "native:" + stable_id(self.identity.model_dump_json())


class PlatformClient:
    def __init__(
        self, settings: PlatformSettings, *, transport: httpx.BaseTransport | None = None
    ) -> None:
        self.settings = settings
        self.client = httpx.Client(
            transport=transport,
            verify=tls_verification(settings.ca_file),
            trust_env=False,
            follow_redirects=False,
            timeout=httpx.Timeout(40, connect=5),
            event_hooks={"response": [self._capture_csrf]},
        )

    def _capture_csrf(self, response: httpx.Response) -> None:
        csrf = response.headers.get("X-CSRF-Token")
        if csrf:
            if len(csrf) > 8192 or any(ord(c) < 33 or ord(c) > 126 for c in csrf):
                raise ConnectorError("invalid_response", "SEMOSS returned an invalid CSRF token.")
            self.client.headers["X-CSRF-Token"] = csrf

    def _request(
        self,
        method: str,
        path: str,
        *,
        data: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> object:
        return request_json(
            self.client, method, self.settings.base_url + path, data=data, headers=headers
        )

    def _fetch_csrf(self) -> None:
        self.client.headers.pop("X-CSRF-Token", None)
        self._request("GET", "/api/config/fetchCsrf", headers={"X-CSRF-Token": "Fetch"})
        if "X-CSRF-Token" not in self.client.headers:
            raise ConnectorError("csrf_unavailable", "SEMOSS did not provide a CSRF token.")

    def login(self, username: str, password: SecretStr) -> PlatformPrincipal:
        self._fetch_csrf()
        result = self._request(
            "POST",
            "/api/auth/login",
            data={
                "username": username,
                "password": password.get_secret_value(),
                "disableRedirect": "true",
            },
        )
        if not isinstance(result, dict) or result.get("success") not in (True, "true"):
            raise ConnectorError("access_denied", "SEMOSS native sign-in failed.", 401)
        self._fetch_csrf()
        return self.principal()

    def adopt(self, cookie_value: str) -> PlatformPrincipal:
        """Use the SEMOSS session the browser already holds instead of asking for a password."""
        host = urlsplit(self.settings.base_url).hostname or ""
        self.client.cookies.set(
            self.settings.session_cookie_name, cookie_value, domain=host, path="/"
        )
        self._fetch_csrf()
        return self.principal()

    def principal(self) -> PlatformPrincipal:
        profile = self.pixel("GetUserInfo();")
        if not isinstance(profile, dict):
            raise ConnectorError("access_denied", "An active SEMOSS login is required.", 401)
        # Prefer the native login; otherwise use whichever provider the user signed in with.
        providers = ["NATIVE"] if "NATIVE" in profile else sorted(map(str, profile))
        login_type, user_id = "", None
        for provider in providers:
            entry = profile.get(provider)
            candidate = entry.get("id") if isinstance(entry, dict) else None
            if isinstance(candidate, str) and candidate and candidate != "null":
                login_type, user_id = provider, candidate
                break
        if user_id is None:
            raise ConnectorError("access_denied", "SEMOSS did not return a valid identity.", 401)
        admin = self._request("GET", "/api/auth/admin/user/isAdminUser")
        if not isinstance(admin, bool):
            raise ConnectorError("invalid_response", "SEMOSS did not return a valid permission.")
        return PlatformPrincipal(
            identity=SemossIdentity(user_id=user_id, login_type=login_type), is_admin=admin
        )

    def pixel(self, expression: str) -> object:
        try:
            return pixel_output(
                self._request("POST", "/api/engine/runPixel", data={"expression": expression})
            )
        except ValueError as exc:
            raise ConnectorError(
                "invalid_response", "SEMOSS returned incompatible metadata."
            ) from exc

    def entity_names(self, dimension: Literal["app", "engine"]) -> dict[str, str]:
        """Read SEMOSS's admin-only ID-to-name catalog for applications or engines."""
        names: dict[str, str] = {}
        for page in range(CATALOG_MAX_PAGES):
            output = self.pixel(
                "AdminGetEnterpriseUsageFilterOptions("
                f'dimension=["{dimension}"],limit=[{CATALOG_PAGE_SIZE}],'
                f"offset=[{page * CATALOG_PAGE_SIZE}]);"
            )
            rows = output.get("rows") if isinstance(output, dict) else None
            if not isinstance(rows, list):
                raise ConnectorError("invalid_response", "SEMOSS returned an invalid name catalog.")
            for row in rows:
                if not isinstance(row, dict):
                    continue
                entity_id, name = row.get("ENTITY_ID"), row.get("ENTITY_NAME")
                if isinstance(entity_id, str) and isinstance(name, str) and entity_id and name:
                    names[entity_id[:512]] = name[:512]
            if not (isinstance(output, dict) and output.get("hasMore") is True):
                break
        return names

    def source(self) -> SemossSource:
        cookie = self.client.build_request("POST", self.settings.pixel_url).headers.get("cookie")
        csrf = self.client.headers.get("X-CSRF-Token")
        if not cookie or not csrf:
            raise ConnectorError("access_denied", "SEMOSS session is unavailable.", 401)
        name = self.settings.session_cookie_name
        if not re.search(r"(?:^|;\s*)" + re.escape(name) + r"=[^;\s]+", cookie):
            raise ConnectorError(
                "cookie_name_mismatch",
                f"SEMOSS signed in, but its session cookie is not named '{name}'. "
                "Set SEMOSS_COST_PLATFORM_COOKIE_NAME to the name your SEMOSS uses "
                "(often JSESSIONID or monolith).",
            )
        try:
            return SemossSource(
                name="Connected SEMOSS",
                pixel_url=self.settings.pixel_url,
                session_cookie=SecretStr(cookie),
                csrf_token=SecretStr(csrf),
                session_cookie_name=name,
                ca_file=self.settings.ca_file,
                timezone=self.settings.timezone,
            )
        except ValidationError as exc:
            raise ConnectorError(
                "session_unusable", "SEMOSS returned a session this add-on cannot use."
            ) from exc

    def close(self) -> None:
        self.client.close()

    def logout(self) -> None:
        result = self._request("GET", "/api/auth/logout/ALL?disableRedirect=true")
        if not isinstance(result, dict) or result.get("success") not in (True, "true"):
            raise ConnectorError("logout_failed", "SEMOSS did not confirm upstream logout.")

    def applications(
        self,
        *,
        admin: bool,
        limit: int,
        offset: int,
        search: str,
        application_id: str | None = None,
    ) -> list[Application]:
        params = {
            "limit": str(limit),
            "offset": str(offset),
            "filterWord": search,
            "noMeta": "true",
        }
        if application_id is not None:
            params["projectId"] = application_id
        prefix = "/api/auth/admin/project" if admin else "/api/auth/project"
        payload = self._request("GET", prefix + "/getProjects?" + urlencode(params))
        try:
            applications = [
                Application.model_validate(
                    {
                        "id": row.get("project_id"),
                        "name": row.get("project_display_name") or row.get("project_name"),
                        "global_access": row.get("project_global"),
                        "role": None if admin else application_role(row.get("permission")),
                    }
                )
                for row in metadata_rows(payload, limit)
            ]
            if len({item.id for item in applications}) != len(applications) or (
                application_id is not None
                and any(item.id != application_id for item in applications)
            ):
                raise ValueError("Invalid application identities")
            return applications
        except ValueError as exc:
            raise ConnectorError(
                "invalid_access_metadata", "SEMOSS returned incompatible application metadata."
            ) from exc

    def my_applications(self) -> list[Application]:
        """Every application this login can open, each with the login's own role."""
        found: dict[str, Application] = {}
        for offset in range(0, 10_000, 250):
            page = self.applications(admin=False, limit=250, offset=offset, search="")
            if found.keys() & {app.id for app in page}:
                raise ConnectorError(
                    "unstable_permissions", "SEMOSS application access changed; retry the read."
                )
            found.update({app.id: app for app in page})
            if len(page) < 250:
                return list(found.values())
        raise ConnectorError(
            "permission_limit", "SEMOSS application lookup exceeds the 10000-application limit."
        )

    def allowed_applications(self) -> set[str]:
        return {app.id for app in self.my_applications()}

    def owned_applications(self) -> dict[str, str]:
        """Application ID to name, for the applications this login owns (SEMOSS's Owner role,
        called Author in its interface). Edit and read-only roles are not owners."""
        return {app.id: app.name for app in self.my_applications() if app.role == "OWNER"}

    def users(self, *, search: str, limit: int, offset: int) -> list[DirectoryUser]:
        params = urlencode({"filterWord": search, "limit": limit, "offset": offset})
        payload = self._request("GET", "/api/auth/admin/user/getAllUsers?" + params)
        try:
            return [
                DirectoryUser.model_validate(directory_identity(row))
                for row in metadata_rows(payload, limit)
            ]
        except ValueError as exc:
            raise ConnectorError(
                "invalid_access_metadata", "SEMOSS returned incompatible user identities."
            ) from exc

    def application_members(
        self, application_id: str, *, limit: int, offset: int, search: str = ""
    ) -> MemberPage:
        params = urlencode(
            {
                "projectId": application_id,
                "limit": limit,
                "offset": offset,
                "searchTerm": search,
            }
        )
        payload = self._request("GET", "/api/auth/admin/project/getProjectUsers?" + params)
        try:
            if not isinstance(payload, dict):
                raise ValueError("Invalid member page")
            return MemberPage.model_validate(
                {
                    "total_members": payload.get("totalMembers"),
                    "members": [
                        {
                            **directory_identity(row),
                            "permission": row.get("permission"),
                            "expires_at": row.get("end_date"),
                        }
                        for row in metadata_rows(payload.get("members"), limit)
                    ],
                }
            )
        except ValueError as exc:
            raise ConnectorError(
                "invalid_access_metadata", "SEMOSS returned incompatible application grants."
            ) from exc

    def change_application_member(
        self,
        application_id: str,
        identity: SemossIdentity,
        action: Literal["add", "edit", "remove"],
        grant: ApplicationGrant | None = None,
    ) -> None:
        if action == "edit":
            page = self.application_members(
                application_id,
                limit=250,
                offset=0,
                search=identity.user_id,
            )
            matching = [member for member in page.members if member.identity == identity]
            if page.total_members > 250 or len(matching) != 1:
                raise ConnectorError(
                    "grant_lookup_failed", "Cannot identify one direct native grant; refresh.", 409
                )
            if matching[0].expires_at is not None:
                raise ConnectorError(
                    "expiring_grant",
                    "Edit expiring grants in SEMOSS. This admin API cannot preserve their expiry.",
                    409,
                )
        data = {"projectId": application_id, "id": identity.user_id, "type": identity.login_type}
        if grant is not None:
            data["permission"] = grant.permission
        result = self._request(
            "POST", f"/api/auth/admin/project/{action}ProjectUserPermission", data=data
        )
        if not isinstance(result, dict) or result.get("success") is not True:
            raise ConnectorError(
                "permission_change_unconfirmed",
                "SEMOSS did not confirm the change. Refresh native grants before retrying.",
            )
