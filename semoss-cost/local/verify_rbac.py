"""Verify real project grants in the isolated local instance, using one owned test project."""

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from semoss_login import SemossLogin

from semoss_cost.platform_client import PlatformClient, PlatformSettings

BASE = "http://127.0.0.1:8767"
RUNTIME = Path(__file__).resolve().parents[1] / "data" / "instance"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create-fixture", action="store_true")
    args = parser.parse_args()
    accounts = {
        role: json.loads((RUNTIME / f"{role}.json").read_text()) for role in ("admin", "reader")
    }
    fixture_path = RUNTIME / "rbac-project.json"
    native = PlatformClient(
        PlatformSettings(
            base_url="https://localhost:8443/Monolith",
            ca_file=RUNTIME / "readiness-ca.pem",
        )
    )
    clients: dict[str, httpx.Client] = {}
    logins: dict[str, SemossLogin] = {}
    try:
        logins["admin"] = SemossLogin(
            accounts["admin"]["username"],
            accounts["admin"]["password"],
            ca_file=RUNTIME / "readiness-ca.pem",
        )
        native.adopt(logins["admin"].cookie)
        if not fixture_path.exists():
            if not args.create_fixture:
                raise RuntimeError(
                    "Run once with --create-fixture to create a private test project"
                )
            created = native.pixel(
                'CreateProject(catalogName=["Cost RBAC Validation"],'
                'projectType=["CODE"],global=[false]);'
            )
            if not isinstance(created, dict) or not isinstance(created.get("project_id"), str):
                raise RuntimeError("SEMOSS did not return a created project identity")
            fixture_path.write_text(json.dumps({"project_id": created["project_id"]}) + "\n")
            fixture_path.chmod(0o600)
        project = json.loads(fixture_path.read_text())["project_id"]
        details = native.applications(
            admin=True,
            search="",
            application_id=project,
            limit=1,
            offset=0,
        )
        assert len(details) == 1 and not details[0].global_access
        assert details[0].name == "Cost RBAC Validation"
        identities: dict[str, dict[str, str]] = {}
        for role, credentials in accounts.items():
            client = httpx.Client(base_url=BASE, trust_env=False, timeout=60)
            clients[role] = client
            if role not in logins:
                logins[role] = SemossLogin(
                    credentials["username"],
                    credentials["password"],
                    ca_file=RUNTIME / "readiness-ca.pem",
                )
            client.headers.update(logins[role].give_to(client))
            identities[role] = client.get("/platform/session").json()["identity"]
        admin, reader = clients["admin"], clients["reader"]
        assert admin.get("/admin").status_code == 200
        assert reader.get("/admin").status_code == 403
        assert reader.get("/my-costs").status_code == 200
        path = f"/platform/applications/{project}/members"
        existing = admin.get(path)
        existing.raise_for_status()
        if any(row["identity"] == identities["reader"] for row in existing.json()["members"]):
            admin.request("DELETE", path, json=identities["reader"]).raise_for_status()
        today = datetime.now(UTC).date()
        window = {
            "start": today.replace(day=1).isoformat(),
            "end": (today + timedelta(days=1)).isoformat(),
        }
        scoped_report = {"window": window, "filter": {"kind": "application", "id": project}}
        assert reader.post("/platform/usage", json=scoped_report).status_code == 404
        grant = {"identity": identities["reader"], "permission": "READ_ONLY"}
        assert reader.post(path, json=grant).status_code == 403
        admin.post(path, json=grant).raise_for_status()
        assert (
            reader.get("/platform/applications", params={"search": project}).json()["applications"][
                0
            ]["id"]
            == project
        )
        reader.post("/platform/usage", json=scoped_report).raise_for_status()
        admin.put(path, json={**grant, "permission": "OWNER"}).raise_for_status()
        actual = native.application_members(project, limit=100, offset=0)
        assert any(
            member.identity.model_dump() == identities["reader"] and member.permission == "OWNER"
            for member in actual.members
        )
        assert (
            reader.post("/platform/usage?scope=shared", json={"window": window}).status_code == 403
        )
        own = reader.post("/platform/usage", json={"window": window})
        own.raise_for_status()
        assert own.json()["events"] and all(
            row["event"]["user_id"] == identities["reader"]["user_id"]
            and row["event"]["login_type"] == identities["reader"]["login_type"]
            for row in own.json()["events"]
        )
        admin.request("DELETE", path, json=identities["reader"]).raise_for_status()
        assert (
            reader.get("/platform/applications", params={"search": project}).json()["applications"]
            == []
        )
        assert reader.post("/platform/usage", json=scoped_report).status_code == 404
        admin.post(path, json=grant).raise_for_status()
        print("PASS: live native add/edit/revoke applies without signing the reader in again")
        print("PASS: exact identity, private application access and personal-only itemized reports")
        print(
            "Left the dedicated test project with a READ_ONLY reader grant; no app usage fabricated"
        )
        for login in logins.values():
            login.sign_out()
    finally:
        native.close()
        for client in clients.values():
            client.close()


if __name__ == "__main__":
    main()
