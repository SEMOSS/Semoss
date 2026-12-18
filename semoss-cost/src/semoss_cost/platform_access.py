from typing import Annotated, Literal

from pydantic import Field

from semoss_cost.models import Model
from semoss_cost.semoss_usage import SemossIdentity, SourceID

ApplicationRole = Literal["OWNER", "EDIT", "READ_ONLY"]


class Application(Model):
    id: SourceID
    name: SourceID
    global_access: Annotated[bool, Field(strict=True)]


class DirectoryUser(Model):
    identity: SemossIdentity
    name: SourceID | None = None


class ApplicationMember(DirectoryUser):
    permission: ApplicationRole
    expires_at: SourceID | None = None


class MemberPage(Model):
    members: list[ApplicationMember]
    total_members: Annotated[int, Field(ge=0, strict=True)]


class ApplicationGrant(Model):
    identity: SemossIdentity
    permission: ApplicationRole


def metadata_rows(payload: object, limit: int) -> list[dict[str, object]]:
    if not isinstance(payload, list) or len(payload) > limit:
        raise ValueError("Invalid metadata page")
    rows: list[dict[str, object]] = []
    for row in payload:
        if not isinstance(row, dict):
            raise ValueError("Invalid metadata row")
        rows.append(row)
    return rows


def directory_identity(row: dict[str, object]) -> dict[str, object]:
    return {
        "identity": {"user_id": row.get("id"), "login_type": row.get("type")},
        "name": row.get("name"),
    }
