import secrets
from collections.abc import Mapping

from semoss_cost.people import PersonalAccess


def validate_personal_tokens(
    operator_token: str,
    tokens: Mapping[str, PersonalAccess],
) -> dict[str, PersonalAccess]:
    validated: dict[str, PersonalAccess] = {}
    for token, access in tokens.items():
        if len(token) < 32 or any(character.isspace() for character in token):
            raise ValueError("Personal tokens require at least 32 non-whitespace characters")
        if secrets.compare_digest(operator_token.encode(), token.encode()):
            raise ValueError("Operator and personal credentials must be distinct")
        validated[token] = access.model_copy(deep=True)
    return validated


def resolve_person(
    supplied: str | None,
    tokens: Mapping[str, PersonalAccess],
) -> PersonalAccess | None:
    if supplied is None:
        return None
    for token, access in tokens.items():
        if secrets.compare_digest(supplied.encode(), token.encode()):
            return access.model_copy(deep=True)
    return None
