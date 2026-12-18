from decimal import Decimal

import pytest
from pydantic import ValidationError

from semoss_cost.adapters import FixtureAdapter
from semoss_cost.models import BillingBatch, BillingRecord, Deployment


def record(**changes: object) -> BillingRecord:
    return BillingRecord.model_validate(
        {
            "record_id": "line-1",
            "billing_date": "2026-12-01",
            "service": "compute",
            "resource_id": "vm-1",
            "amount": "10.123456",
            "currency": "USD",
            **changes,
        }
    )


@pytest.mark.parametrize("amount", [0.1, 1, "NaN", "Infinity", "0.1234567", "1e30"])
def test_money_rejects_lossy_or_out_of_range_input(amount: object) -> None:
    with pytest.raises(ValidationError):
        record(amount=amount)


@pytest.mark.parametrize("amount", ["0", "-2.50", "999999999999999999.999999"])
def test_money_preserves_exact_values_and_credits(amount: str) -> None:
    assert record(amount=amount).amount == Decimal(amount)


@pytest.mark.parametrize(
    "changes",
    [
        {"currency": "usd"},
        {"record_id": " "},
        {"unexpected": True},
        {"billing_date": "not-a-date"},
        {"cost_basis": "amortized"},
    ],
)
def test_invalid_record_is_rejected(changes: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        record(**changes)


def test_batch_rejects_duplicate_and_conflicting_operations() -> None:
    line = record()
    for fields in [
        {"records": [line, line]},
        {"records": [line], "deleted_record_ids": ["line-1"]},
        {"deleted_record_ids": ["line-1", "line-1"]},
    ]:
        with pytest.raises(ValidationError):
            BillingBatch.model_validate(fields)


def test_adapter_preserves_explicit_deletions_without_mutating_input() -> None:
    batch = BillingBatch(records=[record()], deleted_record_ids=["old-line"])
    normalized = FixtureAdapter().normalize(batch)
    assert normalized == batch
    assert normalized is not batch


@pytest.mark.parametrize("error", ["overlap", "unknown_connection", "duplicate_component"])
def test_manifest_rejects_ambiguous_membership(error: str) -> None:
    resource = {"connection_id": "fixture", "resource_id": "vm-1"}
    components = [
        {"id": "app", "name": "Application", "resources": [resource]},
        {"id": "db", "name": "Database", "resources": []},
    ]
    if error == "overlap":
        components[1]["resources"] = [resource]
    elif error == "unknown_connection":
        resource["connection_id"] = "other"
    else:
        components[1]["id"] = "app"
    with pytest.raises(ValidationError):
        Deployment.model_validate(
            {"name": "SEMOSS", "connection_ids": ["fixture"], "components": components}
        )


@pytest.mark.parametrize("tags", [{"": "x"}, {"app": 1}, {"app": None}, []])
def test_invalid_tags_are_rejected(tags: object) -> None:
    with pytest.raises(ValidationError):
        record(tags=tags)


def test_tags_preserve_case_spaces_and_empty_values() -> None:
    tags = {"Application": " SEMOSS ", "empty": ""}
    assert record(tags=tags).tags == tags


@pytest.mark.parametrize(
    "selector",
    [
        {"connection_id": "fixture", "tags": {}},
        {"connection_id": "other", "tags": {"app": "semoss"}},
    ],
)
def test_invalid_component_tag_selector_is_rejected(selector: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Deployment.model_validate(
            {
                "name": "SEMOSS",
                "connection_ids": ["fixture"],
                "components": [{"id": "app", "name": "App", "tag_selectors": [selector]}],
            }
        )
