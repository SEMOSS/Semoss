from datetime import date
from decimal import Decimal, localcontext

import pytest

from semoss_cost.attribution import attribute
from semoss_cost.models import BillingRecord, StoredDeployment


def test_large_decimal_totals_conserve_cost_and_do_not_cross_connection_boundaries() -> None:
    deployment = StoredDeployment.model_validate(
        {
            "id": "semoss",
            "version": 1,
            "definition": {
                "name": "SEMOSS",
                "connection_ids": ["a", "b"],
                "components": [
                    {
                        "id": "app",
                        "name": "Application",
                        "resources": [{"connection_id": "a", "resource_id": "vm"}],
                    }
                ],
            },
        }
    )
    amounts = ["999999999999999999.999999", "0.000001", "-1.234567"]
    records = [
        (
            connection_id,
            BillingRecord.model_validate(
                {
                    "record_id": str(index),
                    "billing_date": "2026-12-01",
                    "resource_id": "vm",
                    "service": "compute",
                    "amount": amount,
                    "currency": "USD",
                    "billing_status": "finalized",
                }
            ),
        )
        for index, (connection_id, amount) in enumerate(zip(["a", "a", "b"], amounts, strict=True))
    ]
    with localcontext() as context:
        context.prec = 10
        report = attribute(deployment, records, [], date(2026, 12, 1), date(2026, 12, 2))
    totals = report.currencies[0]
    assert totals.attributed_total == Decimal("1000000000000000000.000000")
    assert totals.unmatched_connection_cost == Decimal("-1.234567")
    assert totals.selected_connection_total == Decimal("999999999999999998.765433")
    with localcontext() as context:
        context.prec = 50
        assert totals.selected_connection_total == (
            totals.attributed_total + totals.unmatched_connection_cost
        )
        assert sum(totals.components.values()) == totals.attributed_total
    assert report.provisional_record_count == 0


@pytest.mark.parametrize(
    ("connection_id", "tags", "expected"),
    [
        ("a", {"role": "model", "team": "ai"}, "2"),
        ("b", {"role": "model", "team": "ai"}, "0"),
        ("a", {"role": "model"}, "0"),
        ("a", {"role": "model", "team": "other"}, "0"),
        ("a", {"role": "model", "team": ""}, "0"),
    ],
)
def test_component_selectors_require_all_tags_and_correct_connection(
    connection_id: str, tags: dict[str, str], expected: str
) -> None:
    deployment = StoredDeployment.model_validate(
        {
            "id": "semoss",
            "version": 1,
            "definition": {
                "name": "SEMOSS",
                "connection_ids": ["a", "b"],
                "components": [
                    {
                        "id": "inference",
                        "name": "Inference",
                        "tag_selectors": [
                            {"connection_id": "a", "tags": {"role": "model", "team": "ai"}}
                        ],
                    }
                ],
            },
        }
    )
    record = BillingRecord.model_validate(
        {
            "record_id": "model",
            "billing_date": "2026-12-01",
            "service": "inference",
            "tags": tags,
            "amount": "2",
            "currency": "USD",
        }
    )
    report = attribute(
        deployment, [(connection_id, record)], [], date(2026, 12, 1), date(2026, 12, 2)
    )
    assert report.currencies[0].attributed_total == Decimal(expected)


def test_empty_required_tag_value_is_not_a_missing_key() -> None:
    deployment = StoredDeployment.model_validate(
        {
            "id": "semoss",
            "version": 1,
            "definition": {
                "name": "SEMOSS",
                "connection_ids": ["a"],
                "components": [],
                "required_tags": {"scope": ""},
            },
        }
    )
    records = [
        (
            "a",
            BillingRecord.model_validate(
                {
                    "record_id": str(index),
                    "billing_date": "2026-12-01",
                    "service": "compute",
                    "tags": tags,
                    "amount": "1",
                    "currency": "USD",
                }
            ),
        )
        for index, tags in enumerate([{}, {"scope": ""}])
    ]
    report = attribute(deployment, records, [], date(2026, 12, 1), date(2026, 12, 2))
    assert report.record_count == 1
    assert report.excluded_record_count == 1
    assert report.currencies[0].unmatched_connection_cost == Decimal("1")
