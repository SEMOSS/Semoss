from datetime import date
from decimal import Decimal, localcontext

from semoss_cost.models import (
    BillingRecord,
    CostReport,
    CurrencyTotals,
    SourceStatus,
    StoredDeployment,
)
from semoss_cost.selection import select_records


def attribute(
    deployment: StoredDeployment,
    records: list[tuple[str, BillingRecord]],
    sources: list[SourceStatus],
    start: date,
    end: date,
) -> CostReport:
    selection = select_records(deployment.definition, records)
    included = [item for item in selection if item.status != "excluded"]
    currencies: dict[str, CurrencyTotals] = {}
    unmatched = 0
    with localcontext() as context:
        context.prec = 50
        for item in included:
            record = item.record
            if record.currency not in currencies:
                currencies[record.currency] = CurrencyTotals(
                    currency=record.currency,
                    selected_connection_total=Decimal(0),
                    attributed_total=Decimal(0),
                    unmatched_connection_cost=Decimal(0),
                    components={
                        component.id: Decimal(0) for component in deployment.definition.components
                    },
                )
            totals = currencies[record.currency]
            totals.selected_connection_total += record.amount
            if item.status != "attributed":
                unmatched += 1
                totals.unmatched_connection_cost += record.amount
            else:
                totals.attributed_total += record.amount
                totals.components[item.matched_component_ids[0]] += record.amount
    return CostReport(
        deployment_id=deployment.id,
        manifest_version=deployment.version,
        start=start,
        end=end,
        record_count=len(included),
        unmatched_record_count=unmatched,
        provisional_record_count=sum(
            item.record.billing_status == "provisional" for item in included
        ),
        sources=sources,
        currencies=[currencies[key] for key in sorted(currencies)],
        required_tags=deployment.definition.required_tags,
        excluded_record_count=len(selection) - len(included),
        ambiguous_record_count=sum(item.status == "ambiguous" for item in included),
    )
