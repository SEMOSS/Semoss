from semoss_cost.models import BillingRecord, Deployment, SelectedRecord


def _matches(actual: dict[str, str], required: dict[str, str]) -> bool:
    return all(key in actual and actual[key] == value for key, value in required.items())


def select_records(
    deployment: Deployment, records: list[tuple[str, BillingRecord]]
) -> list[SelectedRecord]:
    membership = {
        (resource.connection_id, resource.resource_id): component.id
        for component in deployment.components
        for resource in component.resources
    }
    selectors = [
        (component.id, selector)
        for component in deployment.components
        for selector in component.tag_selectors
    ]
    selected: list[SelectedRecord] = []
    for connection_id, record in records:
        item = SelectedRecord(
            connection_id=connection_id,
            record=record,
            status="excluded",
            matched_component_ids=[],
        )
        if connection_id in deployment.connection_ids and _matches(
            record.tags, deployment.required_tags
        ):
            matches = {
                component_id
                for component_id, selector in selectors
                if selector.connection_id == connection_id and _matches(record.tags, selector.tags)
            }
            if record.resource_id is not None:
                explicit = membership.get((connection_id, record.resource_id))
                if explicit is not None:
                    matches.add(explicit)
            item.matched_component_ids = sorted(matches)
            if len(matches) > 1:
                item.status = "ambiguous"
            elif matches:
                item.status = "attributed"
            else:
                item.status = "unmatched"
        selected.append(item)
    return selected
