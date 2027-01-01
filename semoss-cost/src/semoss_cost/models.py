from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

Identifier = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,99}$")]
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
Money = Annotated[Decimal, Field(max_digits=24, decimal_places=6, allow_inf_nan=False)]
TagKey = Annotated[str, StringConstraints(strict=True, min_length=1, max_length=512)]
TagValue = Annotated[str, StringConstraints(strict=True, max_length=512)]
Tags = Annotated[dict[TagKey, TagValue], Field(max_length=100)]


def require_decimal_string(value: object) -> object:
    if not isinstance(value, (str, Decimal)):
        raise ValueError("Monetary amounts must be decimal strings, not JSON numbers")
    return value


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Connection(Model):
    name: Text
    provider: Literal["fixture"]


class StoredConnection(Connection):
    id: Identifier


class BillingRecord(Model):
    record_id: Text
    billing_date: date
    service: Text
    resource_id: Text | None = None
    amount: Money
    currency: Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]
    cost_basis: Literal["billed"] = "billed"
    billing_status: Literal["provisional", "finalized"] = "provisional"
    tags: Tags = Field(default_factory=dict)

    @field_validator("amount", mode="before")
    @classmethod
    def exact_money(cls, value: object) -> object:
        return require_decimal_string(value)


class BillingBatch(Model):
    records: list[BillingRecord] = Field(default_factory=list, max_length=10_000)
    deleted_record_ids: list[Text] = Field(default_factory=list, max_length=10_000)

    @model_validator(mode="after")
    def unique_operations(self) -> Self:
        ids = [record.record_id for record in self.records]
        deleted = self.deleted_record_ids
        if len(set(ids)) != len(ids) or len(set(deleted)) != len(deleted):
            raise ValueError("Duplicate record IDs in batch")
        if set(ids).intersection(deleted):
            raise ValueError("A batch cannot upsert and delete the same record")
        return self


class ResourceRef(Model):
    connection_id: Identifier
    resource_id: Text


class TagSelector(Model):
    connection_id: Identifier
    tags: Tags = Field(min_length=1)


class Component(Model):
    id: Identifier
    name: Text
    resources: list[ResourceRef] = Field(default_factory=list, max_length=10_000)
    tag_selectors: list[TagSelector] = Field(default_factory=list, max_length=100)


class Deployment(Model):
    name: Text
    connection_ids: list[Identifier] = Field(min_length=1, max_length=100)
    components: list[Component] = Field(max_length=1_000)
    required_tags: Tags = Field(default_factory=dict)

    @model_validator(mode="after")
    def unambiguous_membership(self) -> Self:
        if len(set(self.connection_ids)) != len(self.connection_ids):
            raise ValueError("Duplicate connection IDs")
        if len({component.id for component in self.components}) != len(self.components):
            raise ValueError("Duplicate component IDs")
        seen: set[tuple[str, str]] = set()
        for component in self.components:
            for selector in component.tag_selectors:
                if selector.connection_id not in self.connection_ids:
                    raise ValueError("Tag selector references a connection outside this deployment")
            for resource in component.resources:
                if resource.connection_id not in self.connection_ids:
                    raise ValueError("Component references a connection outside this deployment")
                key = (resource.connection_id, resource.resource_id)
                if key in seen:
                    raise ValueError("A resource can belong to only one component per deployment")
                seen.add(key)
        return self


class StoredDeployment(Model):
    id: Identifier
    version: int
    definition: Deployment


class ImportResult(Model):
    import_id: str
    inserted: int
    updated: int
    unchanged: int
    deleted: int
    imported_at: datetime


class SourceStatus(Model):
    connection_id: str
    provider: Literal["fixture"] = "fixture"
    last_import_at: datetime | None


class CurrencyTotals(Model):
    currency: str
    selected_connection_total: Decimal
    attributed_total: Decimal
    unmatched_connection_cost: Decimal
    components: dict[str, Decimal]


class CostReport(Model):
    deployment_id: str
    manifest_version: int
    start: date
    end: date
    cost_basis: Literal["billed"] = "billed"
    source_completeness: Literal["unknown"] = "unknown"
    synthetic: bool = True
    record_count: int
    unmatched_record_count: int
    provisional_record_count: int
    sources: list[SourceStatus]
    currencies: list[CurrencyTotals]
    required_tags: Tags
    excluded_record_count: int
    ambiguous_record_count: int


class SelectedRecord(Model):
    connection_id: str
    record: BillingRecord
    status: Literal["excluded", "unmatched", "attributed", "ambiguous"]
    matched_component_ids: list[str]


class SelectionPreview(Model):
    start: date
    end: date
    required_tags: Tags
    synthetic: bool = True
    source_completeness: Literal["unknown"] = "unknown"
    sources: list[SourceStatus]
    total_records: int
    included_record_count: int
    excluded_record_count: int
    ambiguous_record_count: int
    limit: int
    offset: int
    records: list[SelectedRecord]
