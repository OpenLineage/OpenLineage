# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from typing import Any, Literal, TypeAlias

import attr
from openlineage.client.generated.base import InputDatasetFacet, OutputDatasetFacet
from openlineage.client.utils import RedactMixin


@attr.define
class BinarySubsetCondition(RedactMixin):
    left: BaseSubsetCondition
    right: BaseSubsetCondition
    operator: str
    """
    Allowed values: 'AND' or 'OR'

    Example: AND
    """
    type: Literal["binary"] = "binary"  # noqa: A003

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/BinarySubsetCondition"


@attr.define
class CompareSubsetCondition(RedactMixin):
    left: FieldBaseCompareExpression | LiteralCompareExpression
    right: FieldBaseCompareExpression | LiteralCompareExpression
    comparison: str
    """
    Allowed values: 'EQUAL', 'GREATER_THAN', 'GREATER_EQUAL_THAN', 'LESS_THAN', 'LESS_EQUAL_THAN'

    Example: EQUAL
    """
    type: Literal["compare"] = "compare"  # noqa: A003

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/CompareSubsetCondition"


@attr.define
class FieldBaseCompareExpression(RedactMixin):
    field: str
    type: Literal["field"] = "field"  # noqa: A003

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/FieldBaseCompareExpression"


@attr.define
class InputSubsetInputDatasetFacet(InputDatasetFacet):
    inputCondition: BaseSubsetCondition  # noqa: N815

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/InputSubsetInputDatasetFacet"


@attr.define
class LiteralCompareExpression(RedactMixin):
    value: str
    type: Literal["literal"] = "literal"  # noqa: A003

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/LiteralCompareExpression"


@attr.define
class LocationSubsetCondition(RedactMixin):
    locations: list[str]
    type: Literal["location"] = "location"  # noqa: A003

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/LocationSubsetCondition"


@attr.define
class OutputSubsetOutputDatasetFacet(OutputDatasetFacet):
    outputCondition: BaseSubsetCondition  # noqa: N815

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/OutputSubsetOutputDatasetFacet"


BaseSubsetDatasetFacet: TypeAlias = InputSubsetInputDatasetFacet | OutputSubsetOutputDatasetFacet


@attr.define
class Partition(RedactMixin):
    dimensions: dict[str, Any]
    identifier: str | None = attr.field(default=None)
    """Optionally provided identifier of the partition specified"""


@attr.define
class PartitionSubsetCondition(RedactMixin):
    partitions: list[Partition]
    type: Literal["partition"] = "partition"  # noqa: A003

    @staticmethod
    def _get_schema() -> str:
        return "https://openlineage.io/spec/facets/1-0-0/BaseSubsetDatasetFacet.json#/$defs/PartitionSubsetCondition"


BaseSubsetCondition: TypeAlias = (
    LocationSubsetCondition | PartitionSubsetCondition | BinarySubsetCondition | CompareSubsetCondition
)
"""
The condition to define a subset
"""
