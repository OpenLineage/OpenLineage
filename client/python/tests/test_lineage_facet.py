# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from collections.abc import Callable
from typing import Literal, get_type_hints

import pytest
from openlineage.client.facet_v2 import lineage
from openlineage.client.serde import Serde


def test_lineage_discriminators_use_literals() -> None:
    assert get_type_hints(lineage.LineageDatasetEntry)["type"] == Literal["DATASET"]
    assert get_type_hints(lineage.LineageDatasetInput)["type"] == Literal["DATASET"]
    assert get_type_hints(lineage.LineageJobEntry)["type"] == Literal["JOB"]
    assert get_type_hints(lineage.LineageJobInput)["type"] == Literal["JOB"]


def test_lineage_job_facet_serializes_dataset_and_job_variants() -> None:
    source_dataset = lineage.LineageDatasetInput(
        namespace="postgresql://warehouse",
        name="raw.orders",
        type="DATASET",
        field="customer_id",
        transformations=[lineage.LineageTransformation(type="DIRECT", subtype="IDENTITY")],
    )
    source_job = lineage.LineageJobInput(
        namespace="https://example.com/jobs",
        name="enrich_orders",
        type="JOB",
    )
    dataset_entry = lineage.LineageDatasetEntry(
        namespace="postgresql://warehouse",
        name="analytics.orders",
        type="DATASET",
        inputs=[source_dataset, source_job],
        fields={"customer_id": lineage.LineageFieldEntry(inputs=[source_dataset])},
    )
    job_entry = lineage.LineageJobEntry(
        namespace="https://example.com/jobs",
        name="publish_orders",
        type="JOB",
        inputs=[source_dataset],
    )

    serialized = Serde.to_dict(
        lineage.LineageJobFacet(
            entries=[dataset_entry, job_entry],
            producer="https://example.com/lineage",
        )
    )

    assert serialized["_schemaURL"].endswith("LineageFacet.json#/$defs/LineageJobFacet")
    assert [entry["type"] for entry in serialized["entries"]] == ["DATASET", "JOB"]
    assert [source["type"] for source in serialized["entries"][0]["inputs"]] == ["DATASET", "JOB"]


def test_lineage_dataset_facet_preserves_explicit_empty_inputs() -> None:
    facet = lineage.LineageDatasetFacet(
        inputs=[],
        fields={
            "generated_at": lineage.LineageFieldEntry(
                inputs=[
                    lineage.LineageJobInput(
                        type="JOB",
                        transformations=[lineage.LineageTransformation(type="DIRECT", subtype="GENERATION")],
                    )
                ]
            )
        },
        producer="https://example.com/catalog",
    )

    serialized = Serde.to_dict(facet)

    assert serialized["_schemaURL"].endswith("LineageFacet.json#/$defs/LineageDatasetFacet")
    assert serialized["inputs"] == []
    assert serialized["fields"]["generated_at"]["inputs"][0]["type"] == "JOB"


def test_lineage_dataset_inputs_are_omitted_when_unspecified() -> None:
    source_job = lineage.LineageJobInput(type="JOB")
    fields = {"generated_at": lineage.LineageFieldEntry(inputs=[source_job])}

    dataset_facet = lineage.LineageDatasetFacet(
        fields=fields,
        producer="https://example.com/catalog",
    )
    dataset_entry = lineage.LineageDatasetEntry(
        namespace="postgresql://warehouse",
        name="analytics.generated",
        type="DATASET",
        fields=fields,
    )
    dataset_entry_with_empty_inputs = lineage.LineageDatasetEntry(
        namespace="postgresql://warehouse",
        name="analytics.without_upstream",
        type="DATASET",
        inputs=[],
    )

    serialized_facet = Serde.to_dict(dataset_facet)
    serialized_entries = Serde.to_dict(
        lineage.LineageJobFacet(
            entries=[dataset_entry, dataset_entry_with_empty_inputs],
            producer="https://example.com/lineage",
        )
    )["entries"]

    assert "inputs" not in serialized_facet
    assert "inputs" not in serialized_entries[0]
    assert serialized_entries[1]["inputs"] == []


def test_lineage_paths_and_subfields_are_serialized() -> None:
    city = lineage.LineagePathSegment(type="FIELD", name="city")
    source = lineage.LineageDatasetInput(
        namespace="postgresql://warehouse",
        name="raw.orders",
        type="DATASET",
        field="address",
        path=[city],
    )
    entry = lineage.LineageFieldEntry(
        inputs=[source],
        subfields=[lineage.LineageSubfieldEntry(path=[city], inputs=[source])],
    )

    serialized = Serde.to_dict(entry)

    path = [{"type": "FIELD", "name": "city"}]
    assert serialized["inputs"][0]["path"] == path
    assert serialized["subfields"][0]["path"] == path
    assert serialized["subfields"][0]["inputs"][0]["path"] == path


def test_lineage_paths_and_subfields_are_omitted_when_unspecified() -> None:
    source = lineage.LineageDatasetInput(
        namespace="postgresql://warehouse",
        name="raw.orders",
        type="DATASET",
        field="address",
    )

    serialized = Serde.to_dict(lineage.LineageFieldEntry(inputs=[source]))

    assert "subfields" not in serialized
    assert "path" not in serialized["inputs"][0]


@pytest.mark.parametrize(
    "factory",
    [
        lambda: lineage.LineageJobEntry(type="JOB", namespace="jobs"),
        lambda: lineage.LineageJobEntry(type="JOB", name="job"),
        lambda: lineage.LineageJobInput(type="JOB", namespace="jobs"),
        lambda: lineage.LineageJobInput(type="JOB", name="job"),
    ],
)
def test_lineage_job_identity_fields_must_be_paired(factory: Callable[[], object]) -> None:
    with pytest.raises(ValueError, match="required when"):
        factory()


def test_lineage_dataset_input_path_requires_field() -> None:
    with pytest.raises(ValueError, match="field required when path is set"):
        lineage.LineageDatasetInput(
            namespace="postgresql://warehouse",
            name="raw.orders",
            type="DATASET",
            path=[lineage.LineagePathSegment(type="FIELD", name="city")],
        )
