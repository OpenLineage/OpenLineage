# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import copy
from typing import TYPE_CHECKING, Any

import attr
import pytest
from openlineage.client import event_v2
from openlineage.client.client import OpenLineageClient, OpenLineageConfig
from openlineage.client.facet_v2 import (
    DatasetFacet,
    JobFacet,
    RunFacet,
    column_lineage_dataset,
    lineage,
)
from openlineage.client.lineage import (
    LineageCompatibility,
    LineageCompatibilityConverter,
    LineageConfig,
)
from openlineage.client.run import (
    Job as V1Job,
)
from openlineage.client.run import (
    JobEvent as V1JobEvent,
)
from openlineage.client.run import (
    Run as V1Run,
)
from openlineage.client.run import (
    RunEvent as V1RunEvent,
)
from openlineage.client.run import (
    RunState as V1RunState,
)
from openlineage.client.serde import Serde
from openlineage.client.transport.noop import NoopConfig, NoopTransport

if TYPE_CHECKING:
    from pathlib import Path

EVENT_TIME = "2026-04-01T10:00:00Z"
RUN_ID = "69f4acab-b87d-4fc0-b27b-8ea950370ff3"
PRODUCER = "https://example.com/producer"
FACET_PRODUCER = "https://example.com/lineage-producer"


@attr.define
class _CustomDatasetFacet(DatasetFacet):
    custom_key: str = "value"

    @staticmethod
    def _get_schema() -> str:
        return "https://example.com/schemas/CustomDatasetFacet.json"


@attr.define
class _CustomJobFacet(JobFacet):
    custom_key: str = "value"

    @staticmethod
    def _get_schema() -> str:
        return "https://example.com/schemas/CustomJobFacet.json"


@attr.define
class _CustomRunFacet(RunFacet):
    custom_key: str = "value"

    @staticmethod
    def _get_schema() -> str:
        return "https://example.com/schemas/CustomRunFacet.json"


def _run_event(
    *,
    inputs: list[event_v2.InputDataset] | None = None,
    outputs: list[event_v2.OutputDataset] | None = None,
    job_facets: dict[str, JobFacet] | None = None,
    run_facets: dict[str, RunFacet] | None = None,
    job_namespace: str = "jobs",
    job_name: str = "etl",
    producer: str = PRODUCER,
) -> event_v2.RunEvent:
    return event_v2.RunEvent(
        eventType=event_v2.RunState.COMPLETE,
        eventTime=EVENT_TIME,
        run=event_v2.Run(runId=RUN_ID, facets=run_facets or {}),
        job=event_v2.Job(namespace=job_namespace, name=job_name, facets=job_facets or {}),
        producer=producer,
        inputs=inputs if inputs is not None else [],
        outputs=outputs if outputs is not None else [],
    )


def _job_event(
    *,
    inputs: list[event_v2.InputDataset] | None = None,
    outputs: list[event_v2.OutputDataset] | None = None,
    job_facets: dict[str, JobFacet] | None = None,
) -> event_v2.JobEvent:
    return event_v2.JobEvent(
        eventTime=EVENT_TIME,
        job=event_v2.Job(namespace="jobs", name="etl", facets=job_facets or {}),
        producer=PRODUCER,
        inputs=inputs if inputs is not None else [],
        outputs=outputs if outputs is not None else [],
    )


def _cll_facet(
    *,
    fields: dict[str, column_lineage_dataset.Fields] | None = None,
    dataset: list[column_lineage_dataset.InputField] | None = None,
    producer: str = PRODUCER,
    deleted: bool | None = None,
) -> column_lineage_dataset.ColumnLineageDatasetFacet:
    return column_lineage_dataset.ColumnLineageDatasetFacet(
        fields=fields if fields is not None else {},
        dataset=dataset,
        producer=producer,
        deleted=deleted,
    )


# ---------------------------------------------------------------------------
# Configuration tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, LineageCompatibility.NONE),
        ("", LineageCompatibility.NONE),
        ("   ", LineageCompatibility.NONE),
        ("none", LineageCompatibility.NONE),
        ("LEGACY", LineageCompatibility.LEGACY),
        (" modern ", LineageCompatibility.MODERN),
        ("Both", LineageCompatibility.BOTH),
        (LineageCompatibility.BOTH, LineageCompatibility.BOTH),
    ],
)
def test_lineage_compatibility_from_value(
    raw: LineageCompatibility | str | None, expected: LineageCompatibility
) -> None:
    assert LineageCompatibility.from_value(raw) == expected
    assert LineageConfig(compatibility=raw).compatibility == expected  # type: ignore[arg-type]


@pytest.mark.parametrize("raw", ["invalid", "all", True, 42, ["both"], {"mode": "both"}])
def test_lineage_compatibility_from_value_rejects_invalid(raw: Any) -> None:
    with pytest.raises(ValueError, match="Unsupported lineage compatibility mode"):
        LineageCompatibility.from_value(raw)


def test_openlineage_config_from_dict_lineage() -> None:
    default_cfg = OpenLineageConfig.from_dict({})
    assert default_cfg.lineage.compatibility == LineageCompatibility.NONE

    dict_cfg = OpenLineageConfig.from_dict({"lineage": {"compatibility": "both"}})
    assert dict_cfg.lineage.compatibility == LineageCompatibility.BOTH

    obj_cfg = OpenLineageConfig.from_dict(
        {"lineage": LineageConfig(compatibility=LineageCompatibility.MODERN)}
    )
    assert obj_cfg.lineage.compatibility == LineageCompatibility.MODERN

    with pytest.raises(TypeError, match="Lineage config"):
        OpenLineageConfig.from_dict({"lineage": "both"})


def test_client_reads_lineage_compatibility_from_env_and_yaml(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config_file = tmp_path / "openlineage.yml"
    config_file.write_text(
        "transport:\n  type: console\nlineage:\n  compatibility: legacy\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("OPENLINEAGE_CONFIG", str(config_file))
    client_yaml = OpenLineageClient()
    assert client_yaml.config.lineage.compatibility == LineageCompatibility.LEGACY

    monkeypatch.setenv("OPENLINEAGE__LINEAGE__COMPATIBILITY", "both")
    client_env = OpenLineageClient()
    # YAML config takes precedence over env vars per OpenLineageClient.config precedence
    assert client_env.config.lineage.compatibility == LineageCompatibility.LEGACY

    monkeypatch.delenv("OPENLINEAGE_CONFIG")
    monkeypatch.setattr(OpenLineageClient, "_find_yaml_config_path", staticmethod(lambda: None))
    client_env_only = OpenLineageClient(config={"transport": {"type": "console"}})
    assert client_env_only.config.lineage.compatibility == LineageCompatibility.BOTH

    client_explicit = OpenLineageClient(
        config={"transport": {"type": "console"}, "lineage": {"compatibility": "modern"}}
    )
    assert client_explicit.config.lineage.compatibility == LineageCompatibility.MODERN


def test_client_raises_on_invalid_lineage_compatibility() -> None:
    with pytest.raises(ValueError, match="Unsupported lineage compatibility mode"):
        OpenLineageClient(config={"transport": {"type": "console"}, "lineage": {"compatibility": "bogus"}})


# ---------------------------------------------------------------------------
# Legacy mode (LineageJobFacet -> inputs / outputs / columnLineage)
# ---------------------------------------------------------------------------


def test_legacy_mode_creates_inputs_outputs_and_column_lineage() -> None:
    lineage_facet = lineage.LineageJobFacet(
        producer=FACET_PRODUCER,
        entries=[
            lineage.LineageDatasetEntry(
                namespace="db",
                name="analytics.orders",
                type="DATASET",
                inputs=[
                    lineage.LineageDatasetInput(namespace="db", name="raw.orders", type="DATASET"),
                    lineage.LineageDatasetInput(
                        namespace="db",
                        name="raw.orders",
                        type="DATASET",
                        field="status",
                        transformations=[
                            lineage.LineageTransformation(
                                type="INDIRECT",
                                subtype="FILTER",
                                description="status = 'PAID'",
                                masking=False,
                            )
                        ],
                    ),
                    lineage.LineageJobInput(namespace="jobs", name="upstream_job", type="JOB"),
                ],
                fields={
                    "order_id": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="db",
                                name="raw.orders",
                                type="DATASET",
                                field="id",
                                transformations=[
                                    lineage.LineageTransformation(type="DIRECT", subtype="IDENTITY")
                                ],
                            ),
                            lineage.LineageDatasetInput(
                                namespace="db",
                                name="raw.fallback_no_field",
                                type="DATASET",
                            ),
                        ]
                    ),
                    "generated_at": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageJobInput(
                                type="JOB",
                                transformations=[
                                    lineage.LineageTransformation(type="DIRECT", subtype="GENERATION")
                                ],
                            )
                        ]
                    ),
                    "explicit_empty": lineage.LineageFieldEntry(inputs=[]),
                },
            ),
            # Anonymous own-job entry -> inputs added to event.inputs
            lineage.LineageJobEntry(
                type="JOB",
                inputs=[lineage.LineageDatasetInput(namespace="db", name="raw.own_job", type="DATASET")],
            ),
            # Matching own-job entry -> inputs added to event.inputs
            lineage.LineageJobEntry(
                type="JOB",
                namespace="jobs",
                name="etl",
                inputs=[
                    lineage.LineageDatasetInput(namespace="db", name="raw.named_own_job", type="DATASET")
                ],
            ),
            # Cross-job entry targeting another job -> must NOT be added to event.inputs
            lineage.LineageJobEntry(
                type="JOB",
                namespace="jobs",
                name="daily.load",
                inputs=[lineage.LineageDatasetInput(namespace="db", name="raw.other_job", type="DATASET")],
            ),
        ],
    )
    event = _run_event(job_facets={"lineage": lineage_facet})
    original_json = Serde.to_json(event)

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY)

    # Original event is never mutated
    assert Serde.to_json(event) == original_json

    input_ids = [(d.namespace, d.name) for d in converted.inputs or []]
    assert input_ids == [
        ("db", "raw.orders"),
        ("db", "raw.fallback_no_field"),
        ("db", "raw.own_job"),
        ("db", "raw.named_own_job"),
    ]
    assert ("db", "raw.other_job") not in input_ids

    assert len(converted.outputs or []) == 1
    out = (converted.outputs or [])[0]
    assert (out.namespace, out.name) == ("db", "analytics.orders")

    cll = (out.facets or {})["columnLineage"]
    assert isinstance(cll, column_lineage_dataset.ColumnLineageDatasetFacet)
    assert cll._producer == FACET_PRODUCER
    assert len(cll.dataset or []) == 1
    assert (cll.dataset or [])[0].field == "status"
    assert (cll.dataset or [])[0].transformations == [
        column_lineage_dataset.Transformation(
            type="INDIRECT",
            subtype="FILTER",
            description="status = 'PAID'",
            masking=False,
        )
    ]

    assert set(cll.fields.keys()) == {"order_id", "explicit_empty"}
    assert "generated_at" not in cll.fields
    assert len(cll.fields["order_id"].inputFields) == 1
    assert cll.fields["order_id"].inputFields[0].field == "id"
    assert cll.fields["explicit_empty"].inputFields == []


def test_legacy_mode_merges_existing_cll_and_dedups_ignoring_additional_properties() -> None:
    existing_dataset_input = column_lineage_dataset.InputField(
        namespace="db",
        name="raw.orders",
        field="status",
    ).with_additional_properties(customProp="dataset-meta")
    existing_field_input = column_lineage_dataset.InputField(
        namespace="db",
        name="raw.orders",
        field="id",
    ).with_additional_properties(customProp="field-meta")
    existing_field = column_lineage_dataset.Fields(
        inputFields=[existing_field_input],
        transformationDescription="keep description",
        transformationType="IDENTITY",
    ).with_additional_properties(fieldExtra="keep-field-extra")
    existing_cll = _cll_facet(
        fields={"order_id": existing_field},
        dataset=[existing_dataset_input],
        producer="https://example.com/original-cll",
    ).with_additional_properties(facetExtra="keep-facet-extra")
    existing_cll._schemaURL = "https://example.com/custom/ColumnLineage.json"

    lineage_facet = lineage.LineageJobFacet(
        producer=FACET_PRODUCER,
        entries=[
            lineage.LineageDatasetEntry(
                namespace="db",
                name="analytics.orders",
                type="DATASET",
                inputs=[
                    lineage.LineageDatasetInput(
                        namespace="db",
                        name="raw.orders",
                        type="DATASET",
                        field="status",
                    ),
                    lineage.LineageDatasetInput(
                        namespace="db",
                        name="raw.customers",
                        type="DATASET",
                        field="region",
                    ),
                ],
                fields={
                    "order_id": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="db",
                                name="raw.orders",
                                type="DATASET",
                                field="id",
                            ),
                            lineage.LineageDatasetInput(
                                namespace="db",
                                name="raw.orders",
                                type="DATASET",
                                field="alt_id",
                            ),
                        ]
                    ),
                    "customer_name": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="db",
                                name="raw.customers",
                                type="DATASET",
                                field="name",
                            )
                        ]
                    ),
                },
            )
        ],
    )

    event = _run_event(
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="analytics.orders",
                facets={"columnLineage": existing_cll, "custom": _CustomDatasetFacet(custom_key="ok")},
            )
        ],
        job_facets={"lineage": lineage_facet},
    )

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.BOTH)
    out = (converted.outputs or [])[0]
    merged_cll = (out.facets or {})["columnLineage"]
    assert isinstance(merged_cll, column_lineage_dataset.ColumnLineageDatasetFacet)
    assert merged_cll._producer == "https://example.com/original-cll"
    assert merged_cll._schemaURL == "https://example.com/custom/ColumnLineage.json"
    assert getattr(merged_cll, "facetExtra") == "keep-facet-extra"

    # Existing dataset input with customProp was NOT duplicated; only missing region was added
    assert [(i.name, i.field) for i in merged_cll.dataset or []] == [
        ("raw.orders", "status"),
        ("raw.customers", "region"),
    ]
    assert getattr((merged_cll.dataset or [])[0], "customProp") == "dataset-meta"

    # Existing field input with customProp was NOT duplicated; metadata & extra prop preserved
    order_id_field = merged_cll.fields["order_id"]
    assert order_id_field.transformationDescription == "keep description"
    assert order_id_field.transformationType == "IDENTITY"
    assert getattr(order_id_field, "fieldExtra") == "keep-field-extra"
    assert [(i.name, i.field) for i in order_id_field.inputFields] == [
        ("raw.orders", "id"),
        ("raw.orders", "alt_id"),
    ]
    assert getattr(order_id_field.inputFields[0], "customProp") == "field-meta"

    assert [(i.name, i.field) for i in merged_cll.fields["customer_name"].inputFields] == [
        ("raw.customers", "name")
    ]
    assert (out.facets or {})["custom"] == _CustomDatasetFacet(custom_key="ok")

    # Running BOTH a second time must be strictly idempotent
    converted_dict = Serde.to_dict(converted)
    converted_again = LineageCompatibilityConverter.convert(converted, LineageCompatibility.BOTH)
    assert Serde.to_dict(converted_again) == converted_dict


def test_legacy_mode_skips_deleted_and_custom_column_lineage_slots() -> None:
    lineage_facet = lineage.LineageJobFacet(
        entries=[
            lineage.LineageDatasetEntry(
                namespace="db",
                name="out_deleted",
                type="DATASET",
                fields={
                    "a": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(namespace="db", name="src", type="DATASET", field="a")
                        ]
                    )
                },
            ),
            lineage.LineageDatasetEntry(
                namespace="db",
                name="out_custom",
                type="DATASET",
                fields={
                    "b": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(namespace="db", name="src", type="DATASET", field="b")
                        ]
                    )
                },
            ),
        ]
    )
    deleted_cll = _cll_facet(deleted=True)
    custom_cll = _CustomDatasetFacet(custom_key="opaque")
    event = _run_event(
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="out_deleted",
                facets={"columnLineage": deleted_cll},
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out_custom",
                facets={"columnLineage": custom_cll},
            ),
        ],
        job_facets={"lineage": lineage_facet},
    )

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY)
    outputs_by_name = {o.name: o for o in converted.outputs or []}
    assert (outputs_by_name["out_deleted"].facets or {})["columnLineage"] is deleted_cll
    assert (outputs_by_name["out_custom"].facets or {})["columnLineage"] is custom_cll
    assert [(i.namespace, i.name) for i in converted.inputs or []] == [("db", "src")]


def test_legacy_mode_dedups_across_duplicate_outputs_for_same_target() -> None:
    lineage_facet = lineage.LineageJobFacet(
        entries=[
            lineage.LineageDatasetEntry(
                namespace="db",
                name="analytics.orders",
                type="DATASET",
                fields={
                    "col_a": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="db", name="raw.a", type="DATASET", field="a"
                            )
                        ]
                    ),
                    "col_b": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="db", name="raw.b", type="DATASET", field="b"
                            ),
                            lineage.LineageDatasetInput(
                                namespace="db", name="raw.b2", type="DATASET", field="b2"
                            ),
                        ]
                    ),
                },
            )
        ]
    )
    event = _run_event(
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="analytics.orders",
                facets={
                    "columnLineage": _cll_facet(
                        fields={
                            "col_a": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(namespace="db", name="raw.a", field="a")
                                ]
                            )
                        }
                    )
                },
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="analytics.orders",
                facets={
                    "columnLineage": _cll_facet(
                        fields={
                            "col_b": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(namespace="db", name="raw.b", field="b")
                                ]
                            )
                        }
                    )
                },
            ),
        ],
        job_facets={"lineage": lineage_facet},
    )

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY)
    out0, out1 = converted.outputs or []
    cll0 = (out0.facets or {})["columnLineage"]
    cll1 = (out1.facets or {})["columnLineage"]
    assert isinstance(cll0, column_lineage_dataset.ColumnLineageDatasetFacet)
    assert isinstance(cll1, column_lineage_dataset.ColumnLineageDatasetFacet)
    assert set(cll0.fields.keys()) == {"col_a"}
    assert [(i.name, i.field) for i in cll1.fields["col_b"].inputFields] == [
        ("raw.b", "b"),
        ("raw.b2", "b2"),
    ]


# ---------------------------------------------------------------------------
# Modern mode (inputs / outputs / columnLineage -> LineageJobFacet)
# ---------------------------------------------------------------------------


def test_modern_mode_single_output_preserves_all_event_inputs_with_partial_cll() -> None:
    event = _run_event(
        inputs=[
            event_v2.InputDataset(namespace="db", name="raw.orders"),
            event_v2.InputDataset(namespace="db", name="raw.untracked_by_cll"),
        ],
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="analytics.orders",
                facets={
                    "columnLineage": _cll_facet(
                        fields={
                            "order_id": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(
                                        namespace="db",
                                        name="raw.orders",
                                        field="id",
                                        transformations=[
                                            column_lineage_dataset.Transformation(
                                                type="DIRECT", subtype="IDENTITY"
                                            )
                                        ],
                                    )
                                ]
                            )
                        },
                        dataset=[
                            column_lineage_dataset.InputField(
                                namespace="db", name="raw.orders", field="status"
                            )
                        ],
                    )
                },
            )
        ],
    )

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN)
    lineage_facet = (converted.job.facets or {})["lineage"]
    assert isinstance(lineage_facet, lineage.LineageJobFacet)
    assert lineage_facet._producer == PRODUCER
    assert len(lineage_facet.entries) == 1
    entry = lineage_facet.entries[0]
    assert isinstance(entry, lineage.LineageDatasetEntry)
    assert (entry.namespace, entry.name) == ("db", "analytics.orders")
    assert [(i.name, i.field) for i in entry.inputs or [] if isinstance(i, lineage.LineageDatasetInput)] == [
        ("raw.orders", None),
        ("raw.untracked_by_cll", None),
        ("raw.orders", "status"),
    ]
    assert entry.fields is not None
    assert list(entry.fields.keys()) == ["order_id"]


def test_modern_mode_single_output_with_cll_and_empty_event_inputs_omits_inputs_key() -> None:
    event = _run_event(
        inputs=[],
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="analytics.orders",
                facets={
                    "columnLineage": _cll_facet(
                        fields={
                            "order_id": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(
                                        namespace="db", name="raw.orders", field="id"
                                    )
                                ]
                            )
                        }
                    )
                },
            )
        ],
    )

    modern = LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN)
    entry_dict = Serde.to_dict(modern)["job"]["facets"]["lineage"]["entries"][0]
    assert "inputs" not in entry_dict
    assert "order_id" in entry_dict["fields"]
    # MODERN does not backfill event.inputs
    assert modern.inputs == []

    # BOTH backfills event.inputs from CLL and stays idempotent
    both = LineageCompatibilityConverter.convert(event, LineageCompatibility.BOTH)
    assert [(i.namespace, i.name) for i in both.inputs or []] == [("db", "raw.orders")]
    both_dict = Serde.to_dict(both)
    both_entry_dict = both_dict["job"]["facets"]["lineage"]["entries"][0]
    assert "inputs" not in both_entry_dict
    assert Serde.to_dict(LineageCompatibilityConverter.convert(both, LineageCompatibility.BOTH)) == both_dict


def test_modern_mode_multi_output_omits_cartesian_inputs_on_cll_outputs() -> None:
    event = _run_event(
        inputs=[
            event_v2.InputDataset(namespace="db", name="raw.a"),
            event_v2.InputDataset(namespace="db", name="raw.b"),
        ],
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="out.with_cll",
                facets={
                    "columnLineage": _cll_facet(
                        fields={
                            "col_a": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(namespace="db", name="raw.a", field="a")
                                ]
                            )
                        }
                    )
                },
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out.without_cll",
            ),
        ],
    )

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN)
    entries = {e["name"]: e for e in Serde.to_dict(converted)["job"]["facets"]["lineage"]["entries"]}
    assert "inputs" not in entries["out.with_cll"]
    assert list(entries["out.with_cll"]["fields"].keys()) == ["col_a"]

    assert [i["name"] for i in entries["out.without_cll"]["inputs"]] == ["raw.a", "raw.b"]
    assert "fields" not in entries["out.without_cll"]


def test_modern_mode_empty_deleted_custom_and_malformed_cll_fall_back_to_event_inputs() -> None:
    malformed_input: Any = column_lineage_dataset.InputField(namespace=None, name="bad", field="x")  # type: ignore[arg-type]
    event = _run_event(
        inputs=[event_v2.InputDataset(namespace="db", name="raw.orders")],
        outputs=[
            event_v2.OutputDataset(
                namespace="db", name="out.empty_cll", facets={"columnLineage": _cll_facet()}
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out.deleted_cll",
                facets={
                    "columnLineage": _cll_facet(
                        deleted=True,
                        fields={
                            "id": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(
                                        namespace="db", name="raw.ignored", field="id"
                                    )
                                ]
                            )
                        },
                    )
                },
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out.custom_cll",
                facets={"columnLineage": _CustomDatasetFacet(custom_key="opaque")},
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out.malformed_cll",
                facets={
                    "columnLineage": _cll_facet(
                        dataset=[malformed_input],
                        fields={"x": column_lineage_dataset.Fields(inputFields=[malformed_input])},
                    )
                },
            ),
        ],
    )

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN)
    entries = {e["name"]: e for e in Serde.to_dict(converted)["job"]["facets"]["lineage"]["entries"]}
    for name in ("out.empty_cll", "out.deleted_cll", "out.custom_cll", "out.malformed_cll"):
        assert [i["name"] for i in entries[name]["inputs"]] == ["raw.orders"]
        assert "fields" not in entries[name]


def test_modern_mode_output_without_inputs_omits_inputs() -> None:
    event = _run_event(
        inputs=[],
        outputs=[event_v2.OutputDataset(namespace="db", name="generated.table")],
    )
    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN)
    entry_dict = Serde.to_dict(converted)["job"]["facets"]["lineage"]["entries"][0]
    assert "inputs" not in entry_dict
    assert "fields" not in entry_dict


def test_modern_mode_no_outputs_is_noop() -> None:
    event = _run_event(
        inputs=[event_v2.InputDataset(namespace="db", name="raw.orders")],
        outputs=[],
    )
    assert LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN) is event


def test_deleted_or_custom_lineage_facet_is_never_overwritten_or_translated() -> None:
    deleted_lineage = lineage.LineageJobFacet(entries=[], deleted=True)
    custom_lineage = _CustomJobFacet(custom_key="custom")
    for facet in (deleted_lineage, custom_lineage):
        event = _run_event(
            inputs=[event_v2.InputDataset(namespace="db", name="raw.a")],
            outputs=[event_v2.OutputDataset(namespace="db", name="out.a")],
            job_facets={"lineage": facet},
        )
        for mode in LineageCompatibility:
            converted = LineageCompatibilityConverter.convert(event, mode)
            assert converted is event
            assert (converted.job.facets or {})["lineage"] is facet


# ---------------------------------------------------------------------------
# Idempotency, immutability, and schema invariants across modes
# ---------------------------------------------------------------------------


def _idempotency_cases() -> list[tuple[str, event_v2.RunEvent | event_v2.JobEvent]]:
    return [
        (
            "legacy-dataset-only",
            _run_event(
                inputs=[event_v2.InputDataset(namespace="db", name="raw.orders")],
                outputs=[event_v2.OutputDataset(namespace="db", name="analytics.orders")],
                run_facets={"customRun": _CustomRunFacet(custom_key="r")},
                job_facets={"customJob": _CustomJobFacet(custom_key="j")},
            ),
        ),
        (
            "single-output-partial-cll",
            _run_event(
                inputs=[
                    event_v2.InputDataset(namespace="db", name="raw.orders"),
                    event_v2.InputDataset(namespace="db", name="raw.extra"),
                ],
                outputs=[
                    event_v2.OutputDataset(
                        namespace="db",
                        name="analytics.orders",
                        facets={
                            "columnLineage": _cll_facet(
                                fields={
                                    "id": column_lineage_dataset.Fields(
                                        inputFields=[
                                            column_lineage_dataset.InputField(
                                                namespace="db", name="raw.orders", field="id"
                                            )
                                        ]
                                    ),
                                    "empty_col": column_lineage_dataset.Fields(inputFields=[]),
                                }
                            )
                        },
                    )
                ],
            ),
        ),
        (
            "multi-output-mixed-cll",
            _run_event(
                inputs=[
                    event_v2.InputDataset(namespace="db", name="raw.a"),
                    event_v2.InputDataset(namespace="db", name="raw.b"),
                ],
                outputs=[
                    event_v2.OutputDataset(
                        namespace="db",
                        name="out.a",
                        facets={
                            "columnLineage": _cll_facet(
                                fields={
                                    "col": column_lineage_dataset.Fields(
                                        inputFields=[
                                            column_lineage_dataset.InputField(
                                                namespace="db", name="raw.a", field="col"
                                            )
                                        ]
                                    )
                                }
                            )
                        },
                    ),
                    event_v2.OutputDataset(namespace="db", name="out.b"),
                ],
            ),
        ),
        (
            "column-only-empty-inputs",
            _run_event(
                inputs=[],
                outputs=[
                    event_v2.OutputDataset(
                        namespace="db",
                        name="out.a",
                        facets={
                            "columnLineage": _cll_facet(
                                fields={
                                    "col": column_lineage_dataset.Fields(
                                        inputFields=[
                                            column_lineage_dataset.InputField(
                                                namespace="db", name="raw.a", field="col"
                                            )
                                        ]
                                    )
                                }
                            )
                        },
                    )
                ],
            ),
        ),
        (
            "explicit-lineage-only",
            _run_event(
                job_facets={
                    "lineage": lineage.LineageJobFacet(
                        entries=[
                            lineage.LineageDatasetEntry(
                                namespace="db",
                                name="analytics.orders",
                                type="DATASET",
                                inputs=[
                                    lineage.LineageDatasetInput(
                                        namespace="db", name="raw.orders", type="DATASET"
                                    )
                                ],
                                fields={
                                    "id": lineage.LineageFieldEntry(
                                        inputs=[
                                            lineage.LineageDatasetInput(
                                                namespace="db",
                                                name="raw.orders",
                                                type="DATASET",
                                                field="id",
                                                transformations=[
                                                    lineage.LineageTransformation(
                                                        type="DIRECT", subtype="IDENTITY"
                                                    )
                                                ],
                                            )
                                        ]
                                    )
                                },
                            )
                        ]
                    )
                }
            ),
        ),
        (
            "job-event",
            _job_event(
                inputs=[event_v2.InputDataset(namespace="db", name="raw.a")],
                outputs=[event_v2.OutputDataset(namespace="db", name="out.a")],
            ),
        ),
    ]


@pytest.mark.parametrize("mode", list(LineageCompatibility))
@pytest.mark.parametrize(
    ("case_name", "event"),
    _idempotency_cases(),
    ids=[case[0] for case in _idempotency_cases()],
)
def test_conversion_is_idempotent_and_non_mutating(
    mode: LineageCompatibility,
    case_name: str,  # noqa: ARG001
    event: event_v2.RunEvent | event_v2.JobEvent,
) -> None:
    original = copy.deepcopy(event)
    original_dict = Serde.to_dict(original)

    first = LineageCompatibilityConverter.convert(original, mode)
    assert Serde.to_dict(original) == original_dict
    first_dict = Serde.to_dict(first)

    second = LineageCompatibilityConverter.convert(first, mode)
    assert Serde.to_dict(second) == first_dict


def test_modern_mode_merges_duplicate_outputs_for_same_target() -> None:
    event = _run_event(
        inputs=[event_v2.InputDataset(namespace="db", name="raw.a")],
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="out.a",
                facets={
                    "columnLineage": _cll_facet(
                        fields={
                            "col1": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(
                                        namespace="db", name="raw.a", field="a1"
                                    )
                                ]
                            )
                        }
                    )
                },
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out.a",
                facets={
                    "columnLineage": _cll_facet(
                        fields={
                            "col2": column_lineage_dataset.Fields(
                                inputFields=[
                                    column_lineage_dataset.InputField(
                                        namespace="db", name="raw.a", field="a2"
                                    )
                                ]
                            )
                        }
                    )
                },
            ),
        ],
    )
    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.MODERN)
    facet = (converted.job.facets or {})["lineage"]
    assert isinstance(facet, lineage.LineageJobFacet)
    assert len(facet.entries) == 1
    entry = facet.entries[0]
    assert isinstance(entry, lineage.LineageDatasetEntry)
    assert entry.fields is not None
    assert set(entry.fields.keys()) == {"col1", "col2"}


def test_empty_lineage_facet_and_custom_schema_url() -> None:
    empty_lineage_event = _run_event(job_facets={"lineage": lineage.LineageJobFacet(entries=[])})
    assert LineageCompatibilityConverter.convert(empty_lineage_event, LineageCompatibility.LEGACY) is (
        empty_lineage_event
    )
    assert LineageCompatibilityConverter.convert(empty_lineage_event, LineageCompatibility.BOTH) is (
        empty_lineage_event
    )

    custom_schema_event = _run_event(
        inputs=[event_v2.InputDataset(namespace="db", name="raw.a")],
        outputs=[event_v2.OutputDataset(namespace="db", name="out.a")],
    )
    custom_schema_event.schemaURL = "https://example.com/custom/RunEvent.json"
    converted = LineageCompatibilityConverter.convert(custom_schema_event, LineageCompatibility.MODERN)
    assert converted.schemaURL == "https://example.com/custom/RunEvent.json"


# ---------------------------------------------------------------------------
# Event types & OpenLineageClient integration
# ---------------------------------------------------------------------------


def test_dataset_event_and_v1_events_are_untouched() -> None:
    dataset_event = event_v2.DatasetEvent(
        eventTime=EVENT_TIME,
        producer=PRODUCER,
        dataset=event_v2.StaticDataset(namespace="db", name="analytics.orders"),
    )
    v1_run = V1RunEvent(
        eventType=V1RunState.COMPLETE,
        eventTime=EVENT_TIME,
        run=V1Run(runId=RUN_ID),
        job=V1Job(namespace="jobs", name="etl"),
        producer=PRODUCER,
    )
    v1_job = V1JobEvent(
        eventTime=EVENT_TIME,
        producer=PRODUCER,
        schemaURL="https://openlineage.io/spec/1-0-5/OpenLineage.json#/definitions/JobEvent",
        job=V1Job(namespace="jobs", name="etl"),
    )

    for ev in (dataset_event, v1_run, v1_job):
        for mode in LineageCompatibility:
            assert LineageCompatibilityConverter.convert(ev, mode) is ev


def test_client_emit_applies_lineage_compatibility_and_dataset_reducer(transport: Any) -> None:
    client = OpenLineageClient(
        transport=transport,
        config={
            "dataset": {"reducing_enabled": True},
            "lineage": {"compatibility": "both"},
        },
    )
    event = _run_event(
        inputs=[
            event_v2.InputDataset(namespace="s3://warehouse", name="/data/raw/dt=2026-04-01"),
            event_v2.InputDataset(namespace="s3://warehouse", name="/data/raw/dt=2026-04-02"),
        ],
        outputs=[
            event_v2.OutputDataset(namespace="s3://warehouse", name="/data/out/dt=2026-04-01"),
        ],
    )

    client.emit(event)
    emitted = transport.event
    lineage_facet = (emitted.job.facets or {})["lineage"]
    assert isinstance(lineage_facet, lineage.LineageJobFacet)
    entry = lineage_facet.entries[0]
    assert isinstance(entry, lineage.LineageDatasetEntry)
    assert (entry.namespace, entry.name) == ("s3://warehouse", "/data/out")
    assert [
        (i.namespace, i.name) for i in entry.inputs or [] if isinstance(i, lineage.LineageDatasetInput)
    ] == [("s3://warehouse", "/data/raw")]


def test_client_emit_converts_job_event(transport: Any) -> None:
    client = OpenLineageClient(
        transport=transport,
        config={"lineage": {"compatibility": "modern"}},
    )
    client.emit(
        _job_event(
            inputs=[event_v2.InputDataset(namespace="db", name="raw.a")],
            outputs=[event_v2.OutputDataset(namespace="db", name="out.a")],
        )
    )
    emitted = transport.event
    assert isinstance(emitted, event_v2.JobEvent)
    assert isinstance((emitted.job.facets or {})["lineage"], lineage.LineageJobFacet)


def test_client_emit_skips_conversion_when_noop_or_filtered(mocker: Any) -> None:
    spy = mocker.spy(LineageCompatibilityConverter, "convert")

    noop_client = OpenLineageClient(
        transport=NoopTransport(NoopConfig()),
        config={"lineage": {"compatibility": "both"}},
    )
    noop_client.emit(_run_event(outputs=[event_v2.OutputDataset(namespace="db", name="out.a")]))
    spy.assert_not_called()

    filtered_client = OpenLineageClient(
        config={
            "transport": {"type": "console"},
            "filters": [{"type": "exact", "match": "etl"}],
            "lineage": {"compatibility": "both"},
        }
    )
    filtered_client.emit(_run_event(outputs=[event_v2.OutputDataset(namespace="db", name="out.a")]))
    spy.assert_not_called()


def test_client_emit_dataset_reducer_produces_same_canonical_datasets_in_legacy_and_both(
    transport: Any,
) -> None:
    partitioned_event = _run_event(
        inputs=[
            event_v2.InputDataset(namespace="s3://warehouse", name="/data/raw/dt=2026-04-01"),
            event_v2.InputDataset(namespace="s3://warehouse", name="/data/raw/dt=2026-04-02"),
        ],
        outputs=[
            event_v2.OutputDataset(namespace="s3://warehouse", name="/data/out/dt=2026-04-01"),
        ],
        job_facets={
            "lineage": lineage.LineageJobFacet(
                entries=[
                    lineage.LineageDatasetEntry(
                        namespace="s3://warehouse",
                        name="/data/out/dt=2026-04-01",
                        type="DATASET",
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="s3://warehouse",
                                name="/data/raw/dt=2026-04-01",
                                type="DATASET",
                            ),
                            lineage.LineageDatasetInput(
                                namespace="s3://warehouse",
                                name="/data/raw/dt=2026-04-02",
                                type="DATASET",
                            ),
                        ],
                    )
                ]
            )
        },
    )

    for mode in ("legacy", "both"):
        client = OpenLineageClient(
            transport=transport,
            config={
                "dataset": {"reducing_enabled": True},
                "lineage": {"compatibility": mode},
            },
        )
        client.emit(partitioned_event)
        emitted = transport.event
        assert [(i.namespace, i.name) for i in emitted.inputs or []] == [("s3://warehouse", "/data/raw")]
        assert [(o.namespace, o.name) for o in emitted.outputs or []] == [("s3://warehouse", "/data/out")]
        lf = (emitted.job.facets or {})["lineage"]
        assert isinstance(lf, lineage.LineageJobFacet)
        assert len(lf.entries) == 1
        entry = lf.entries[0]
        assert isinstance(entry, lineage.LineageDatasetEntry)
        assert (entry.namespace, entry.name) == ("s3://warehouse", "/data/out")
        assert [(i.namespace, i.name) for i in entry.inputs or []] == [("s3://warehouse", "/data/raw")]


def test_client_emit_catches_converter_error_and_emits_original(
    transport: Any, mocker: Any, caplog: pytest.LogCaptureFixture
) -> None:
    mocker.patch.object(
        LineageCompatibilityConverter,
        "convert",
        side_effect=RuntimeError("boom"),
    )
    client = OpenLineageClient(
        transport=transport,
        config={"lineage": {"compatibility": "both"}},
    )
    event = _run_event(outputs=[event_v2.OutputDataset(namespace="db", name="out.a")])
    with caplog.at_level("WARNING", logger="openlineage.client.client"):
        client.emit(event)

    assert transport.event is event
    assert "Failed to apply lineage compatibility conversion" in caplog.text


def test_client_emit_logs_debug_before_early_returns(caplog: pytest.LogCaptureFixture) -> None:
    client = OpenLineageClient(
        transport=NoopTransport(NoopConfig()),
        config={"lineage": {"compatibility": "both"}},
    )
    event = _run_event(outputs=[event_v2.OutputDataset(namespace="db", name="out.a")])
    with caplog.at_level("DEBUG", logger="openlineage.client.client"):
        client.emit(event)

    assert "OpenLineageClient will *try* to emit event" in caplog.text


def test_legacy_mode_ignores_lineage_job_entry_for_other_run_id() -> None:
    other_run_id = "01936c3e-7f0a-7000-8000-000000000999"
    lineage_facet = lineage.LineageJobFacet(
        entries=[
            lineage.LineageJobEntry(
                namespace="jobs",
                name="etl",
                runId=RUN_ID,
                type="JOB",
                inputs=[lineage.LineageDatasetInput(namespace="db", name="raw.same_run", type="DATASET")],
            ),
            lineage.LineageJobEntry(
                namespace="jobs",
                name="etl",
                runId=other_run_id,
                type="JOB",
                inputs=[lineage.LineageDatasetInput(namespace="db", name="raw.other_run", type="DATASET")],
            ),
            lineage.LineageJobEntry(
                runId=other_run_id,
                type="JOB",
                inputs=[
                    lineage.LineageDatasetInput(namespace="db", name="raw.anon_other_run", type="DATASET")
                ],
            ),
        ]
    )
    run_event = _run_event(job_facets={"lineage": lineage_facet})
    converted_run = LineageCompatibilityConverter.convert(run_event, LineageCompatibility.LEGACY)
    assert [(i.namespace, i.name) for i in converted_run.inputs or []] == [("db", "raw.same_run")]

    # JobEvent has no runId, so run-specific LineageJobEntries do not match it
    job_event = _job_event(job_facets={"lineage": lineage_facet})
    converted_job = LineageCompatibilityConverter.convert(job_event, LineageCompatibility.LEGACY)
    assert converted_job is job_event


def test_malformed_field_dict_missing_field_and_null_cll_elements_are_handled_safely() -> None:
    missing_field_input = column_lineage_dataset.InputField(
        namespace="db",
        name="raw.missing_field",
        field=None,  # type: ignore[arg-type]
    )
    valid_input = column_lineage_dataset.InputField(namespace="db", name="raw.valid", field="id")
    event = _run_event(
        inputs=[event_v2.InputDataset(namespace="db", name="raw.orders")],
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="out.dict_field",
                facets={
                    "columnLineage": _cll_facet(
                        fields={"id": {"inputFields": []}},  # type: ignore[dict-item]
                    )
                },
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out.missing_field",
                facets={
                    "columnLineage": _cll_facet(
                        dataset=[missing_field_input],
                        fields={"id": column_lineage_dataset.Fields(inputFields=[missing_field_input])},
                    )
                },
            ),
            event_v2.OutputDataset(
                namespace="db",
                name="out.null_member",
                facets={
                    "columnLineage": _cll_facet(
                        dataset=[None, valid_input],  # type: ignore[list-item]
                        fields={"id": column_lineage_dataset.Fields(inputFields=[None, valid_input])},  # type: ignore[list-item]
                    )
                },
            ),
        ],
    )

    first = LineageCompatibilityConverter.convert(event, LineageCompatibility.BOTH)
    first_dict = Serde.to_dict(first)
    entries = {e["name"]: e for e in first_dict["job"]["facets"]["lineage"]["entries"]}
    # Both out.dict_field and out.missing_field fall back to event inputs cleanly
    assert [i["name"] for i in entries["out.dict_field"]["inputs"]] == ["raw.orders"]
    assert [i["name"] for i in entries["out.missing_field"]["inputs"]] == ["raw.orders"]
    assert "fields" not in entries["out.missing_field"]
    # Second pass in BOTH mode (legacy dedup) must not raise on None members
    second = LineageCompatibilityConverter.convert(first, LineageCompatibility.BOTH)
    assert Serde.to_dict(second) == first_dict


def test_legacy_mode_skips_dataset_entry_whose_only_sources_are_foreign_job_inputs() -> None:
    lineage_facet = lineage.LineageJobFacet(
        entries=[
            lineage.LineageDatasetEntry(
                namespace="db",
                name="out.foreign_job_only",
                type="DATASET",
                inputs=[lineage.LineageJobInput(namespace="jobs", name="other_loader", type="JOB")],
            ),
            lineage.LineageDatasetEntry(
                namespace="db",
                name="out.own_job_input",
                type="DATASET",
                inputs=[lineage.LineageJobInput(namespace="jobs", name="etl", runId=RUN_ID, type="JOB")],
            ),
            lineage.LineageDatasetEntry(
                namespace="db",
                name="out.no_inputs",
                type="DATASET",
            ),
            lineage.LineageDatasetEntry(
                namespace="db",
                name="out.mixed_inputs",
                type="DATASET",
                inputs=[
                    lineage.LineageJobInput(namespace="jobs", name="other_loader", type="JOB"),
                    lineage.LineageDatasetInput(namespace="db", name="raw.src", type="DATASET"),
                ],
            ),
        ]
    )
    event = _run_event(job_facets={"lineage": lineage_facet})
    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY)
    assert [(o.namespace, o.name) for o in converted.outputs or []] == [
        ("db", "out.own_job_input"),
        ("db", "out.no_inputs"),
        ("db", "out.mixed_inputs"),
    ]
    assert [(i.namespace, i.name) for i in converted.inputs or []] == [("db", "raw.src")]


@pytest.mark.parametrize("reverse_order", [False, True])
def test_dataset_reducer_preserves_output_eligibility_when_coalescing_lineage_entries(
    transport: Any,
    reverse_order: bool,
) -> None:
    entries: list[lineage.LineageEntry] = [
        lineage.LineageDatasetEntry(
            namespace="s3://bucket",
            name="/data/out/dt=1",
            type="DATASET",
            inputs=[],
        ),
        lineage.LineageDatasetEntry(
            namespace="s3://bucket",
            name="/data/out/dt=2",
            type="DATASET",
            inputs=[lineage.LineageJobInput(namespace="jobs", name="other_loader", type="JOB")],
        ),
    ]
    if reverse_order:
        entries.reverse()
    lineage_facet = lineage.LineageJobFacet(entries=entries)
    event = _run_event(job_facets={"lineage": lineage_facet})
    client = OpenLineageClient(
        transport=transport,
        config={
            "dataset": {"reducing_enabled": True},
            "lineage": {"compatibility": "legacy"},
        },
    )
    client.emit(event)

    assert transport.event is not None
    assert [(o.namespace, o.name) for o in transport.event.outputs or []] == [("s3://bucket", "/data/out")]


def test_legacy_mode_preserves_malformed_column_lineage_field_and_converts_valid_additions() -> None:
    lineage_facet = lineage.LineageJobFacet(
        entries=[
            lineage.LineageDatasetEntry(
                namespace="db",
                name="out.orders",
                type="DATASET",
                inputs=[
                    lineage.LineageDatasetInput(namespace="db", name="raw.orders", type="DATASET"),
                    lineage.LineageDatasetInput(
                        namespace="db", name="raw.orders", type="DATASET", field="region"
                    ),
                ],
                fields={
                    "id": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="db",
                                name="raw.orders",
                                type="DATASET",
                                field="id",
                            )
                        ]
                    ),
                    "total": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="db",
                                name="raw.orders",
                                type="DATASET",
                                field="amount",
                            )
                        ]
                    ),
                },
            )
        ]
    )
    event = _run_event(
        outputs=[
            event_v2.OutputDataset(
                namespace="db",
                name="out.orders",
                facets={
                    "columnLineage": _cll_facet(
                        fields={"id": {"inputFields": []}},  # type: ignore[dict-item]
                    )
                },
            )
        ],
        job_facets={"lineage": lineage_facet},
    )

    converted = LineageCompatibilityConverter.convert(event, LineageCompatibility.LEGACY)
    converted_dict = Serde.to_dict(converted)
    cll_fields = converted_dict["outputs"][0]["facets"]["columnLineage"]["fields"]
    # Malformed producer record is preserved without raising AttributeError
    assert cll_fields["id"] == {"inputFields": []}
    # Unrelated valid field and dataset-level inputs still convert
    assert [i["field"] for i in cll_fields["total"]["inputFields"]] == ["amount"]
    assert [(i["namespace"], i["name"]) for i in converted_dict["inputs"]] == [("db", "raw.orders")]
    assert [
        (i["name"], i["field"]) for i in converted_dict["outputs"][0]["facets"]["columnLineage"]["dataset"]
    ] == [("raw.orders", "region")]


def test_dataset_reducer_merges_lineage_fields_and_trims_job_entry(transport: Any) -> None:
    lineage_facet = lineage.LineageJobFacet(
        entries=[
            lineage.LineageDatasetEntry(
                namespace="s3://warehouse",
                name="/data/out/dt=2026-04-01",
                type="DATASET",
                inputs=[
                    lineage.LineageDatasetInput(
                        namespace="s3://warehouse",
                        name="/data/raw/dt=2026-04-01",
                        type="DATASET",
                    )
                ],
                fields={
                    "user_id": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="s3://warehouse",
                                name="/data/raw/dt=2026-04-01",
                                type="DATASET",
                                field="id",
                            )
                        ]
                    ),
                    "amount": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="s3://warehouse",
                                name="/data/orders/dt=2026-04-01",
                                type="DATASET",
                                field="total",
                            )
                        ]
                    ),
                },
            ),
            lineage.LineageDatasetEntry(
                namespace="s3://warehouse",
                name="/data/out/dt=2026-04-02",
                type="DATASET",
                inputs=[
                    lineage.LineageDatasetInput(
                        namespace="s3://warehouse",
                        name="/data/raw/dt=2026-04-02",
                        type="DATASET",
                    ),
                    lineage.LineageDatasetInput(
                        namespace="s3://warehouse",
                        name="/data/extra/dt=2026-04-02",
                        type="DATASET",
                    ),
                ],
                fields={
                    "user_id": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="s3://warehouse",
                                name="/data/raw/dt=2026-04-02",
                                type="DATASET",
                                field="id",
                            ),
                            lineage.LineageDatasetInput(
                                namespace="s3://warehouse",
                                name="/data/users/dt=2026-04-02",
                                type="DATASET",
                                field="uid",
                            ),
                        ]
                    ),
                    "region": lineage.LineageFieldEntry(
                        inputs=[
                            lineage.LineageDatasetInput(
                                namespace="s3://warehouse",
                                name="/data/geo/dt=2026-04-02",
                                type="DATASET",
                                field="code",
                            )
                        ]
                    ),
                },
            ),
            lineage.LineageJobEntry(
                namespace="jobs",
                name="etl",
                runId=RUN_ID,
                type="JOB",
                inputs=[
                    lineage.LineageDatasetInput(
                        namespace="s3://warehouse",
                        name="/data/job_src/dt=2026-04-01",
                        type="DATASET",
                    ),
                    lineage.LineageDatasetInput(
                        namespace="s3://warehouse",
                        name="/data/job_src/dt=2026-04-02",
                        type="DATASET",
                    ),
                ],
            ),
        ]
    )
    event = _run_event(job_facets={"lineage": lineage_facet})
    client = OpenLineageClient(
        transport=transport,
        config={
            "dataset": {"reducing_enabled": True},
            "lineage": {"compatibility": "none"},
        },
    )
    client.emit(event)

    lf = (transport.event.job.facets or {})["lineage"]
    assert len(lf.entries) == 2
    ds_entry, job_entry = lf.entries
    assert isinstance(ds_entry, lineage.LineageDatasetEntry)
    assert ds_entry.name == "/data/out"
    assert [i.name for i in ds_entry.inputs or []] == ["/data/raw", "/data/extra"]
    assert sorted((ds_entry.fields or {}).keys()) == ["amount", "region", "user_id"]
    assert [(i.name, i.field) for i in ds_entry.fields["user_id"].inputs or []] == [
        ("/data/raw", "id"),
        ("/data/users", "uid"),
    ]
    assert [(i.name, i.field) for i in ds_entry.fields["amount"].inputs or []] == [("/data/orders", "total")]
    assert [(i.name, i.field) for i in ds_entry.fields["region"].inputs or []] == [("/data/geo", "code")]

    assert isinstance(job_entry, lineage.LineageJobEntry)
    assert [i.name for i in job_entry.inputs or []] == ["/data/job_src"]


def test_dataset_reducer_skips_non_string_lineage_identifiers(transport: Any) -> None:
    lineage_facet = lineage.LineageJobFacet(
        entries=[
            lineage.LineageDatasetEntry(
                namespace=["bad"],  # type: ignore[arg-type]
                name="/data/out/dt=1",
                type="DATASET",
            ),
            lineage.LineageDatasetEntry(
                namespace="s3://warehouse",
                name=["bad"],  # type: ignore[arg-type]
                type="DATASET",
            ),
        ]
    )
    event = _run_event(
        inputs=[event_v2.InputDataset(namespace="s3://warehouse", name=["bad"])],  # type: ignore[arg-type]
        job_facets={"lineage": lineage_facet},
    )
    client = OpenLineageClient(
        transport=transport,
        config={
            "dataset": {"reducing_enabled": True},
            "lineage": {"compatibility": "none"},
        },
    )
    client.emit(event)

    assert transport.event is not None
    assert transport.event.inputs[0].name == ["bad"]
    entries = (transport.event.job.facets or {})["lineage"].entries
    assert entries[0].namespace == ["bad"]
    assert entries[1].name == ["bad"]


def test_dataset_reducer_merges_many_distinct_partitions_in_order(transport: Any) -> None:
    count = 800
    entries: list[lineage.LineageEntry] = [
        lineage.LineageDatasetEntry(
            namespace="s3://warehouse",
            name=f"/data/out/dt={i}",
            type="DATASET",
            inputs=[
                lineage.LineageDatasetInput(
                    namespace="s3://warehouse",
                    name=f"/data/src_{i}/dt={i}",
                    type="DATASET",
                )
            ],
            fields={
                "id": lineage.LineageFieldEntry(
                    inputs=[
                        lineage.LineageDatasetInput(
                            namespace="s3://warehouse",
                            name=f"/data/src_{i}/dt={i}",
                            type="DATASET",
                            field="id",
                        )
                    ]
                )
            },
        )
        for i in range(count)
    ]
    # Add a duplicate of partition 0 to confirm deduplication still works across merges.
    entries.append(entries[0])
    event = _run_event(job_facets={"lineage": lineage.LineageJobFacet(entries=entries)})
    client = OpenLineageClient(
        transport=transport,
        config={
            "dataset": {"reducing_enabled": True},
            "lineage": {"compatibility": "none"},
        },
    )
    client.emit(event)

    lf = (transport.event.job.facets or {})["lineage"]
    assert len(lf.entries) == 1
    merged = lf.entries[0]
    assert isinstance(merged, lineage.LineageDatasetEntry)
    assert merged.name == "/data/out"
    assert [i.name for i in merged.inputs or []] == [f"/data/src_{i}" for i in range(count)]
    assert [(i.name, i.field) for i in merged.fields["id"].inputs or []] == [
        (f"/data/src_{i}", "id") for i in range(count)
    ]
