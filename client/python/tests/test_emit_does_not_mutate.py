# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
"""`OpenLineageClient.emit()` must never change the event it is given, or anything inside it.

Each enrichment step (environment variables, tags, source code location, dataset reduction)
works on a shallow copy of just the parts it changes, so parts it does not touch must stay
shared with the caller's event rather than be copied.
"""

from __future__ import annotations

import copy
import os
import warnings
from typing import Any
from unittest.mock import patch

import pytest
from openlineage.client import event_v2
from openlineage.client.client import OpenLineageClient
from openlineage.client.facet_v2 import (
    column_lineage_dataset,
    environment_variables_run,
    parent_run,
    schema_dataset,
    tags_job,
    tags_run,
)
from openlineage.client.serde import Serde

from tests.conftest import NoOutputConfig, NoOutputTransport

with warnings.catch_warnings():
    warnings.simplefilter("ignore", DeprecationWarning)
    from openlineage.client import run as run_v1

RUN_ID = "69f4acab-b87d-4fc0-b27b-8ea950370ff3"
EVENT_TIME = "2024-01-15T10:00:00.000Z"
REPO_URL = "https://github.com/example/analytics.git"

CONFIG: dict[str, Any] = {
    "facets": {
        "environment_variables": ["OL_TEST_ENV_VAR"],
        "source_code_location": {"disabled": False, "repo_url": REPO_URL, "version": "abc123"},
    },
    # "Team" differs in case from the "team" tag already on the events below
    "tags": {"job": {"Team": "data"}, "run": {"environment": "production"}},
    "dataset": {"reducing_enabled": True},
}


@pytest.fixture(autouse=True)
def _env_var():
    with patch.dict(os.environ, {"OL_TEST_ENV_VAR": "from-client"}):
        yield


@pytest.fixture
def capturing_transport() -> NoOutputTransport:
    return NoOutputTransport(NoOutputConfig())


@pytest.fixture
def client(capturing_transport: NoOutputTransport) -> OpenLineageClient:
    return OpenLineageClient(transport=capturing_transport, config=copy.deepcopy(CONFIG))


def _schema() -> schema_dataset.SchemaDatasetFacet:
    return schema_dataset.SchemaDatasetFacet(
        fields=[schema_dataset.SchemaDatasetFacetFields(name="id", type="int")]
    )


def _cll(input_name: str) -> column_lineage_dataset.ColumnLineageDatasetFacet:
    return column_lineage_dataset.ColumnLineageDatasetFacet(
        fields={
            "id": column_lineage_dataset.Fields(
                inputFields=[
                    column_lineage_dataset.InputField(namespace="s3://wh", name=input_name, field="id")
                ]
            )
        },
        dataset=[column_lineage_dataset.InputField(namespace="s3://wh", name=input_name, field="id")],
    )


def _v2_run_event() -> event_v2.RunEvent:
    return event_v2.RunEvent(
        eventType=event_v2.RunState.START,
        eventTime=EVENT_TIME,
        run=event_v2.Run(
            runId=RUN_ID,
            facets={
                "tags": tags_run.TagsRunFacet(
                    tags=[tags_run.TagsRunFacetFields("ENVIRONMENT", "staging", "AIRFLOW")]
                ),
                "environmentVariables": environment_variables_run.EnvironmentVariablesRunFacet(
                    [environment_variables_run.EnvironmentVariable(name="EXISTING", value="1")]
                ),
                "parent": parent_run.ParentRunFacet(
                    run=parent_run.Run(runId=RUN_ID), job=parent_run.Job(namespace="ns", name="parent")
                ),
            },
        ),
        job=event_v2.Job(
            namespace="ns",
            name="job",
            facets={
                "tags": tags_job.TagsJobFacet(tags=[tags_job.TagsJobFacetFields("team", "old", "AIRFLOW")])
            },
        ),
        inputs=[
            event_v2.InputDataset(
                namespace="s3://wh", name="/data/events/date=2024-01-15", facets={"schema": _schema()}
            ),
            event_v2.InputDataset(
                namespace="s3://wh", name="/data/events/date=2024-01-16", facets={"schema": _schema()}
            ),
            event_v2.InputDataset(namespace="s3://wh", name="/data/users", facets={"schema": _schema()}),
        ],
        outputs=[
            # Column lineage refers to a partition, so the reducer rewrites this dataset's facets
            event_v2.OutputDataset(
                namespace="s3://wh",
                name="/out/rewritten",
                facets={"columnLineage": _cll("/data/events/date=2024-01-15")},
            ),
            # Nothing to reduce here
            event_v2.OutputDataset(
                namespace="s3://wh",
                name="/out/untouched",
                facets={"columnLineage": _cll("/data/users"), "schema": _schema()},
            ),
        ],
    )


def _v1_run_event() -> run_v1.RunEvent:
    return run_v1.RunEvent(
        eventType=run_v1.RunState.START,
        eventTime=EVENT_TIME,
        run=run_v1.Run(
            runId=RUN_ID,
            facets={
                "tags": tags_run.TagsRunFacet(
                    tags=[tags_run.TagsRunFacetFields("ENVIRONMENT", "staging", "AIRFLOW")]
                )
            },
        ),
        job=run_v1.Job(
            namespace="ns",
            name="job",
            facets={
                "tags": tags_job.TagsJobFacet(tags=[tags_job.TagsJobFacetFields("team", "old", "AIRFLOW")])
            },
        ),
        producer="producer",
        inputs=[run_v1.Dataset(namespace="s3://wh", name="/data/events/date=2024-01-15")],
        outputs=[run_v1.Dataset(namespace="s3://wh", name="/out")],
    )


def _v2_run_event_without_facets() -> event_v2.RunEvent:
    return event_v2.RunEvent(
        eventType=event_v2.RunState.COMPLETE,
        eventTime=EVENT_TIME,
        run=event_v2.Run(runId=RUN_ID, facets={}),
        job=event_v2.Job(namespace="ns", name="job", facets={}),
    )


def _v1_run_event_with_none_facets() -> run_v1.RunEvent:
    event = run_v1.RunEvent(
        eventType=run_v1.RunState.COMPLETE,
        eventTime=EVENT_TIME,
        run=run_v1.Run(runId=RUN_ID),
        job=run_v1.Job(namespace="ns", name="job"),
        producer="producer",
    )
    event.run.facets = None  # type: ignore[assignment]
    event.job.facets = None  # type: ignore[assignment]
    return event


def _v2_job_event() -> event_v2.JobEvent:
    return event_v2.JobEvent(
        eventTime=EVENT_TIME,
        job=event_v2.Job(
            namespace="ns",
            name="job",
            facets={
                "tags": tags_job.TagsJobFacet(tags=[tags_job.TagsJobFacetFields("team", "old", "AIRFLOW")])
            },
        ),
        inputs=[event_v2.InputDataset(namespace="s3://wh", name="/data/events/date=2024-01-15")],
    )


def _v1_job_event() -> run_v1.JobEvent:
    return run_v1.JobEvent(
        eventTime=EVENT_TIME,
        producer="producer",
        schemaURL=run_v1.SCHEMA_URL,
        job=run_v1.Job(namespace="ns", name="job"),
    )


def _v2_dataset_event() -> event_v2.DatasetEvent:
    return event_v2.DatasetEvent(
        eventTime=EVENT_TIME,
        dataset=event_v2.StaticDataset(namespace="s3://wh", name="/data/users", facets={"schema": _schema()}),
    )


def _v1_dataset_event() -> run_v1.DatasetEvent:
    return run_v1.DatasetEvent(
        eventTime=EVENT_TIME,
        producer="producer",
        schemaURL=run_v1.SCHEMA_URL,
        dataset=run_v1.Dataset(namespace="s3://wh", name="/data/users"),
    )


ALL_EVENTS = pytest.mark.parametrize(
    "make_event",
    [
        _v2_run_event,
        _v1_run_event,
        _v2_run_event_without_facets,
        _v1_run_event_with_none_facets,
        _v2_job_event,
        _v1_job_event,
        _v2_dataset_event,
        _v1_dataset_event,
    ],
)


def _containers(event: Any) -> list[Any]:
    """Collect the caller's mutable containers, to check later that they are the same objects."""
    found = [event]
    for part_name in ("run", "job", "dataset"):
        part = getattr(event, part_name, None)
        if part is not None:
            found += [part, part.facets]
            found += list((part.facets or {}).values())
    for list_name in ("inputs", "outputs"):
        datasets = getattr(event, list_name, None)
        if datasets is not None:
            found.append(datasets)
            for ds in datasets:
                found += [ds, ds.facets, *(ds.facets or {}).values()]
    return found


@ALL_EVENTS
def test_emit_does_not_change_callers_event(client, capturing_transport, make_event):
    event = make_event()
    expected = copy.deepcopy(event)
    expected_json = Serde.to_json(event)
    containers = _containers(event)
    container_snapshots = [copy.deepcopy(c) for c in containers]

    client.emit(event)

    assert capturing_transport.event is not None
    assert event == expected
    assert Serde.to_json(event) == expected_json
    # Same objects, with the same contents, all the way down
    assert [id(c) for c in _containers(event)] == [id(c) for c in containers]
    for container, snapshot in zip(containers, container_snapshots):
        assert container == snapshot


@ALL_EVENTS
def test_emitting_same_event_twice_gives_identical_output(client, capturing_transport, make_event):
    event = make_event()

    client.emit(event)
    first = Serde.to_json(capturing_transport.event)
    client.emit(event)
    second = Serde.to_json(capturing_transport.event)

    assert first == second
    # A fresh, equal event gives the same output too: nothing leaked from the first emits
    client.emit(make_event())
    assert Serde.to_json(capturing_transport.event) == first


@pytest.mark.parametrize("make_event", [_v2_run_event, _v1_run_event])
def test_emitted_run_event_is_enriched(client, capturing_transport, make_event):
    client.emit(make_event())
    emitted = capturing_transport.event

    run_tags = {t.key: (t.value, t.source) for t in emitted.run.facets["tags"].tags}
    assert run_tags["ENVIRONMENT"] == ("production", "USER")  # event's key case kept, value overridden
    assert "openlineage_client_version" in run_tags
    job_tags = {t.key: (t.value, t.source) for t in emitted.job.facets["tags"].tags}
    assert job_tags == {"team": ("data", "USER")}
    env_vars = {v.name: v.value for v in emitted.run.facets["environmentVariables"].environmentVariables}
    assert env_vars["OL_TEST_ENV_VAR"] == "from-client"
    assert emitted.job.facets["sourceCodeLocation"].url == REPO_URL


def test_emitted_v2_run_event_has_reduced_datasets(client, capturing_transport):
    client.emit(_v2_run_event())
    emitted = capturing_transport.event

    assert [ds.name for ds in emitted.inputs] == ["/data/events", "/data/users"]
    assert emitted.inputs[0].inputFacets["subset"].inputCondition.locations == [
        "/data/events/date=2024-01-15",
        "/data/events/date=2024-01-16",
    ]
    assert emitted.outputs[0].facets["columnLineage"].fields["id"].inputFields[0].name == "/data/events"
    assert emitted.outputs[0].facets["columnLineage"].dataset[0].name == "/data/events"


@pytest.mark.parametrize("make_event", [_v2_run_event_without_facets, _v1_run_event_with_none_facets])
def test_emitted_event_gets_facets_when_caller_has_none(client, capturing_transport, make_event):
    event = make_event()
    client.emit(event)
    emitted = capturing_transport.event

    assert set(emitted.run.facets) == {"tags", "environmentVariables"}
    assert set(emitted.job.facets) == {"tags", "sourceCodeLocation"}
    assert not event.run.facets
    assert not event.job.facets


@pytest.mark.parametrize(
    ("make_event", "expected_key"),
    [(_v2_job_event, "team"), (_v1_job_event, "Team")],  # an existing tag's key case wins
)
def test_emitted_job_event_has_job_tags(client, capturing_transport, make_event, expected_key):
    client.emit(make_event())
    tags = capturing_transport.event.job.facets["tags"].tags
    assert {t.key: t.value for t in tags} == {expected_key: "data"}


def test_emitting_does_not_change_client_tag_config(client, capturing_transport):
    tags_before = copy.deepcopy(client.config.tags)

    # This event's lower-case "team" tag must not rename the configured "Team" tag
    client.emit(_v2_run_event())
    assert client.config.tags == tags_before

    client.emit(_v2_run_event_without_facets())
    assert client.config.tags == tags_before
    job_tags = {t.key: t.value for t in capturing_transport.event.job.facets["tags"].tags}
    assert job_tags == {"Team": "data"}


def test_update_tag_facet_does_not_change_its_arguments():
    facet = tags_job.TagsJobFacet(tags=[tags_job.TagsJobFacetFields("team", "old", "AIRFLOW")])
    user_tags = [tags_job.TagsJobFacetFields("Team", "data", "USER")]
    facet_before, user_tags_before = copy.deepcopy(facet), copy.deepcopy(user_tags)
    original_tag_list = facet.tags

    result = OpenLineageClient._update_tag_facet(facet, user_tags)  # noqa: SLF001

    assert result is not facet
    assert [(t.key, t.value) for t in result.tags] == [("team", "data")]
    assert facet == facet_before
    assert facet.tags is original_tag_list
    assert user_tags == user_tags_before


def test_untouched_parts_are_shared_not_copied(client, capturing_transport):
    """Guards against bringing back a deepcopy of the whole event: events can be very large."""
    event = _v2_run_event()
    client.emit(event)
    emitted = capturing_transport.event

    assert emitted is not event
    # Run facets the client does not change are the caller's objects
    assert emitted.run.facets["parent"] is event.run.facets["parent"]
    # Datasets the reducer does not rewrite are the caller's objects
    assert emitted.inputs[1] is event.inputs[2]
    assert emitted.outputs[1] is event.outputs[1]
    # A rewritten dataset shares the facets it does not rewrite
    assert emitted.inputs[0].facets["schema"] is event.inputs[0].facets["schema"]


def test_datasets_are_shared_when_reducing_is_disabled(capturing_transport):
    config = copy.deepcopy(CONFIG)
    config["dataset"] = {"reducing_enabled": False}
    client = OpenLineageClient(transport=capturing_transport, config=config)
    event = _v2_run_event()

    client.emit(event)
    emitted = capturing_transport.event

    assert emitted.inputs is event.inputs
    assert emitted.outputs is event.outputs
    assert emitted.run.facets["parent"] is event.run.facets["parent"]


@pytest.mark.parametrize(
    "step",
    [
        "add_environment_facets",
        "update_event_tags_facets",
        "add_source_code_location_facet",
        "reduce_datasets",
    ],
)
@pytest.mark.parametrize("make_event", [_v2_run_event, _v1_run_event, _v2_job_event])
def test_each_step_leaves_its_argument_unchanged(client, step, make_event):
    event = make_event()
    expected = copy.deepcopy(event)

    getattr(client, step)(event)

    assert event == expected
