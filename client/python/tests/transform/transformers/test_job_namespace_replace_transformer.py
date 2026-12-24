# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
import datetime
from unittest.mock import patch

import pytest
from openlineage.client.event_v2 import DatasetEvent, Job, JobEvent, Run, RunEvent, RunState, StaticDataset
from openlineage.client.facet_v2 import parent_job, parent_run
from openlineage.client.transport.transform.transformers import job_namespace_replace_transformer
from openlineage.client.transport.transform.transformers.job_namespace_replace_transformer import (
    JobNamespaceReplaceTransformer,
)
from openlineage.client.uuid import generate_new_uuid


def test_transformer_requires_new_namespace():
    JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_value"})

    with pytest.raises(RuntimeError):
        JobNamespaceReplaceTransformer(properties={})


def test_transformer_early_exit_for_unsupported_event_type():
    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_value"})

    unsupported_event = DatasetEvent(
        eventTime=datetime.datetime.now().isoformat(),
        producer="prod",
        dataset=StaticDataset(namespace="namespace", name="name"),
    )

    result = transformer.transform(unsupported_event)

    assert result is unsupported_event


def test_transformer_replaces_namespace_for_run_event():
    event = RunEvent(
        eventType=RunState.START,
        eventTime=datetime.datetime.now().isoformat(),
        run=Run(runId=str(generate_new_uuid())),
        job=Job(namespace="old_namespace", name="test"),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_namespace"})
    result = transformer.transform(event)

    assert result.job.namespace == "new_namespace"


def test_transformer_replaces_namespace_for_job_event():
    event = JobEvent(
        eventTime=datetime.datetime.now().isoformat(),
        job=Job(namespace="old_namespace", name="test"),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_namespace"})
    result = transformer.transform(event)

    assert result.job.namespace == "new_namespace"


def test_transformer_does_not_modify_other_fields():
    run_id = str(generate_new_uuid())
    event = RunEvent(
        eventType=RunState.START,
        eventTime="2024-01-01T00:00:00Z",
        run=Run(runId=run_id, facets={"a": "b"}),
        job=Job(namespace="old_namespace", name="test"),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_namespace"})
    transformed_event = transformer.transform(event)

    assert transformed_event.job.namespace == "new_namespace"
    assert transformed_event.job.name == "test"
    assert transformed_event.run.runId == run_id
    assert transformed_event.run.facets == {"a": "b"}
    assert transformed_event.eventType == RunState.START
    assert transformed_event.eventTime == "2024-01-01T00:00:00Z"
    assert transformed_event.producer == "prod"


def test_transformer_include_parent_default_value():
    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_namespace"})
    assert transformer.include_parent_facet is True
    assert transformer.new_job_namespace == "new_namespace"


def test_transformer_with_include_parent_true_and_parent_run_facet_absent():
    event = RunEvent(
        eventType=RunState.START,
        eventTime=datetime.datetime.now().isoformat(),
        run=Run(runId=str(generate_new_uuid())),
        job=Job(namespace="old_namespace", name="test"),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(
        properties={"new_job_namespace": "new_namespace", "include_parent_facet": True}
    )
    result = transformer.transform(event)

    assert result.job.namespace == "new_namespace"


def test_transformer_with_include_parent_true_and_parent_run_facet_present():
    run_id = str(generate_new_uuid())
    event = RunEvent(
        eventType=RunState.START,
        eventTime=datetime.datetime.now().isoformat(),
        run=Run(
            runId=run_id,
            facets={
                "parent": parent_run.ParentRunFacet(
                    run=parent_run.Run(run_id),
                    job=parent_run.Job(namespace="parent_job_namespace", name="parent_job_name"),
                    root=parent_run.Root(
                        run=parent_run.RootRun(run_id),
                        job=parent_run.RootJob(namespace="root_job_namespace", name="root_job_name"),
                    ),
                )
            },
        ),
        job=Job(namespace="old_namespace", name="test"),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(
        properties={"new_job_namespace": "new_namespace", "include_parent_facet": True}
    )
    result = transformer.transform(event)

    assert result.job.namespace == "new_namespace"
    assert result.run.facets["parent"] == parent_run.ParentRunFacet(
        run=parent_run.Run(run_id),
        job=parent_run.Job(namespace="new_namespace", name="parent_job_name"),  # Changed
        root=parent_run.Root(
            run=parent_run.RootRun(run_id),
            job=parent_run.RootJob(namespace="new_namespace", name="root_job_name"),  # Changed
        ),
    )


def test_transformer_with_include_parent_false_and_parent_run_facet_present():
    run_id = str(generate_new_uuid())
    event = RunEvent(
        eventType=RunState.START,
        eventTime=datetime.datetime.now().isoformat(),
        run=Run(
            runId=run_id,
            facets={
                "parent": parent_run.ParentRunFacet(
                    run=parent_run.Run(run_id),
                    job=parent_run.Job(namespace="parent_job_namespace", name="parent_job_name"),
                    root=parent_run.Root(
                        run=parent_run.RootRun(run_id),
                        job=parent_run.RootJob(namespace="root_job_namespace", name="root_job_name"),
                    ),
                )
            },
        ),
        job=Job(namespace="old_namespace", name="test"),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(
        properties={"new_job_namespace": "new_namespace", "include_parent_facet": False}
    )
    result = transformer.transform(event)

    assert result.job.namespace == "new_namespace"
    assert result.run.facets["parent"].job.namespace == "parent_job_namespace"  # Unchanged
    assert result.run.facets["parent"].root.job.namespace == "root_job_namespace"  # Unchanged
    assert result.run.facets["parent"] == parent_run.ParentRunFacet(
        run=parent_run.Run(run_id),
        job=parent_run.Job(namespace="parent_job_namespace", name="parent_job_name"),  # Unchanged
        root=parent_run.Root(
            run=parent_run.RootRun(run_id),
            job=parent_run.RootJob(namespace="root_job_namespace", name="root_job_name"),  # Unchanged
        ),
    )


def _parent_job_facet():
    return parent_job.ParentJobFacet(
        job=parent_job.ParentJobFacetJob(namespace="parent_job_namespace", name="parent_job_name"),
        root=parent_job.ParentJobFacetRoot(
            job=parent_job.ParentJobFacetJob(namespace="root_job_namespace", name="root_job_name")
        ),
    )


@pytest.mark.parametrize("include_parent_facet", [True, False])
def test_transformer_replaces_parent_job_facet_for_job_event(include_parent_facet):
    event = JobEvent(
        eventTime=datetime.datetime.now().isoformat(),
        job=Job(namespace="old_namespace", name="test", facets={"parent": _parent_job_facet()}),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(
        properties={"new_job_namespace": "new_namespace", "include_parent_facet": include_parent_facet}
    )
    result = transformer.transform(event)

    expected_parent = "new_namespace" if include_parent_facet else "parent_job_namespace"
    expected_root = "new_namespace" if include_parent_facet else "root_job_namespace"
    assert result.job.namespace == "new_namespace"
    assert result.job.facets["parent"].job.namespace == expected_parent
    assert result.job.facets["parent"].root.job.namespace == expected_root


def test_transformer_replaces_parent_job_facet_for_run_event():
    event = RunEvent(
        eventType=RunState.START,
        eventTime=datetime.datetime.now().isoformat(),
        run=Run(runId=str(generate_new_uuid())),
        job=Job(namespace="old_namespace", name="test", facets={"parent": _parent_job_facet()}),
        producer="prod",
    )

    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_namespace"})
    result = transformer.transform(event)

    assert result.job.facets["parent"].job.namespace == "new_namespace"
    assert result.job.facets["parent"].root.job.namespace == "new_namespace"


def _legacy_parent_facet():
    # facet.ParentRunFacet (v1) keeps `job` as a dict, so it is not a v2 ParentRunFacet / ParentJobFacet
    from openlineage.client.facet import ParentRunFacet as LegacyParentRunFacet

    return LegacyParentRunFacet.create(str(generate_new_uuid()), "old_namespace", "parent_job")


def test_transformer_warns_when_parent_run_facet_is_not_v2():
    legacy_parent = _legacy_parent_facet()
    event = RunEvent(
        eventType=RunState.START,
        eventTime=datetime.datetime.now().isoformat(),
        run=Run(runId=str(generate_new_uuid()), facets={"parent": legacy_parent}),
        job=Job(namespace="old_namespace", name="test"),
        producer="prod",
    )
    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_value"})

    with patch.object(job_namespace_replace_transformer, "log") as log:
        result = transformer.transform(event)

    assert result.job.namespace == "new_value"
    assert result.run.facets["parent"] is legacy_parent
    assert legacy_parent.job["namespace"] == "old_namespace"
    assert any("not a ParentRunFacet" in call.args[0] for call in log.warning.call_args_list)


def test_transformer_warns_when_parent_job_facet_is_not_v2():
    legacy_parent = _legacy_parent_facet()
    event = JobEvent(
        eventTime=datetime.datetime.now().isoformat(),
        job=Job(namespace="old_namespace", name="test", facets={"parent": legacy_parent}),
        producer="prod",
    )
    transformer = JobNamespaceReplaceTransformer(properties={"new_job_namespace": "new_value"})

    with patch.object(job_namespace_replace_transformer, "log") as log:
        result = transformer.transform(event)

    assert result.job.namespace == "new_value"
    assert result.job.facets["parent"] is legacy_parent
    assert legacy_parent.job["namespace"] == "old_namespace"
    assert any("not a ParentJobFacet" in call.args[0] for call in log.warning.call_args_list)
