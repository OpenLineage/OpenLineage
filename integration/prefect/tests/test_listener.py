# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

"""
Unit tests for PrefectOpenLineageListener module.

Tests cover event processing, Prefect API interactions, and OpenLineage event creation.
"""

import asyncio
import json
import logging
import sqlite3
from contextlib import asynccontextmanager
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import httpx
import pytest
from openlineage.client.event_v2 import RunState
from openlineage_prefect.prefect_adapter.adapter import (
    DeploymentInfo,
    FlowInfo,
    PrefectOpenLineageAdapter,
)
from openlineage_prefect.prefect_adapter.listener import (
    EVENT_PROCESSING_WORKERS,
    PrefectOpenLineageListener,
)
from prefect.events.schemas.events import Event
from test_events import FLOW_START_EVENT, TASK_START_EVENT

FLOW_NAME_TYPE = "flow-run"
# ========== Fixtures ==========


@pytest.fixture
def mock_prefect_client():
    """Create a mock Prefect API client."""
    return AsyncMock()


@pytest.fixture
def mock_adapter():
    """Create a mock OpenLineage adapter."""
    adapter = MagicMock(spec=PrefectOpenLineageAdapter)
    adapter.client = MagicMock()
    adapter.create_and_emit_flow_event = MagicMock()
    adapter.create_and_emit_task_event = MagicMock()
    return adapter


@pytest.fixture
def listener(mock_prefect_client, mock_adapter):
    """Create a listener instance with mocked dependencies."""
    return PrefectOpenLineageListener(client=mock_prefect_client, ol_adapter=mock_adapter)


@pytest.fixture
def sample_flow_event():
    """Create a sample flow start event."""
    return Event(**json.loads(FLOW_START_EVENT))


@pytest.fixture
def sample_task_event():
    """Create a sample task start event."""
    return Event(**json.loads(TASK_START_EVENT))


# ========== Tests for build_run_id ==========


def test_build_run_id_returns_string(listener):
    """Test that build_run_id returns a string UUID."""
    run_id = listener.build_run_id(
        execution_time=datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00"),
        run_name="test_flow",
        namespace="default",
        prefect_run_id="prefect-run-id",
    )
    assert isinstance(run_id, str)
    assert len(run_id) > 0


def test_build_run_id_deterministic(listener):
    """Test that build_run_id is deterministic (same inputs produce same output)."""
    execution_time = datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00")
    run_name = "test_flow"
    namespace = "default"

    prefect_run_id = "prefect-run-id"
    run_id_1 = listener.build_run_id(execution_time, run_name, namespace, prefect_run_id)
    run_id_2 = listener.build_run_id(execution_time, run_name, namespace, prefect_run_id)

    assert run_id_1 == run_id_2


def test_build_run_id_different_for_different_inputs(listener):
    """Test that different inputs produce different UUIDs."""
    execution_time = datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00")

    prefect_run_id = "prefect-run-id"
    run_id_1 = listener.build_run_id(execution_time, "flow_a", "default", prefect_run_id)
    run_id_2 = listener.build_run_id(execution_time, "flow_b", "default", prefect_run_id)

    assert run_id_1 != run_id_2


@pytest.mark.parametrize(
    ("run_name", "dynamic_key", "expected"),
    [
        ("step-1", None, "step-1"),
        ("step-2", None, "step-2"),
        ("load-feed", None, "load-feed"),
        ("fake_ingest-f83", "f83cec7d-5dbd-4d66-badb-a48d3b415a1f", "fake_ingest"),
        ("fake_ingest-f83", "a83cec7d-5dbd-4d66-badb-a48d3b415a1f", "fake_ingest-f83"),
    ],
)
def test_get_base_name_only_strips_prefect_suffix(listener, run_name, dynamic_key, expected):
    assert listener.get_base_name(run_name, dynamic_key) == expected


# ========== Tests for get_deployment_info ==========


@pytest.mark.asyncio
async def test_get_deployment_info_success(listener, mock_prefect_client):
    """Test successful retrieval of deployment and flow info."""
    # Setup mock responses
    flow_run = MagicMock()
    flow_run.deployment_id = "dep-123"
    flow_run.flow_id = "flow-456"
    flow_run.parent_task_run_id = None

    deployment = MagicMock()
    deployment.id = "dep-123"
    deployment.created = datetime.fromisoformat("2026-07-05T08:05:01.001+00:00")
    deployment.updated = datetime.fromisoformat("2026-07-05T08:06:02.100+00:00")
    deployment.name = "test_deploy"
    deployment.job_variables = {"env": {"OPENLINEAGE_NAMESPACE": "custom_namespace"}}

    flow = MagicMock()
    flow.name = "test_flow"

    mock_prefect_client.read_flow_run.return_value = flow_run
    mock_prefect_client.read_deployment.return_value = deployment
    mock_prefect_client.read_flow.return_value = flow

    result = await listener.get_deployment_info("flow-run-123")

    assert isinstance(result, DeploymentInfo)
    assert (
        DeploymentInfo(
            id="dep-123",
            created=datetime.fromisoformat("2026-07-05T08:05:01.001+00:00"),
            updated=datetime.fromisoformat("2026-07-05T08:06:02.100+00:00"),
            name="test_deploy",
            namespace="custom_namespace",
            flow_run=flow_run,
        )
        == result
    )


@pytest.mark.asyncio
async def test_get_deployment_info_inherits_parent_deployment_for_subflow(listener, mock_prefect_client):
    subflow_run = MagicMock()
    subflow_run.deployment_id = None
    subflow_run.parent_task_run_id = "parent-task-run"

    parent_task_run = MagicMock()
    parent_task_run.flow_run_id = "parent-flow-run"

    parent_flow_run = MagicMock()
    parent_flow_run.deployment_id = "parent-deployment"
    parent_flow_run.parent_task_run_id = None

    parent_deployment = MagicMock()
    parent_deployment.id = "parent-deployment"
    parent_deployment.created = datetime.fromisoformat("2026-07-05T08:05:01.001+00:00")
    parent_deployment.updated = datetime.fromisoformat("2026-07-05T08:06:02.100+00:00")
    parent_deployment.name = "parent-deployment-name"
    parent_deployment.job_variables = {"env": {"OPENLINEAGE_NAMESPACE": "custom_ns"}}

    mock_prefect_client.read_flow_run.side_effect = [subflow_run, parent_flow_run]
    mock_prefect_client.read_task_run.return_value = parent_task_run
    mock_prefect_client.read_deployment.return_value = parent_deployment

    result = await listener.get_deployment_info("subflow-run")

    assert result.flow_run is subflow_run
    assert result.parent_flow_run is parent_flow_run
    assert result.namespace == "custom_ns"
    assert result.id == "parent-deployment"
    assert result.name == "parent-deployment-name"
    mock_prefect_client.read_task_run.assert_awaited_once_with("parent-task-run")
    assert mock_prefect_client.read_flow_run.await_args_list[1].args == ("parent-flow-run",)


@pytest.mark.asyncio
async def test_get_deployment_info_falls_back_when_parent_lookup_fails(listener, mock_prefect_client):
    subflow_run = MagicMock()
    subflow_run.deployment_id = None
    subflow_run.parent_task_run_id = "missing-parent-task"
    mock_prefect_client.read_flow_run.return_value = subflow_run
    mock_prefect_client.read_task_run.side_effect = httpx.ConnectError("Prefect API unavailable")

    result = await listener.get_deployment_info("subflow-run")

    assert result.flow_run is subflow_run
    assert result.namespace == "default"
    assert result.parent_flow_run is None


# ========== Tests for get_flow_info ==========


@pytest.mark.asyncio
async def test_get_flow_info_success(listener, mock_prefect_client):
    """Test successful retrieval of flow info."""
    flow_run = MagicMock()
    flow_run.start_time = datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00")
    flow_run.flow_id = "flow-456"
    flow_run.name = "test_flow_run"
    flow = MagicMock()
    flow.name = "test_flow"
    mock_prefect_client.read_flow.return_value = flow

    with patch("openlineage_prefect.prefect_adapter.listener.FLOW_NAME_TYPE", "flow"):
        flow_info = await listener.get_flow_info(flow_run)

    assert isinstance(flow_info, FlowInfo)
    assert flow_info.start_time == datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00")
    assert flow_info.name == "test_flow"


# ========== Tests for get_prefect_version ==========


@pytest.mark.asyncio
async def test_get_prefect_version_success(listener, mock_prefect_client):
    """Test successful version retrieval."""
    mock_prefect_client.api_version.return_value = "3.7.6"

    version = await listener.get_prefect_version()

    assert version == "3.7.6"
    mock_prefect_client.api_version.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_get_prefect_version_handles_error(listener, mock_prefect_client):
    """Test that version retrieval handles errors gracefully."""
    mock_prefect_client.api_version.side_effect = httpx.ConnectError("API error")

    version = await listener.get_prefect_version()

    assert version is None


@pytest.mark.asyncio
async def test_get_prefect_version_does_not_suppress_unexpected_error(listener, mock_prefect_client):
    """Test that version retrieval only handles HTTP and JSON decoding errors."""
    mock_prefect_client.api_version.side_effect = TypeError("Unexpected error")

    with pytest.raises(TypeError, match="Unexpected error"):
        await listener.get_prefect_version()


@pytest.mark.asyncio
async def test_get_prefect_version_logs_error(listener, mock_prefect_client, caplog):
    """Test that version retrieval logs the caught error."""
    caplog.set_level(logging.INFO)
    mock_prefect_client.api_version.side_effect = httpx.ConnectError("API error")

    version = await listener.get_prefect_version()

    assert version is None
    assert "ConnectError: API error" in caplog.text


def test_process_artifact_description_logs_errors(listener, caplog):
    """Test that malformed artifact descriptions are logged."""

    caplog.set_level(logging.WARNING)

    dataset_type = listener.process_artifact_description({"description": "ol-dataset_invalid"})

    assert dataset_type is None
    assert "Invalid dataset_type in artifact description" in caplog.text


@pytest.mark.asyncio
async def test_get_deployment_info_uses_default_namespace(listener, mock_prefect_client):
    """Test deployment namespace fallback when no deployment override exists."""
    flow_run = MagicMock()
    flow_run.deployment_id = "dep-123"
    flow_run.parent_task_run_id = None
    deployment = MagicMock()
    deployment.job_variables = {}

    mock_prefect_client.read_flow_run.return_value = flow_run
    mock_prefect_client.read_deployment.return_value = deployment

    result = await listener.get_deployment_info("flow-run-123")

    assert result.namespace == "default"


# ========== Tests for get_artifacts_by_task_run ==========


@pytest.mark.asyncio
async def test_get_artifacts_by_task_run_success(listener, mock_prefect_client):
    """Test successful artifact retrieval and parsing."""
    task_run_id = "123e4567-e89b-12d3-a456-426614174000"
    artifact = MagicMock()
    artifact.model_dump.return_value = {
        "key": "artifact-123",
        "description": "ol-dataset_input",
        "data": json.dumps([{"database_uri": "postgres://localhost", "table": "users"}]),
    }

    mock_prefect_client.read_artifacts.return_value = [artifact]

    result = await listener.get_artifacts_by_task_run(task_run_id)

    assert result == [
        {
            "uri": "postgres://localhost",
            "table": "users",
            "dataset_type": "input",
        }
    ]
    mock_prefect_client.read_artifacts.assert_awaited_once()
    artifact_filter = mock_prefect_client.read_artifacts.await_args.kwargs["artifact_filter"]
    assert artifact_filter.task_run_id.any_ == [UUID(task_run_id)]


@pytest.mark.asyncio
async def test_get_artifacts_by_task_run_filters_ol_datasets(listener, mock_prefect_client):
    """Test that non-openlineage artifacts are filtered out."""
    artifact = MagicMock()
    artifact.model_dump.return_value = {
        "description": "regular artifact",
        "data": json.dumps([{"database_uri": "postgres://localhost", "table": "users"}]),
    }
    mock_prefect_client.read_artifacts.return_value = [artifact]

    result = await listener.get_artifacts_by_task_run("123e4567-e89b-12d3-a456-426614174000")

    assert result == []


@pytest.mark.asyncio
async def test_get_artifacts_by_task_run_no_artifacts(listener, mock_prefect_client):
    """Test handling when the Prefect API request fails."""
    mock_prefect_client.read_artifacts.side_effect = httpx.ConnectError("API error")

    result = await listener.get_artifacts_by_task_run("123e4567-e89b-12d3-a456-426614174000")

    assert result == []


@pytest.mark.asyncio
async def test_get_artifacts_by_task_run_empty_list(listener, mock_prefect_client):
    """Test handling when artifacts list is empty."""
    mock_prefect_client.read_artifacts.return_value = []

    result = await listener.get_artifacts_by_task_run("123e4567-e89b-12d3-a456-426614174000")

    assert result == []


# ========== Tests for collect_and_process_flow_runs ==========


@pytest.mark.asyncio
async def test_collect_and_process_flow_runs_success(listener, sample_flow_event, mock_adapter):
    """Test successful flow event processing."""
    flow_run = MagicMock()
    deployment = DeploymentInfo(namespace="default", flow_run=flow_run)
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )

    with (
        patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
        patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
    ):
        await listener.collect_and_process_flow_runs("3.7.6", sample_flow_event, RunState.START)

    mock_adapter.create_and_emit_flow_event.assert_called_once()
    call_args = mock_adapter.create_and_emit_flow_event.call_args.kwargs
    assert call_args["event_type"] == RunState.START
    assert call_args["flow_info"].name == "GitHub Stars"
    assert call_args["flow_info"].namespace == "default"
    assert call_args["prefect_version"] == "3.7.6"
    mock_adapter.client.close.assert_not_called()


@pytest.mark.asyncio
async def test_collect_and_process_subflow_inherits_parent_run_metadata(
    listener, sample_flow_event, mock_adapter
):
    parent_flow_run = MagicMock()
    parent_flow_run.id = "parent-flow-run"
    parent_deployment_info = DeploymentInfo(
        namespace="custom_ns",
        flow_run=MagicMock(),
        id="parent-deployment",
        created=datetime.fromisoformat("2026-07-05T08:05:01.001+00:00"),
        updated=datetime.fromisoformat("2026-07-05T08:06:02.100+00:00"),
        name="parent-deployment-name",
        parent_flow_run=parent_flow_run,
    )
    subflow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00"),
        name="subflow",
        namespace=None,
        event_time=None,
    )
    parent_flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-06T10:00:00+00:00"),
        name="parent-flow",
        namespace=None,
        event_time=None,
    )

    with (
        patch.object(
            listener,
            "get_deployment_info",
            new_callable=AsyncMock,
            return_value=parent_deployment_info,
        ),
        patch.object(
            listener,
            "get_flow_info",
            new_callable=AsyncMock,
            side_effect=[subflow_info, parent_flow_info],
        ),
    ):
        await listener.collect_and_process_flow_runs("3.7.6", sample_flow_event, RunState.START)

    flow_info = mock_adapter.create_and_emit_flow_event.call_args.kwargs["flow_info"]
    expected_parent_run_id = listener.build_run_id(
        parent_flow_info.start_time,
        parent_flow_info.name,
        "custom_ns",
        "parent-flow-run",
    )
    assert flow_info.namespace == "custom_ns"
    assert flow_info.parent_run_id == expected_parent_run_id
    assert flow_info.parent_job_name == "parent-flow"
    assert flow_info.parent_namespace == "custom_ns"
    assert mock_adapter.create_and_emit_flow_event.call_args.kwargs["deployment"] is parent_deployment_info


@pytest.mark.asyncio
async def test_collect_and_process_flow_retries_normalize_repeated_start_and_terminal(
    listener, sample_flow_event, mock_adapter
):
    deployment = DeploymentInfo(namespace="default", flow_run=MagicMock())
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )

    with (
        patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
        patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
    ):
        await listener.collect_and_process_flow_runs("3.7.6", sample_flow_event, RunState.START)
        await listener.collect_and_process_flow_runs("3.7.6", sample_flow_event, RunState.START)
        await listener.collect_and_process_flow_runs("3.7.6", sample_flow_event, RunState.FAIL)
        await listener.collect_and_process_flow_runs("3.7.6", sample_flow_event, RunState.FAIL)

    calls = mock_adapter.create_and_emit_flow_event.call_args_list
    assert [call.kwargs["event_type"] for call in calls] == [
        RunState.START,
        RunState.RUNNING,
        RunState.FAIL,
    ]
    assert len({call.kwargs["run_id"] for call in calls}) == 1


@pytest.mark.parametrize(
    ("previous_terminal_name", "previous_terminal_state"),
    [
        ("Failed", RunState.FAIL),
        ("Crashed", RunState.FAIL),
        ("Completed", RunState.COMPLETE),
    ],
)
@pytest.mark.asyncio
async def test_collect_and_process_flow_rerun_after_terminal_state(
    listener,
    sample_flow_event,
    mock_adapter,
    previous_terminal_name,
    previous_terminal_state,
):
    deployment = DeploymentInfo(namespace="default", flow_run=MagicMock())
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )

    def flow_event(event_name, state_name, run_count):
        return Event.model_validate(
            {
                **sample_flow_event.model_dump(mode="python"),
                "event": f"prefect.flow-run.{event_name}",
                "resource": {
                    **sample_flow_event.resource,
                    "prefect.run-count": str(run_count),
                    "prefect.state-name": state_name,
                    "prefect.state-type": state_name.upper(),
                },
            }
        )

    with (
        patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
        patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
    ):
        await listener.collect_and_process_flow_runs(
            "3.7.6", flow_event("Running", "Running", 1), RunState.START
        )
        previous_terminal_event = flow_event(previous_terminal_name, previous_terminal_name, 1)
        await listener.collect_and_process_flow_runs(
            "3.7.6", previous_terminal_event, previous_terminal_state
        )
        await listener.collect_and_process_flow_runs(
            "3.7.6", previous_terminal_event, previous_terminal_state
        )
        await listener.collect_and_process_flow_runs(
            "3.7.6", flow_event("Running", "Running", 2), RunState.START
        )
        await listener.collect_and_process_flow_runs(
            "3.7.6", flow_event("Completed", "Completed", 2), RunState.COMPLETE
        )

    calls = mock_adapter.create_and_emit_flow_event.call_args_list
    assert [call.kwargs["event_type"] for call in calls] == [
        RunState.START,
        previous_terminal_state,
        RunState.RUNNING,
        RunState.COMPLETE,
    ]


def test_flow_run_state_cache_is_bounded_lru(listener):
    with patch("openlineage_prefect.prefect_adapter.listener.MAX_CACHED_FLOW_RUN_STATES", 2):
        listener._record_flow_run_event_state("flow-a", RunState.START)  # NOQA: SLF001
        listener._record_flow_run_event_state("flow-b", RunState.START)  # NOQA: SLF001
        assert listener._normalize_flow_run_event_state("flow-a", RunState.START) == RunState.RUNNING  # NOQA: SLF001
        listener._record_flow_run_event_state("flow-a", RunState.RUNNING)  # NOQA: SLF001
        listener._record_flow_run_event_state("flow-c", RunState.START)  # NOQA: SLF001

    assert list(listener.flow_run_states) == ["flow-a", "flow-c"]
    assert listener._normalize_flow_run_event_state("flow-b", RunState.START) == RunState.START  # NOQA: SLF001


@pytest.mark.asyncio
async def test_collect_and_process_flow_runs_does_not_close_client_when_terminal_emit_fails(
    listener, sample_flow_event, mock_adapter
):
    """Test that a failed terminal flow emission doesn't close the shared client."""
    mock_adapter.create_and_emit_flow_event.side_effect = RuntimeError("emit failed")
    deployment = DeploymentInfo(namespace="default", flow_run=MagicMock())
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )

    with (
        patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
        patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
        pytest.raises(RuntimeError, match="emit failed"),
    ):
        await listener.collect_and_process_flow_runs("3.7.6", sample_flow_event, RunState.COMPLETE)

    mock_adapter.client.close.assert_not_called()
    assert not listener.related_deployment_info
    assert not listener.cached_flow_info


# ========== Tests for collect_and_process_task_runs ==========


@pytest.mark.asyncio
async def test_collect_and_process_task_runs_survives_parent_lookup_error(
    listener, sample_task_event, mock_adapter, mock_prefect_client
):
    """Test that a failed parent lookup doesn't prevent task event processing."""
    mock_prefect_client.read_task_run.side_effect = httpx.ConnectError("Prefect API unavailable")

    deployment = DeploymentInfo(namespace="default", flow_run=MagicMock())
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-07T13:21:07.336123+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )

    with (
        patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
        patch.object(listener, "build_run_id", return_value="task-run-id"),
        patch.object(listener, "get_artifacts_by_task_run", new_callable=AsyncMock, return_value=[]),
        patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
    ):
        await listener.collect_and_process_task_runs("3.7.6", sample_task_event, RunState.START)

    mock_adapter.create_and_emit_task_event.assert_called_once()
    call_args = mock_adapter.create_and_emit_task_event.call_args.kwargs
    assert call_args["task_info"].event_type == RunState.START
    assert call_args["task_info"].name == "fake_ingest"
    assert call_args["task_info"].namespace == "default"
    assert (
        call_args["task_info"].expected_start_time
        == sample_task_event.payload["task_run"]["expected_start_time"]
    )
    assert call_args["flow_name"] == "GitHub Stars"
    mock_adapter.client.close.assert_not_called()


@pytest.mark.asyncio
async def test_collect_and_process_task_runs_does_not_close_client_when_terminal_emit_fails(
    listener, sample_task_event, mock_adapter
):
    """Test that a failed terminal task emission doesn't close the shared client."""
    mock_adapter.create_and_emit_task_event.side_effect = RuntimeError("emit failed")
    deployment = DeploymentInfo(namespace="default", flow_run=MagicMock())
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-07T13:21:07.336123+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )

    with (
        patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
        patch.object(listener, "build_run_id", return_value="task-run-id"),
        patch.object(listener, "process_datasets", new_callable=AsyncMock),
        patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
        pytest.raises(RuntimeError, match="emit failed"),
    ):
        await listener.collect_and_process_task_runs("3.7.6", sample_task_event, RunState.COMPLETE)

    mock_adapter.client.close.assert_not_called()


@pytest.mark.asyncio
async def test_collect_and_process_task_runs_with_datasets(listener, sample_task_event, mock_adapter):
    """Test task processing with input and output datasets."""
    mock_adapter.create_and_emit_task_event = MagicMock()

    task_run = MagicMock()
    task_run.start_time = datetime.fromisoformat("2026-07-07T13:21:07.336123+00:00")

    datasets = [
        {"uri": "postgres://localhost", "table": "users", "dataset_type": "input"},
        {"uri": "postgres://localhost", "table": "results", "dataset_type": "output"},
    ]
    deployment = DeploymentInfo(namespace="default", flow_run=MagicMock())
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-07T13:21:07.336123+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )

    with (
        patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
        patch.object(listener, "build_run_id", return_value="task-run-id"),
        patch.object(listener, "get_artifacts_by_task_run", new_callable=AsyncMock, return_value=datasets),
        patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
    ):
        await listener.collect_and_process_task_runs("3.7.6", sample_task_event, RunState.COMPLETE)

    call_args = mock_adapter.create_and_emit_task_event.call_args
    dataset_info = call_args.kwargs["datasets"]
    assert len(dataset_info.input_datasets) == 1
    assert len(dataset_info.output_datasets) == 1
    assert dataset_info.input_datasets[0]["uri"] == "postgres://localhost"


# ========== Event state mapping tests ==========


def test_listener_initialization(listener, mock_prefect_client, mock_adapter):
    """Test listener initialization with custom client and adapter."""
    assert listener.client == mock_prefect_client
    assert listener.ol_adapter == mock_adapter


def test_related_deployment_info_cache_is_bounded_lru(listener):
    with patch("openlineage_prefect.prefect_adapter.listener.MAX_CACHED_FLOW_RUNS", 2):
        for flow_run_id in ("flow-1", "flow-2"):
            listener._cache_related_deployment_info(  # NOQA: SLF001
                flow_run_id,
                DeploymentInfo(namespace="default", flow_run=None),
            )
            listener.cached_flow_info[flow_run_id] = MagicMock()

        listener._get_related_deployment_info("flow-1")  # NOQA: SLF001
        listener._cache_related_deployment_info(  # NOQA: SLF001
            "flow-3",
            DeploymentInfo(namespace="default", flow_run=None),
        )

    assert list(listener.related_deployment_info) == ["flow-1", "flow-3"]
    assert "flow-2" not in listener.cached_flow_info


def test_event_id_cache_is_bounded_lru(listener, sample_flow_event, tmp_path):
    event_a = sample_flow_event.model_copy(update={"id": UUID("00000000-0000-0000-0000-000000000001")})
    event_b = sample_flow_event.model_copy(update={"id": UUID("00000000-0000-0000-0000-000000000002")})
    event_c = sample_flow_event.model_copy(update={"id": UUID("00000000-0000-0000-0000-000000000003")})

    with (
        patch(
            "openlineage_prefect.prefect_adapter.listener.EVENT_ID_CACHE_PATH", tmp_path / "event-ids.sqlite"
        ),
        patch("openlineage_prefect.prefect_adapter.listener.MAX_CACHED_EVENT_IDS", 2),
    ):
        assert not listener._is_duplicate_event(event_a)  # NOQA: SLF001
        listener._record_processed_event(event_a)  # NOQA: SLF001
        assert not listener._is_duplicate_event(event_b)  # NOQA: SLF001
        listener._record_processed_event(event_b)  # NOQA: SLF001
        assert listener._is_duplicate_event(event_a)  # NOQA: SLF001
        assert not listener._is_duplicate_event(event_c)  # NOQA: SLF001
        listener._record_processed_event(event_c)  # NOQA: SLF001

        assert listener._is_duplicate_event(event_a)  # NOQA: SLF001
        assert not listener._is_duplicate_event(event_b)  # NOQA: SLF001
        listener._close_event_id_cache()  # NOQA: SLF001


def test_event_id_cache_persists_across_listener_instances(listener, sample_flow_event, tmp_path):
    event = sample_flow_event.model_copy(update={"id": UUID("00000000-0000-0000-0000-000000000006")})
    cache_path = tmp_path / "event-ids.sqlite"

    with patch("openlineage_prefect.prefect_adapter.listener.EVENT_ID_CACHE_PATH", cache_path):
        assert not listener._is_duplicate_event(event)  # NOQA: SLF001
        listener._record_processed_event(event)  # NOQA: SLF001
        restarted_listener = PrefectOpenLineageListener(
            client=listener.client,
            ol_adapter=listener.ol_adapter,
        )
        try:
            assert restarted_listener._is_duplicate_event(event)  # NOQA: SLF001
        finally:
            listener._close_event_id_cache()  # NOQA: SLF001
            restarted_listener._close_event_id_cache()  # NOQA: SLF001


def test_legacy_event_id_cache_does_not_skip_unprocessed_events(listener, sample_flow_event, tmp_path):
    cache_path = tmp_path / "event-ids.sqlite"
    with patch("openlineage_prefect.prefect_adapter.listener.EVENT_ID_CACHE_PATH", cache_path):
        cache = sqlite3.connect(cache_path)
        try:
            cache.execute("CREATE TABLE seen_event_ids (event_id TEXT PRIMARY KEY)")
            cache.execute("INSERT INTO seen_event_ids (event_id) VALUES (?)", (str(sample_flow_event.id),))
            cache.commit()
        finally:
            cache.close()

        assert not listener._is_duplicate_event(sample_flow_event)  # NOQA: SLF001
        listener._close_event_id_cache()  # NOQA: SLF001


@pytest.mark.asyncio
async def test_failed_event_processing_does_not_cache_event_id(listener, sample_flow_event, tmp_path):
    event_queue = asyncio.Queue()
    event_id = str(sample_flow_event.id)
    with patch(
        "openlineage_prefect.prefect_adapter.listener.EVENT_ID_CACHE_PATH",
        tmp_path / "event-ids.sqlite",
    ):
        assert listener._reserve_event(sample_flow_event)  # NOQA: SLF001
        event_queue.put_nowait(sample_flow_event)
        event_queue.put_nowait(None)
        with patch.object(
            listener,
            "collect_and_process_flow_runs",
            new_callable=AsyncMock,
            side_effect=RuntimeError("temporary processing failure"),
        ):
            await listener._process_event_queue(event_queue, "3.7.6")  # NOQA: SLF001

        assert event_id not in listener._in_flight_event_ids  # NOQA: SLF001
        assert not listener._is_duplicate_event(sample_flow_event)  # NOQA: SLF001

        assert listener._reserve_event(sample_flow_event)  # NOQA: SLF001
        event_queue = asyncio.Queue()
        event_queue.put_nowait(sample_flow_event)
        event_queue.put_nowait(None)
        with patch.object(
            listener,
            "collect_and_process_flow_runs",
            new_callable=AsyncMock,
        ):
            await listener._process_event_queue(event_queue, "3.7.6")  # NOQA: SLF001

        assert event_id not in listener._in_flight_event_ids  # NOQA: SLF001
        assert listener._is_duplicate_event(sample_flow_event)  # NOQA: SLF001
        listener._close_event_id_cache()  # NOQA: SLF001


@pytest.mark.asyncio
async def test_failed_emit_does_not_cache_event_id_or_flow_state(listener, sample_flow_event, tmp_path):
    ol_client = MagicMock()
    ol_client.emit.side_effect = RuntimeError("emit failed")
    listener.ol_adapter = PrefectOpenLineageAdapter(client=ol_client)
    deployment = DeploymentInfo(namespace="default", flow_run=MagicMock())
    flow_info = FlowInfo(
        start_time=datetime.fromisoformat("2026-07-06T11:04:46.467291+00:00"),
        name="GitHub Stars",
        namespace=None,
        event_time=None,
    )
    event_queue = asyncio.Queue()
    with patch(
        "openlineage_prefect.prefect_adapter.listener.EVENT_ID_CACHE_PATH",
        tmp_path / "event-ids.sqlite",
    ):
        assert listener._reserve_event(sample_flow_event)  # NOQA: SLF001
        event_queue.put_nowait(sample_flow_event)
        event_queue.put_nowait(None)
        with (
            patch.object(listener, "get_deployment_info", new_callable=AsyncMock, return_value=deployment),
            patch.object(listener, "get_flow_info", new_callable=AsyncMock, return_value=flow_info),
        ):
            await listener._process_event_queue(event_queue, "3.7.6")  # NOQA: SLF001

        assert not listener.flow_run_states
        assert not listener._is_duplicate_event(sample_flow_event)  # NOQA: SLF001
        listener._close_event_id_cache()  # NOQA: SLF001


@pytest.mark.asyncio
async def test_ignored_states_do_not_touch_event_id_cache(listener, sample_flow_event):
    ignored_event = sample_flow_event.model_copy(
        update={
            "resource": {
                **sample_flow_event.resource,
                "prefect.state-type": "SCHEDULED",
                "prefect.state-name": "Scheduled",
            }
        }
    )
    event_received = asyncio.Event()
    event_queues = [asyncio.Queue() for _ in range(EVENT_PROCESSING_WORKERS)]
    workers = []

    @asynccontextmanager
    async def fake_subscriber(**_kwargs):
        async def event_stream():
            yield ignored_event
            event_received.set()
            await asyncio.Event().wait()

        yield event_stream()

    with (
        patch(
            "openlineage_prefect.prefect_adapter.listener.get_events_subscriber",
            new=fake_subscriber,
        ),
        patch.object(listener, "get_prefect_version", new_callable=AsyncMock, return_value="3.7.6"),
    ):
        collection = asyncio.create_task(listener._collect_subscriber_events(event_queues, workers))  # NOQA: SLF001
        await asyncio.wait_for(event_received.wait(), timeout=1)
        assert listener._event_id_cache is None  # NOQA: SLF001
        assert not listener._in_flight_event_ids  # NOQA: SLF001
        collection.cancel()
        with pytest.raises(asyncio.CancelledError):
            await collection

    for queue in event_queues:
        queue.put_nowait(None)
    await asyncio.gather(*workers)


@pytest.mark.asyncio
async def test_collect_and_process_runs_retries_subscriber_after_failure_and_clean_close(
    listener, sample_flow_event
):
    first_attempt, third_attempt = 1, 3
    expected_attempts = third_attempt
    subscriber_attempts = 0
    reconnected = asyncio.Event()
    failure_message = "temporary subscriber failure"

    @asynccontextmanager
    async def fake_subscriber(**_kwargs):
        nonlocal subscriber_attempts
        subscriber_attempts += 1
        attempt = subscriber_attempts
        if attempt == first_attempt:
            raise httpx.ConnectError(failure_message)

        async def event_stream():
            if attempt == third_attempt:
                reconnected.set()
                await asyncio.Event().wait()
                yield sample_flow_event

        yield event_stream()

    with (
        patch(
            "openlineage_prefect.prefect_adapter.listener.get_events_subscriber",
            new=fake_subscriber,
        ),
        patch("openlineage_prefect.prefect_adapter.listener.SUBSCRIBER_RETRY_INITIAL_DELAY", 0.001),
        patch("openlineage_prefect.prefect_adapter.listener.SUBSCRIBER_RETRY_MAX_DELAY", 0.001),
        patch.object(listener, "get_prefect_version", new_callable=AsyncMock, return_value="3.7.6"),
    ):
        collection = asyncio.create_task(listener.collect_and_process_runs())
        await asyncio.wait_for(reconnected.wait(), timeout=1)
        collection.cancel()
        with pytest.raises(asyncio.CancelledError):
            await collection

    assert subscriber_attempts == expected_attempts
    listener.client.__aenter__.assert_awaited_once_with()
    listener.client.__aexit__.assert_awaited_once()
    listener.ol_adapter.client.close.assert_called_once_with()


@pytest.mark.asyncio
async def test_collect_and_process_runs_drains_subscriber_and_preserves_flow_order(
    listener, sample_flow_event, sample_task_event, mock_adapter, tmp_path
):
    flow_run_id = sample_flow_event.resource.id
    flow_b_id = "prefect.flow-run.00000000-0000-0000-0000-000000000001"
    while hash(flow_b_id) % EVENT_PROCESSING_WORKERS == hash(flow_run_id) % EVENT_PROCESSING_WORKERS:
        next_id = int(flow_b_id.rsplit("-", 1)[-1]) + 1
        flow_b_id = f"prefect.flow-run.00000000-0000-0000-0000-{next_id:012d}"

    flow_a_start = Event.model_validate(
        {
            **sample_flow_event.model_dump(mode="python"),
            "resource": {
                **sample_flow_event.resource,
                "prefect.resource.name": "flow-a-start",
            },
        }
    )
    task_a = Event.model_validate(
        {
            **sample_task_event.model_dump(mode="python"),
            "related": [
                {
                    **resource,
                    "prefect.resource.id": flow_run_id,
                }
                if resource.get("prefect.resource.role") == "flow-run"
                else resource
                for resource in sample_task_event.related
            ],
        }
    )
    flow_a_complete = Event.model_validate(
        {
            **sample_flow_event.model_dump(mode="python"),
            "id": UUID("00000000-0000-0000-0000-000000000004"),
            "event": "prefect.flow-run.Completed",
            "resource": {
                **sample_flow_event.resource,
                "prefect.resource.name": "flow-a-complete",
                "prefect.state-type": "COMPLETED",
                "prefect.state-name": "Completed",
            },
        }
    )
    flow_b = Event.model_validate(
        {
            **sample_flow_event.model_dump(mode="python"),
            "id": UUID("00000000-0000-0000-0000-000000000005"),
            "resource": {
                **sample_flow_event.resource,
                "prefect.resource.id": flow_b_id,
                "prefect.resource.name": "flow-b",
            },
        }
    )
    events = [flow_a_start, flow_a_start, task_a, flow_a_complete, flow_b]
    subscriber_drained = asyncio.Event()
    flow_a_started = asyncio.Event()
    flow_b_processed = asyncio.Event()
    all_events_processed = asyncio.Event()
    release_flow_a = asyncio.Event()
    processed = []

    @asynccontextmanager
    async def fake_subscriber(**_kwargs):
        async def event_stream():
            for event in events:
                yield event
            subscriber_drained.set()

        yield event_stream()

    async def process_flow_event(_prefect_version, event, _event_state):
        name = event.resource["prefect.resource.name"]
        if name == "flow-a-start":
            flow_a_started.set()
            await release_flow_a.wait()
        processed.append(name)
        if name == "flow-b":
            flow_b_processed.set()
        if name == "flow-a-complete":
            all_events_processed.set()

    async def process_task_event(_prefect_version, _event, _event_state):
        processed.append("task-a")

    with (
        patch(
            "openlineage_prefect.prefect_adapter.listener.get_events_subscriber",
            new=fake_subscriber,
        ),
        patch(
            "openlineage_prefect.prefect_adapter.listener.EVENT_ID_CACHE_PATH",
            tmp_path / "event-ids.sqlite",
        ),
        patch.object(listener, "get_prefect_version", new_callable=AsyncMock, return_value="3.7.6"),
        patch.object(
            listener,
            "collect_and_process_flow_runs",
            new_callable=AsyncMock,
            side_effect=process_flow_event,
        ),
        patch.object(
            listener,
            "collect_and_process_task_runs",
            new_callable=AsyncMock,
            side_effect=process_task_event,
        ),
    ):
        collection = asyncio.create_task(listener.collect_and_process_runs())
        await asyncio.wait_for(subscriber_drained.wait(), timeout=1)
        await asyncio.wait_for(flow_a_started.wait(), timeout=1)
        await asyncio.wait_for(flow_b_processed.wait(), timeout=1)

        assert processed == ["flow-b"]

        collection.cancel()
        assert listener.client.__aexit__.await_count == 0
        release_flow_a.set()
        await asyncio.wait_for(all_events_processed.wait(), timeout=1)
        with pytest.raises(asyncio.CancelledError):
            await collection

    assert processed == ["flow-b", "flow-a-start", "task-a", "flow-a-complete"]
    listener.client.__aenter__.assert_awaited_once_with()
    listener.client.__aexit__.assert_awaited_once()
    mock_adapter.client.close.assert_called_once_with()
